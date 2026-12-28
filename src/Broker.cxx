// Broker.cxx
#include "Broker.h"
#include "Logger.h"
#include "FECConfig.h"   // ★ P1-2: WAL_RETAIN_MSGS
#include <thread>
#include <chrono>

// ============================================================
// 构造
// ============================================================
// [WAL-1] 构造签名收编：(wal_path, ring, enable_wal_pipeline)
// → (ring, WAL*)。WAL 的所有权上移组合根，Broker 降级为注入使用者。
// 副产品：双模式布尔开关退役——wal_ 为空即接收端模式，类型即文档。
Broker::Broker(MultiTierRingBuffer& ring, WAL* wal)
    : ring_(ring)
    , wal_(wal)
    , running_(true)
{
    if (!wal_) {
        wal_pipeline_enabled_ = false;
        LOG_INFO("Broker: WAL 管线已禁用 (接收端模式) ");
        return;
    }
    wal_pipeline_enabled_ = true;
    // [DC-5] 旧的 WAL 请求对象池预分配说明保留 (见 broker.h [DC-1]) 
    sorted_seq_set_.reserve(4096);
    wal_min_seq_running_.store(true);
    wal_min_seq_thread_ = std::thread(&Broker::walMinSeqLoop, this);
    writer_running_.store(true);
    writer_thread_ = std::thread(&Broker::publishChain, this);
    wal_running_.store(true);
    wal_thread_ = std::thread(&Broker::walAppendBranch, this);
}


// ============================================================
// 析构
// ============================================================
Broker::~Broker() {
    shutdown();

    wal_min_seq_running_.store(false);
    wal_wake_cv_.notify_all();
    if (wal_min_seq_thread_.joinable()) {
        wal_min_seq_thread_.join();
    }

    writer_running_.store(false);
    if (writer_thread_.joinable()) {
        writer_thread_.join();
    }

    wal_running_.store(false);
    if (wal_thread_.joinable()) {
        wal_thread_.join();
    }
}

// ============================================================
// startAll / shutdown
// ============================================================
void Broker::startAll() {
    for (auto& sub : subs_) {
        sub->start();
    }
}

void Broker::shutdown() {
    bool expected = true;
    if (!running_.compare_exchange_strong(expected, false)) return;
    // ★ 契约：所有 Publisher 线程必须在调用 shutdown 之前先 join。
    //   本函数开始后 publish 一律返回 UINT64_MAX (见 publish 入口门闩) ，
    //   publishChain 退出时的 drain 假设此后无新数据。
    backpressure_enabled_.store(false, std::memory_order_release);
    for (auto& sub : subs_) { sub->stop(); }
    subs_.clear();
}

// ============================================================
// [FRAG-A] publishFragmented —— 任意长度消息拆片
//
//   为什么长度语义只能在这里收口：一旦写进 ring，每条 seq 就是一个独立符号，
//   "这几片属于同一条消息"这件事在 ring 之下已经不存在了。所以拆片必须在
//   跨进 ring 之前一次做完，并且用 reserveSeqN 一次性拿到连续的 seq 区间 ——
//   这样"seq 连续 ⇒ 同一条消息"就是构造性成立的，而不是靠调用者自觉。
//
//   每片的状态 (SINGLE/FIRST/MIDDLE/LAST) 随 Slot.fragState 往下传：
//   接收端拼包器靠它决定"这一片能不能开一条新消息 / 能不能收尾"。
// ============================================================
uint64_t Broker::publishFragmented(const void* data, 
                                   uint32_t len) {
    if (!running_.load(std::memory_order_acquire)) {
        // shutdown 已开始：drain 阶段禁止新发布，否则 drain 之后进来的 seq 永远不会被提交，
        // 且析构后 committed_seq_queue_.push 是 UAF。
        static std::atomic<uint64_t> publish_after_stop{0};
        uint64_t throttle_count = publish_after_stop.fetch_add(1, std::memory_order_relaxed);

        if (throttle_count < 3 || throttle_count % 10000 == 0)
            LOG_ERROR("[PUBLISH] Broker 已 shutdown，拒绝 publish (count=%llu)",
                      (unsigned long long)(throttle_count + 1));
        return UINT64_MAX;
    }

    if (data == nullptr || len == 0) {
        return UINT64_MAX;
    }

    if (len > MAX_MSG_BYTES) {
        static std::atomic<uint64_t> msg_len_oversize{0};
        uint64_t throttle_count = msg_len_oversize.fetch_add(1, std::memory_order_relaxed);
        if (throttle_count < 3 || throttle_count % 1000 == 0) {
            LOG_ERROR("[FRAG] len=%u 超过 MAX_MSG_BYTES=%u，丢弃 (count=%llu)",
                      len, (unsigned)MAX_MSG_BYTES, (unsigned long long)(throttle_count + 1));
        }
        return UINT64_MAX;
    }

    const uint32_t frags = (len + MAX_MSG_SIZE - 1) / MAX_MSG_SIZE;

    // 背压：整条消息要么全进，要么不进。半条消息进了 ring 是最坏的形态 ——
    // 拼包器会永远等不到末片，超时后整条作废，还白占了槽位。
    // publishFragmented 背压循环 ([修改点2] 注释同步更新为 [BP-3]) ：
    if (backpressure_enabled_.load(std::memory_order_relaxed)) {
        while (ring_.writeSeq() - ring_.readProgress() >= CONSUME_LAG_LIMIT) {
            if (!running_.load(std::memory_order_relaxed)) {
                LOG_WARN("Broker 背压, 最新[分片]数据因 shutdown 未发布, 中断于申请序号之前!");

                return UINT64_MAX;
            }
            // 
            CPU_PAUSE();
        }
    }

    // 一次抢占整段连续 seq (内部的容量检查保证这一段放得下) 
    const uint64_t reservedSeqs = ring_.reserveSeqN(frags);

    PROBE_RECORD(PROBE_BROKER_RESERVE_SEQ, reservedSeqs, frags);

    // // 必须重新设计显式拦截的方法, 序号是循环使用的
    // if (reservedSeqs == 0) {
    //     LOG_ERROR(5000, "申请预留序号失败, 序号申请结果 [%lu]!", reservedSeqs);

    //     return UINT64_MAX;
    // }

    const uint8_t* p = static_cast<const uint8_t*>(data);

    for (uint32_t i = 0; i < frags; ++i) {
        const uint32_t off = i * MAX_MSG_SIZE;
        const uint32_t n   = (off + MAX_MSG_SIZE <= len) ? MAX_MSG_SIZE : (len - off);
        const uint8_t  st  = (frags == 1)                     ? FRAG_SINGLE
                           : (i == 0)                         ? FRAG_FIRST
                           : (i + 1 == frags)                 ? FRAG_LAST
                                                              : FRAG_MIDDLE;
        ring_.writeAtSafe(reservedSeqs + i, p + off, n, st);
    }

    if (wal_pipeline_enabled_) {
        for (uint32_t i = 0; i < frags; ++i) {
            // 序号入队：water 提交由后续 publishChain 负责，顺序必须与 seq 一致
            while (!committed_seq_queue_.push(reservedSeqs + i)) { 
                LOG_WARN(5000, "[BP] committed_seq_queue_ 满，自旋等待 (WAL 排队背压) !");
                CPU_PAUSE(); 
            }
        }
        PROBE_RECORD(PROBE_BROKER_ENQUEUE, reservedSeqs, frags);
    } else {
        ring_.commitBatch(reservedSeqs + frags);
        PROBE_RECORD(PROBE_WRITER_COMMIT, reservedSeqs + frags, frags);
    }
    
    publish_cnt_.fetch_add(1, std::memory_order_relaxed);
    frag_cnt_.fetch_add(frags, std::memory_order_relaxed);

    if (reservedSeqs % 1000 == 0) {
        LOG_DEBUG("[FRAG] publish len=%u frags=%u seq=%llu",
                  len, frags, (unsigned long long)reservedSeqs);
    }
    return reservedSeqs;
}

// ============================================================
// publish —— 零拷贝发布
// ============================================================
uint64_t Broker::publish(const void* data, uint32_t len) {
    // 门闩, 防止 broker 停止后继续发布新数据
    if (!running_.load(std::memory_order_acquire)) {
        // shutdown 已开始：drain 阶段禁止新发布，否则 drain 之后进来的 seq 永远不会被提交，
        // 且析构后 committed_seq_queue_.push 是 UAF。
        static std::atomic<uint64_t> publish_after_stop{0};
        uint64_t throttle_count = publish_after_stop.fetch_add(1, std::memory_order_relaxed);

        if (throttle_count < 3 || throttle_count % 10000 == 0)
            LOG_ERROR("[PUBLISH] Broker 已 shutdown，拒绝 publish (count=%llu)",
                      (unsigned long long)(throttle_count + 1));
        return UINT64_MAX;
    }
    // [FIX] 长度检查。writeAtSafe 对 len > MAX_MSG_SIZE 会静默截断
    //    (memcpy 不执行，但 s.len 字段设为 MAX_MSG_SIZE) ，导致 ring
    //   slot 里是垃圾数据、后续消费端读出错误内容。
    //   在入口显式拒绝，避免静默损坏。
#if ENABLE_MSG_FRAGMENTATION
    // [FRAG-A] 分片[开]：任意长度走分片路径 (接收端拼包器就位后才可开启) 
    if (len > MAX_MSG_SIZE) {
        return publishFragmented(data, len);
    }
#else
    // [FRAG-A] 分片[关] 任意长度显式拒绝
    if (len > MAX_MSG_SIZE) {
        static std::atomic<uint64_t> drop_count{0};
        uint64_t throttle_count = drop_count.fetch_add(1, std::memory_order_relaxed);
        if (throttle_count < 3 || throttle_count % 1000 == 0) {
            LOG_ERROR("[PUBLISH] len=%u 超过 MAX_MSG_SIZE=%u，丢弃 (count=%llu)",
                      len, MAX_MSG_SIZE, (unsigned long long)(throttle_count + 1));
        }
        return UINT64_MAX;
    }
#endif  // ENABLE_MSG_FRAGMENTATION

    // // [MODIFIED] 背压：DataFetcher 落后过多时阻塞 Publisher。
    // //   保护 ring slot 不被覆盖——P0-2 改动后 SenderDataItem 持有指向
    // //   ring slot 的裸指针，一旦 writeSeq 领先 readSeq 超过 MAX_CAP，
    // //   slot 会被新数据覆盖，指针指向垃圾。
    // //   256k 上限 << MAX_CAP (1M)，留足安全余量。

    // [修改点2] 改读 ring 水位，与 fetcher 生命周期彻底解耦。
    // 256k << MAX_CAP(1M)，保护 SenderDataItem 裸指针不被绕圈覆盖 (P0-2) 。
    // publish() 背压循环同理：
    if (backpressure_enabled_.load(std::memory_order_relaxed)) {
        // 检查到消费者落后时, 触发背压的落后阈值
        while (ring_.writeSeq() - ring_.readProgress() >= CONSUME_LAG_LIMIT) {
            // [修改点3] 逃生门：shutdown 时 publish 不得被背压困死
            if (!running_.load(std::memory_order_relaxed)) {
                LOG_WARN("Broker 背压, 最新[单片]数据因 shutdown 未发布, 中断于申请序号之前!");

                return UINT64_MAX;
            }
            // pause 指令, 自旋的“礼貌”——省电、给超线程兄弟让执行资源
            CPU_PAUSE();
        }
    }

    // 从 ring 上拿预留的序号
    uint64_t seq = ring_.reserveSeq();
    PROBE_RECORD(PROBE_BROKER_RESERVE_SEQ, seq, 0);
    // 写入 ring 但未推进读水位
    ring_.writeAtSafe(seq, data, len);

    PROBE_RECORD(PROBE_BROKER_WRITE_AT_SAFE, seq, len);
    // WAL 流水线化, 提交 seq 并交由下一站推进水位
    if (wal_pipeline_enabled_) {
        // 发送端：writerLoop 排序后统一提交
        while (!committed_seq_queue_.push(seq)) { 
            LOG_WARN(5000, "[BP] committed_seq_queue_ 满，自旋等待 (WAL 排队背压) !");
            CPU_PAUSE(); 
        }
        PROBE_RECORD(PROBE_BROKER_ENQUEUE, seq, committed_seq_queue_.size());
    } else {
        // 接收端：无 writer 线程，写完立即推进读水位 (写即提交) 
        ring_.commitBatch(seq + 1);
        PROBE_RECORD(PROBE_WRITER_COMMIT, seq + 1, 1);
    }

    publish_cnt_.fetch_add(1, std::memory_order_relaxed);
    frag_cnt_.fetch_add(1, std::memory_order_relaxed);

    if (seq % 1000 == 0) {
        LOG_DEBUG("[PUBLISH] seq=%llu, pending_seqs size=%llu",
                  (unsigned long long)seq,
                  (unsigned long long)committed_seq_queue_.size());
    }

    return seq;
}

// ============================================================
// 订阅者管理
// ============================================================
void Broker::addSubscriber(
    const std::string& name,
    MultiTierRingBuffer& ring,
    const MessageHandler& handler,
    RootCoordinator& coordinator,
    uint32_t consumer_id,
    int pin_core,
    uint64_t tier_check_interval_us,
    int force_tier)
{
    auto* sub = new AdaptiveSubscriber(
        name, ring, handler, coordinator,
        consumer_id, pin_core,
        tier_check_interval_us, force_tier
    );
    subs_.emplace_back(sub);
}

AdaptiveSubscriber* Broker::getSubscriber(const std::string& name) const {
    for (const auto& sub : subs_) {
        if (sub->name() == name) {
            return sub.get();
        }
    }
    return nullptr;
}

// ============================================================
// WAL 最小读指针
// ============================================================
void Broker::updateWALMinReadSeq() {
    if (!wal_) return;
    // ★ P1-2: WAL 保留窗口改为读 FECConfig::WAL_RETAIN_MSGS。
    //   150000 → FECConfig::WAL_RETAIN_MSGS (日志实测 8000000，16s@500k) 
    //   理由见 FECConfig.h 注释。
    uint64_t now_seq = ring_.writeSeq();
    const uint64_t WINDOW_MSGS = FECConfig::WAL_RETAIN_MSGS;
    uint64_t min_seq = (now_seq > WINDOW_MSGS) ? (now_seq - WINDOW_MSGS) : 0;
    wal_->updateMinReadSeq(min_seq);
}

void Broker::walMinSeqLoop() {
    while (wal_min_seq_running_.load(std::memory_order_relaxed)) {
        {   // [修改点5] 裸 sleep(5s) 改 cv：析构不再干等最多 5 秒
            std::unique_lock<std::mutex> lk(wal_wake_mu_);
            wal_wake_cv_.wait_for(lk, std::chrono::seconds(5), [this] {
                return !wal_min_seq_running_.load(std::memory_order_relaxed);
            });
        }
        if (!wal_min_seq_running_.load(std::memory_order_relaxed)) break;
        updateWALMinReadSeq();
    }
}

void Broker::publishChain() {
    // 绑核：排序官独占核 (原逻辑不变) 
    int core = CorePlanner::instance().acquireExclusive(CoreRole::WRITER, "broker-writer");
    if (core >= 0) {
        pin_thread_to_core(core);
        LOG_INFO("Broker writer 绑核 %d", core);
    } else {
        LOG_WARN("Broker writer 未绑核 (无可用独占核) ");
    }

    constexpr size_t COMMIT_BATCH_SIZE = 64;
    constexpr uint64_t WRITER_BATCH_DELAY_US = 50;

    uint64_t latest_commit_seq = ring_.writeSeq();

    // ------------------------------------------------------------------
    // [SC-1] pended_batch_seqs (vector + 64 槽 reserve) 退役 → 双标量
    //
    // 原委：批内 seq 恒为连续递增段——每次入批都来自
    // latest_commit_seq 的链式 +1 (分支③ 与 pending_sorted_seq 的
    // 放行循环，含 enqueue_hole 之后的空洞统一交接) 。批可以横跨
    // 多次排序调用，但全局仍是一条 +1 流。水位 = 批内最大 seq + 1，
    // 条数 = 计数：两个标量承载 vector 的全部职责 (back()+1 /
    // size() / 空判) ，省一次堆分配与每条 push_back 的容量检查。
    // 旧注释"标量完全够用, vector 非必要"至此兑现。
    //
    // 空批判定用 batch_count (==0) ，不用 batch_last_seq——seq 0 是
    // 合法首条，拿 0 当"空"哨兵会把恰好以 0 开头的批误判为空。
    // ------------------------------------------------------------------
    uint64_t batch_last_seq = 0;   // 本批最大 seq (仅 batch_count>0 时有意义) 
    size_t   batch_count    = 0;   // 本批条数 (0 = 批空) 
    uint64_t batch_start_ns = 0;
    uint64_t total_published_batch_count = 0;
    uint64_t total_published_seq_count = 0;

    // ------------------------------------------------------------------
    // [DC-3a] flushing_pended_batch
    // 提交水位推进是排序官的串行本质工作，不涉及解耦。
    // [SC-1] 向量职责由 batch_last_seq/batch_count 承载，行为逐位一致。
    // ------------------------------------------------------------------
    auto flushing_pended_batch = [&]() {
        if (batch_count == 0) {
            return;
        }
        // 待提交[推进]的最大 seq [水位]：连续段的 last+1
        const uint64_t committing_watermark = batch_last_seq + 1;
        if (ring_.commitBatch(committing_watermark)) {
            total_published_batch_count++;
            total_published_seq_count += batch_count;
            PROBE_RECORD(PROBE_WRITER_COMMIT, committing_watermark, batch_count);
            // [RX-LAT] 提交批延迟 (µs) ：批内第一条入批 → flush
            if (batch_start_ns != 0) {
                probe_lat(LAT_WRITER_COMMIT_US).add((now_steady_ns() - batch_start_ns) / 1000);
            }
        }
        batch_count    = 0;
        batch_last_seq = 0;
        batch_start_ns = 0;
    };

    // ------------------------------------------------------------------
    // [DC-3b] enqueue_hole：职责收缩为"只回填 ring"
    //  (原注释原样保留：回填 ring 本身 + FRAG_UNKNOWN 防残留 +
    // WAL 占位由消费点直读产生，见 [DC-3b] 完整说明，此处不重复) 
    // ------------------------------------------------------------------
    auto enqueue_hole = [&](uint64_t hole_seq) {
        static std::atomic<uint64_t> holes{0};
        uint64_t throttle_count = holes.fetch_add(1, std::memory_order_relaxed);
        LOG_WARN(1000, "[WRITER] seq=%llu 槽位丢失，回填 len=0 占位 (累计 %llu) ",
                 (unsigned long long)hole_seq, (unsigned long long)throttle_count);
        Slot& slot = ring_.slotAtMut(hole_seq);
        slot.len = 0;
        slot.fragState = FRAG_UNKNOWN;
        slot.seq = hole_seq;
    };

    // ------------------------------------------------------------------
    // [DC-3c] pushing_wal_seq_queue：序号交接 (仅入队) 
    //  (原注释原样保留：队列满 = WAL 积压 = 背压传导链的中间环，
    // 容量 8192 与旧设计相同，磁盘停顿仍在 ~8ms 内掐慢源头) 
    // ------------------------------------------------------------------
    auto pushing_wal_seq_queue = [&](uint64_t seq) {
        while (!wal_seq_queue_.push(seq)) {
            CPU_PAUSE();
        }
        PROBE_RECORD(PROBE_BROKER_ENQUEUE, seq, wal_seq_queue_.size());
    };

    // ------------------------------------------------------------------
    // [DC-3d] pending_sorted_seq：连锁放行 (候车室排水) 
    //  (结构与旧实现一致：find(latest_commit_seq) 链式推进，均摊 O(1)；
    // 候车 seq 丢数据时走 enqueue_hole 回填——[修改点2] 语义原样保留：
    // 跳过空洞必须补占位，否则 WAL 段内连续性破坏、idx 定位公式失效、
    // 重传静默错位) 
    // ------------------------------------------------------------------
    auto pending_sorted_seq = [&]() {
        // 查找最后一次已提交的 seq
        auto it = sorted_seq_set_.find(latest_commit_seq);
        // 持续消费查找到的已提交的 seq
        while (it != sorted_seq_set_.end()) {
            uint64_t pending_seq = *it;
            // [只读]根据已提交序号映射到槽位
            const Slot& slot = ring_.slotAt(pending_seq);
            // 槽位已被覆盖
            if (slot.seq != pending_seq) {
                // 填补空洞, 防止旧分片信息影响
                enqueue_hole(pending_seq);
            }
            pushing_wal_seq_queue(pending_seq);
            // [SC-1] 标量入批 + 连续性保险丝：链式放行结构性 +1，
            // 此检查不改变行为，只把"未来改动破坏交接链"变成响亮失败
            if (batch_count > 0 && pending_seq != batch_last_seq + 1) {
                LOG_ERROR(1000, "[WRITER] 批连续性断裂：期望 %llu 实得 %llu",
                          (unsigned long long)(batch_last_seq + 1),
                          (unsigned long long)pending_seq);
            }
            batch_last_seq = pending_seq;
            ++batch_count;
            // pending_sorted_seq 写批开始时间, flushing_pended_batch 回收伏笔并清空时间
            if (batch_start_ns == 0) batch_start_ns = now_steady_ns();
            // 抹除已消费的 seq
            sorted_seq_set_.erase(it);
            // 将本次已提交的 seq 计入 latest_commit_seq
            latest_commit_seq = pending_seq + 1;
            // 继续查找最后一次提交过的 seq
            it = sorted_seq_set_.find(latest_commit_seq);
        }
        // 背压迟滞解除 (原逻辑不变：1M 开 / 512k 关——迟滞防抖) 
        if (!sorted_seq_set_.empty() && backpressure_enabled_.load(std::memory_order_acquire) &&
            sorted_seq_set_.size() < PENDING_SET_LIMIT / 2) {
            backpressure_enabled_.store(false, std::memory_order_release);
            LOG_INFO("[WRITER] sorted_seq_set_ 回落至 %zu, 解除背压", sorted_seq_set_.size());
        }
    };

    // ------------------------------------------------------------------
    // [DC-3e] sorting_committed_seq：排序官只剩串行本质
    //  ([修改点3] 排序先行 / [修改点4] 占位推进 / A6 空洞入批
    //  全部原样保留；[SC-1] 仅把 vector 入批换成双标量) 
    // ------------------------------------------------------------------
    auto sorting_committed_seq = [&](uint64_t seq) {
        if ((seq % 1000) == 0) {
            PROBE_RECORD(PROBE_WRITER_PENDING, seq, sorted_seq_set_.size());
        }
        // [修改点3] 排序判断先行：排序与数据丢失两条路径解耦
        if (seq > latest_commit_seq) {
            // 分支①：抢先了，进候车室；满仓熔断 (1M ≈ 1s 缓冲) 
            // [软熔断]即使满足背压条件, seq 依旧可以进入, 并未被丢弃
            if (sorted_seq_set_.size() >= PENDING_SET_LIMIT &&
                !backpressure_enabled_.load(std::memory_order_relaxed)) {
                // 触发背压
                backpressure_enabled_.store(true, std::memory_order_release);
                LOG_WARN(1000, "[WRITER] sorted_seq_set_ 满 %zu, 开启背压", sorted_seq_set_.size());
            }
            // seq 通过带排序门闩, 在 set 内自动排序
            sorted_seq_set_.insert(seq);
            // 已完成职责, 提前返回
            return;
        }
        // 绕圈 seq 告警将被丢弃
        if (seq < latest_commit_seq) {
            // 分支②：过期号，丢弃 (节流日志) 
            LOG_WARN(1000, "[WRITER] 过期序号 %llu, 丢弃", (unsigned long long)seq);
            // 丢弃点
            return;
        }
        // 分支③：恰好轮到我 seq == latest_commit_seq
        const Slot& slot = ring_.slotAt(seq);
        // 绕圈 seq 填补空洞
        if (slot.seq != seq) {
            // [修改点4] 数据丢失 ≠ 排序停摆：占位 + 推进 + 连锁放行
            enqueue_hole(seq);
        }
        // [顺序]到达 seq 直接提交至 WAL 队列
        pushing_wal_seq_queue(seq);
        // [SC-1] 标量入批 + 连续性保险丝 (同 pending_sorted_seq) 
        if (batch_count > 0 && seq != batch_last_seq + 1) {
            LOG_ERROR(1000, "[WRITER] 批连续性断裂：期望 %llu 实得 %llu",
                      (unsigned long long)(batch_last_seq + 1),
                      (unsigned long long)seq);
        }
        // [DC-3c] 空洞与正常统一交接：空洞也入批，提交水位必须越过它
        batch_last_seq = seq;
        ++batch_count;
        if (batch_start_ns == 0) batch_start_ns = now_steady_ns();
        latest_commit_seq = seq + 1;
        pending_sorted_seq();
        if (batch_count >= COMMIT_BATCH_SIZE) flushing_pended_batch();
    };

    // ------------------ 主循环 (结构与旧实现一致)  ------------------
    while (writer_running_.load(std::memory_order_acquire)) {
        uint64_t seq;
        // 从 commit
        if (!committed_seq_queue_.pop(seq)) {
            // 队列空：短自旋 + 批龄检查 + 让出 CPU (原逻辑不变) 
            for (int i = 0; i < 1000; ++i) {
                if (!committed_seq_queue_.empty()) break;
                CPU_PAUSE();
            }
            // [SC-1] 空判从 !vector.empty() 换成 batch_count>0；
            // batch_start_ns 在首条入批时必置位，等价且少一次成员读
            if (batch_count > 0) {
                uint64_t now = now_steady_ns();
                if (now - batch_start_ns >= WRITER_BATCH_DELAY_US * 1000ULL) {
                    // 强制推进水位
                    flushing_pended_batch();
                    // 时触发：批最多"新鲜 50µs"，低流量延迟有界
                }
            }
            std::this_thread::yield();
            continue;
        }
        // publish chain: commit->sort->pend->flush
        sorting_committed_seq(seq);
    }

    // ------------------ 排水 (drain，原逻辑不变)  ------------------
    // 契约：shutdown 前所有 Publisher 已 join (入口门闩保证无新数据) 。
    // 排空 committed_seq_queue_ → 候车室放行 → 提交最后一批。
    uint64_t drained_count = 0;
    uint64_t seq;
    while (committed_seq_queue_.pop(seq)) {
        sorting_committed_seq(seq);
        ++drained_count;
    }
    pending_sorted_seq();
    flushing_pended_batch();
    if (!sorted_seq_set_.empty()) {
        LOG_ERROR("[WRITER] 退出时仍有 %llu 个未提交序号，数据可能丢失",
                  (unsigned long long)sorted_seq_set_.size());
    }
    LOG_INFO("[WRITER] 退出：排水 %llu 条，总批次 %llu，总提交 %llu，均批 %.1f",
             (unsigned long long)drained_count,
             (unsigned long long)total_published_batch_count,
             (unsigned long long)total_published_seq_count,
             total_published_batch_count
                 ? (double)total_published_seq_count / total_published_batch_count
                 : 0.0);
}

void Broker::walAppendBranch() {
    int core = CorePlanner::instance().acquireExclusive(CoreRole::WAL, "broker-wal");
    if (core >= 0) {
        pin_thread_to_core(core);
        LOG_INFO("Broker wal 绑核 %d", core);
    }
    // ============================================================
    // [WAL-BATCH-WINDOW] 64/50µs → 256/250µs → 256/1000µs (二调) 。
    // 250µs 实测 193086/194456=99.3% 仍超时触发、均批 154：
    // 上游 50µs 时触发每批 ~33 条，250µs 只收 ~4 次 ≈ 130 条，到不了 256；
    // 1000µs 可收 ~20 次 → 量触发为主。
    // 代价：WAL 落盘延迟 +≤1ms——提交水位由 publishChain 独立推进，重传读走 mmap 页缓存不受影响。
    // ============================================================
    constexpr size_t BATCH_SIZE = 256;
    // WAL_BATCH_DELAY_US 调大 → 落盘批更大，IOPS 更低，但 WAL 延迟增加。
    // WAL_BATCH_DELAY_US 调小 → 落盘更频繁，IOPS 上升。 (原注释保留) 
    constexpr uint64_t WAL_BATCH_DELAY_US = 1000; 
    // ------------------------------------------------------------------
    // [SC-2] seq_batch[BATCH_SIZE] (512B 栈数组) 退役 → 双标量
    //
    // 原委：wal_seq_queue_ 的流是严格 +1 连续递增段——生产者唯一
    //  (publishChain 线程) ，每个 seq 恰好入队一次且按
    // latest_commit_seq 链式 +1 交接 ([DC-3c] 统一交接含空洞占位) 。
    // 批内 seq = 首条 + 下标，数组的全部信息被 batch_first_seq +
    // count 承载。
    //
    // 连续性保险丝 (本改动的正确性自保) ：pop 时校验
    // seq == batch_first_seq + count。正常永不触发；一旦断裂 (未来
    // 改动破坏交接链) ，先落盘当前批、再按实际 seq 重开批——绝不按
    // 推算下标去读错误槽位 (idx 定位公式的正确性前提，见 WAL 站
    // [修改点5]) ，响亮失败不静默错位。
    // ------------------------------------------------------------------
    uint64_t batch_first_seq = 0;   // 本批首 seq (仅 count>0 时有意义) 
    size_t   count = 0;             // 本批条数 (0 = 批空) 
    uint64_t batch_start_ns = 0;
    uint64_t batch_count = 0;       // 总批数 (统计用，与上 count 区分) 
    uint64_t timeout_triggers = 0;
    uint64_t total_appended = 0;
    uint64_t placeholder_count = 0;

    // ------------------------------------------------------------------
    // [DC-4a] flushing_pended_batch 消费点直读槽位
    //  (原注释要点原样保留：槽位→磁盘单拷贝；槽位稳定性依据 
    // [DC-2] 不变式——领先量 ≤16.4k ≪ 环容量 1M，≤1000µs；
    // 章校验失败或 len 非法一律占位写入，保证"每个 seq
    // 恰好一条记录"的段内连续性；I-WAL 时序对照不变。) 
    // [SC-2] 批内 seq 按首条 + 下标还原 (保险丝保证连续) 。
    // ------------------------------------------------------------------
    auto flushing_pended_batch = [&]() {
        PROBE_RECORD(PROBE_WAL_BATCH, count, batch_count);
        for (size_t i = 0; i < count; ++i) {
            const uint64_t seq = batch_first_seq + i;   // [SC-2] 还原，连续性由保险丝保证
            const Slot& slot = ring_.slotAt(seq);
            uint32_t len = slot.len;
            uint8_t st = slot.fragState;
            if (slot.seq != seq || len > MAX_MSG_SIZE) {
                LOG_WARN(1000, "[WAL] seq=%llu 槽位异常 (slot.seq=%llu len=%u) ，按占位写入",
                         (unsigned long long)seq,
                         (unsigned long long)slot.seq,
                         (unsigned)slot.len);
                len = 0;
                st = FRAG_UNKNOWN;
                ++placeholder_count;
            }
            wal_->append(seq, slot.payload, len, st);   // 单拷贝：槽位→磁盘
            ++total_appended;
        }
        count = 0;
        batch_start_ns = 0;
        ++batch_count;
    };

    // ------------------ 主循环 (结构与旧实现一致)  ------------------
    while (wal_running_.load(std::memory_order_acquire)) {
        uint64_t seq;
        if (!wal_seq_queue_.pop(seq)) {
            // 队列空：批龄检查 + 短自旋 + 让出 CPU (原逻辑不变) 
            if (count > 0 && batch_start_ns != 0) {
                uint64_t now = now_steady_ns();
                // 超时强制落盘
                if (now - batch_start_ns >= WAL_BATCH_DELAY_US * 1000ULL) {
                    flushing_pended_batch();
                    // 时触发强制落盘
                    ++timeout_triggers;
                    PROBE_RECORD(PROBE_WAL_TIMEOUT, timeout_triggers, 0);
                }
            }
            for (int i = 0; i < 100; ++i) {
                CPU_PAUSE();
            }
            std::this_thread::yield();
            continue;
        }
        // [SC-2] 标量入批 + 连续性保险丝
        if (count == 0) {
            batch_first_seq = seq;
            batch_start_ns = now_steady_ns();
        } else if (seq != batch_first_seq + count) {
            LOG_ERROR(1000, "[WAL] 序号流断裂：期望 %llu 实得 %llu (保险丝：落盘当前批重开) ",
                      (unsigned long long)(batch_first_seq + count),
                      (unsigned long long)seq);
            flushing_pended_batch();   // 上一批按已验证的首条+下标安全落盘
            batch_first_seq = seq;     // 按实际 seq 重开批
            batch_start_ns = now_steady_ns();
        }
        ++count;
        PROBE_RECORD(PROBE_WAL_POP, seq, 0);
        if (count >= BATCH_SIZE) flushing_pended_batch();   // 量触发
    }

    // ------------------ 排水 (drain)  ------------------
    // 契约：writerLoop 先于本线程停止 (析构次序：writer → wal) ，
    // writer 排水期间推入的序号全部在此落地，停机不丢已入队数据。
    uint64_t remaining = 0;
    uint64_t seq;
    while (wal_seq_queue_.pop(seq)) {
        if (count == 0) {
            batch_first_seq = seq;
            batch_start_ns = now_steady_ns();
        } else if (seq != batch_first_seq + count) {
            LOG_ERROR(1000, "[WAL] 排水期序号流断裂：期望 %llu 实得 %llu (保险丝：落盘当前批重开) ",
                      (unsigned long long)(batch_first_seq + count),
                      (unsigned long long)seq);
            flushing_pended_batch();
            batch_first_seq = seq;
            batch_start_ns = now_steady_ns();
        }
        ++count;
        if (count >= BATCH_SIZE) flushing_pended_batch();
        ++remaining;
    }
    if (count > 0) flushing_pended_batch();
    LOG_INFO("[WAL] 退出：排水 %llu 条 | 总追加 %llu | 总批次 %llu (量触发为主为健康) | "
             "超时触发 %llu | 异常占位 %llu",
             (unsigned long long)remaining,
             (unsigned long long)total_appended,
             (unsigned long long)batch_count,
             (unsigned long long)timeout_triggers,
             (unsigned long long)placeholder_count);
}