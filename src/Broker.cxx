// Broker.cxx
#include "Broker.h"
#include "Logger.h"
#include "DataFetcher.h"   // [MODIFIED] 背压读取 readSeq()
#include "FECConfig.h"   // ★ P1-2: WAL_RETAIN_MSGS
#include <thread>
#include <chrono>

// ============================================================
// 构造
// ============================================================
Broker::Broker(const std::string& wal_path, 
               MultiTierRingBuffer& ring,
               bool enable_wal_pipeline)
    : ring_(ring)
    , running_(true)
    , data_fetcher_(nullptr)
    , net_receiver_(nullptr) {
    // [修改点6] 接收端从不 replay/重传本地 WAL，旧实现却无条件建段文件、
    // 起 writer/wal/minSeq 三个线程陪跑。改为按需构建。
    if (!enable_wal_pipeline) {
        wal_pipeline_enabled_ = false;
        LOG_INFO("Broker: WAL 管线已禁用（接收端模式）");
        return;
    }

    wal_pipeline_enabled_ = true;

    wal_.reset(new WAL(wal_path));

    // [DC-5] 旧的 WAL 请求对象池预分配（8194 个 × 272B ≈ 2.2MB）随
    // [DC-1] 退役——载荷不再跨线程携带，无对象可借。pending_set_
    // 预分配保留（候车室仍在 publishChain 内使用）。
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
    //   本函数开始后 publish 一律返回 UINT64_MAX（见 publish 入口门闩），
    //   publishChain 退出时的 drain 假设此后无新数据。
    backpressure_enabled_.store(false, std::memory_order_release);
    for (auto& sub : subs_) { sub->stop(); }
    subs_.clear();
    data_fetcher_ = nullptr;
    net_receiver_ = nullptr;
}

// ============================================================
// [FRAG-A] publishFragmented —— 任意长度消息拆片
//
//   为什么长度语义只能在这里收口：一旦写进 ring，每条 seq 就是一个独立符号，
//   "这几片属于同一条消息"这件事在 ring 之下已经不存在了。所以拆片必须在
//   跨进 ring 之前一次做完，并且用 reserveSeqN 一次性拿到连续的 seq 区间 ——
//   这样"seq 连续 ⇒ 同一条消息"就是构造性成立的，而不是靠调用者自觉。
//
//   每片的状态（SINGLE/FIRST/MIDDLE/LAST）随 Slot.fragState 往下传：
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
    //   拼包器会永远等不到末片，超时后整条作废，还白占了槽位。
    if (backpressure_enabled_.load(std::memory_order_relaxed)) {
        while (ring_.writeSeq() - downstream_seq_.load(std::memory_order_acquire) >= CONSUME_LAG_LIMIT) {
            if (!running_.load(std::memory_order_relaxed)) {
                LOG_WARN("Broker 背压, 最新[分片]数据因 shutdown 未发布, 中断于申请序号之前!");

                return UINT64_MAX;
            }
            // 
            CPU_PAUSE();
        }
    }

    // 一次抢占整段连续 seq（内部的容量检查保证这一段放得下）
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
                LOG_WARN(5000, "Broker shutdown, 排空提交序号至 committed_seq_queue_ 后退出!");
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
    //   （memcpy 不执行，但 s.len 字段设为 MAX_MSG_SIZE），导致 ring
    //   slot 里是垃圾数据、后续消费端读出错误内容。
    //   在入口显式拒绝，避免静默损坏。
#if ENABLE_MSG_FRAGMENTATION
    // [FRAG-A] 分片[开]：任意长度走分片路径（接收端拼包器就位后才可开启）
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
    // // [TODO] P0-2: 背压依赖 data_fetcher_ 存活。
    // //   当前时序安全：fetcher.stop() 只在所有 Publisher 完成后调用，
    // //   此时 readSeq ≈ writeSeq，背压条件不成立。
    // //   若将来改成"持续运行"模式，需要在 fetcher.stop() 后
    // //   调用 broker.setDataFetcher(nullptr) 显式解绑，
    // //   否则 publish 会在背压条件里永久自旋。
    // if (data_fetcher_) {
    //     while (ring_.writeSeq() - data_fetcher_->readSeq() >= CONSUME_LAG_LIMIT) {
    //         CPU_PAUSE();
    //     }
    // }

    // [修改点2] 改读 Broker 自己的原子量，与 fetcher 生命周期彻底解耦。
    // 256k << MAX_CAP(1M)，保护 SenderDataItem 裸指针不被绕圈覆盖（P0-2）。
    if (backpressure_enabled_.load(std::memory_order_relaxed)) {
        // 检查到消费者落后时, 触发背压的落后阈值
        while (ring_.writeSeq() - downstream_seq_.load(std::memory_order_acquire) >= CONSUME_LAG_LIMIT) {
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
            LOG_WARN(5000, "Broker shutdown, 排空提交序号至 committed_seq_queue_ 后退出!");

            CPU_PAUSE(); 
        }
        PROBE_RECORD(PROBE_BROKER_ENQUEUE, seq, committed_seq_queue_.size());
    } else {
        // 接收端：无 writer 线程，写完立即推进读水位（写即提交）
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
    //   150000 → 2000000（约 150ms → 约 2s @ 1M msg/s）。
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
    // 绑核：排序官独占核（原逻辑不变）
    int core = CorePlanner::instance().acquireExclusive(CoreRole::WRITER, "broker-writer");
    if (core >= 0) {
        pin_thread_to_core(core);
        LOG_INFO("Broker writer 绑核 %d", core);
    } else {
        LOG_WARN("Broker writer 未绑核（无可用独占核）");
    }

    constexpr size_t COMMIT_BATCH_SIZE = 64;
    constexpr uint64_t WRITER_BATCH_DELAY_US = 50;

    uint64_t latest_commit_seq = ring_.writeSeq();
    // 批提交 seq 序列, 标量完全够用, vector 非必要
    std::vector<uint64_t> pended_batch_seqs;
    // 批提交场景下, 防止内存再分配
    pended_batch_seqs.reserve(COMMIT_BATCH_SIZE);
    uint64_t batch_start_ns = 0;
    uint64_t total_published_batch_count = 0;
    uint64_t total_published_seq_count = 0;

    // ------------------------------------------------------------------
    // [DC-3a] flushing_pended_batch 与旧实现逐行一致
    // 提交水位推进是排序官的串行本质工作，不涉及本次解耦。
    // ------------------------------------------------------------------
    auto flushing_pended_batch = [&]() {
        if (pended_batch_seqs.empty()) {
            return;
        }
        // 待提交[推进]的最大 seq [水位]
        uint64_t committing_watermark = pended_batch_seqs.back() + 1;
        // 提交本批最大 seq [水位]
        if (ring_.commitBatch(committing_watermark)) {
            total_published_batch_count++;
            total_published_seq_count += pended_batch_seqs.size();
            PROBE_RECORD(PROBE_WRITER_COMMIT, committing_watermark, pended_batch_seqs.size());
            // [RX-LAT] 提交批延迟（µs）：批内第一条入批 → flush
            if (batch_start_ns != 0) {
                probe_lat(LAT_WRITER_COMMIT_US).add((now_steady_ns() - batch_start_ns) / 1000);
            }
        }
        // 清空内容但不释放内存
        pended_batch_seqs.clear();
        batch_start_ns = 0;
    };

    // ------------------------------------------------------------------
    // [DC-3b] enqueue_hole：职责收缩为"只回填 ring"
    //
    // 原委：旧实现在此额外借用池对象、构造 len=0 的 WAL 占位请求并
    // 推入 wal_queue_——因为旧设计要求 publishChain 侧构建载荷快照。
    // 解耦后该特判自然蒸发：walLoop 在消费点直读本槽位，读到的就是
    // len=0 / FRAG_UNKNOWN，append 出的占位记录与旧实现构造的逐字段
    // 相同——[P2] 的"len==0 即空洞"语义全程贯通，两端无需任何新协议。
    //
    // 保留不变：回填 ring 本身。下游"slot.seq == rseq"恒成立的不变式
    // （DataFetcher[F3-2] / AdaptiveSubscriber[F3-1] 空洞分支收敛到
    // 快路径）依赖它；FRAG_UNKNOWN 防残留位被拼包器误读为 FIRST/LAST。
    // ------------------------------------------------------------------
    auto enqueue_hole = [&](uint64_t hole_seq) {
        static std::atomic<uint64_t> holes{0};
        uint64_t throttle_count = holes.fetch_add(1, std::memory_order_relaxed);
        LOG_WARN(1000, "[WRITER] seq=%llu 槽位丢失，回填 len=0 占位（累计 %llu）",
                 (unsigned long long)hole_seq, (unsigned long long)throttle_count);
        Slot& slot = ring_.slotAtMut(hole_seq);
        slot.len       = 0;
        slot.fragState = FRAG_UNKNOWN;
        slot.seq       = hole_seq;
        // [DC-3b] WAL 占位不再在此构造——序号由调用方统一交接到
        // walLoop（见 push_wal_seq），占位记录由消费点直读产生。
    };

    // ------------------------------------------------------------------
    // [DC-3c] push_wal_seq：序号交接（旧：池借用+拷贝+入队；新：仅入队）
    //
    // 队列满 = WAL 积压：这是背压传导链的中间环
    // （wal_seq_queue_ 满 → 此处自旋 → committed_seq_queue_ 积压 → Publisher
    // 自旋）。队列容量与旧 wal_queue_ 相同（8192），传导链的时序
    // 特性不变——磁盘停顿仍在 ~8ms 内自动掐慢源头。
    // ------------------------------------------------------------------
    auto pushing_wal_seq_queue = [&](uint64_t seq) {
        while (!wal_seq_queue_.push(seq)) {
            CPU_PAUSE();
        }
        PROBE_RECORD(PROBE_BROKER_ENQUEUE, seq, wal_seq_queue_.size());
    };

    // ------------------------------------------------------------------
    // [DC-3d] pending_sorted_seq：连锁放行（候车室排水）
    //
    // 结构与旧实现一致（find(latest_commit_seq) 链式推进，均摊 O(1)）。
    // 变化仅一处：候车 seq 的"构建 WAL 请求"换成"pushing_wal_seq_queue"。
    // 候车 seq 同样可能丢数据——槽位章校验失败时走 enqueue_hole
    // 回填（[修改点2] 语义原样保留：跳过空洞必须补占位，否则 WAL
    // 段内连续性破坏、idx 定位公式失效、重传静默错位）。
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

            pended_batch_seqs.push_back(pending_seq);
            // pending_sorted_seq 写批开始时间, flushing_pended_batch 回收伏笔并清空时间
            if (batch_start_ns == 0) batch_start_ns = now_steady_ns();
            // 抹除已消费的 seq
            sorted_seq_set_.erase(it);
            // 将本次已提交的 seq 计入 latest_commit_seq
            latest_commit_seq = pending_seq + 1;
            // 继续查找最后一次提交过的 seq
            it = sorted_seq_set_.find(latest_commit_seq);
        }
        // 背压迟滞解除（原逻辑不变：1M 开 / 512k 关——迟滞防抖）
        if (!sorted_seq_set_.empty()
            && backpressure_enabled_.load(std::memory_order_acquire)
            && sorted_seq_set_.size() < PENDING_SET_LIMIT / 2) {
            backpressure_enabled_.store(false, std::memory_order_release);
            LOG_INFO("[WRITER] sorted_seq_set_ 回落至 %zu, 解除背压", sorted_seq_set_.size());
        }
    };

    // ------------------------------------------------------------------
    // [DC-3e] sorting_committed_seq 排序官只剩串行本质
    //
    // 旧实现在 seq == latest_commit_seq 分支里做池借用 + 256B 拷贝 +
    // wal_queue_ 入队（~110ns/条的可并行工作熔合在串行核上）；
    // 新实现仅 push 序号（~40ns）。排序/验章/候车室/连锁放行逻辑
    // 逐行保留，含 [修改点3] 的"先排序后验数据"次序解耦与
    // [修改点4] 的 mismatch 占位推进。
    //
    // ★ 顺手修正（对齐说明 A6）：空洞 seq 现在显式进入 batch_seqs。
    //   原委：commitBatch 的水位 = pended_batch_seqs.back() + 1。若空洞 seq
    //   不入批且它恰是空闲期前的最后一条，提交水位将停在空洞之下，
    //   fetcher（读提交水位）会在空洞处停滞，直到下一条消息到达才
    //   解锁——空闲期的一次性停滞。入批后水位无条件越过空洞。
    // ------------------------------------------------------------------
    auto sorting_committed_seq = [&](uint64_t seq) {
        if ((seq % 1000) == 0) {
            PROBE_RECORD(PROBE_WRITER_PENDING, seq, sorted_seq_set_.size());
        }

        // [修改点3] 排序判断先行：排序与数据丢失两条路径解耦
        // 已提交 seq [乱序]到达待排序门闩, 只有[乱序]到达的 seq 需要排序, 进自动排序 set
        if (seq > latest_commit_seq) {
            // 分支①：抢先了，进候车室；满仓熔断（1M ≈ 1s 缓冲）
            // [软熔断]即使满足背压条件, seq 依旧可以进入, 并未被丢弃
            if (sorted_seq_set_.size() >= PENDING_SET_LIMIT
                && !backpressure_enabled_.load(std::memory_order_relaxed)) {
                // 触发背压
                backpressure_enabled_.store(true, std::memory_order_release);
                LOG_WARN(1000, "[WRITER] sorted_seq_set_ 满 %zu, 开启背压",
                         sorted_seq_set_.size());
            }
            // seq 通过带排序门闩, 在 set 内自动排序
            sorted_seq_set_.insert(seq);
            // 已完成职责, 提前返回
            return;
        }
        // 绕圈 seq 告警将被丢弃
        if (seq < latest_commit_seq) {
            // 分支②：过期号，丢弃（节流日志）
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
        pushing_wal_seq_queue(seq);                 // [DC-3c] 空洞与正常统一交接
        pended_batch_seqs.push_back(seq);  // 空洞也入批：提交水位必须越过它
        if (batch_start_ns == 0) batch_start_ns = now_steady_ns();
        latest_commit_seq = seq + 1;
        pending_sorted_seq();
        if (pended_batch_seqs.size() >= COMMIT_BATCH_SIZE) flushing_pended_batch();
    };

    // ------------------ 主循环（结构与旧实现一致） ------------------
    while (writer_running_.load(std::memory_order_acquire)) {
        uint64_t seq;
        // 从 commit
        if (!committed_seq_queue_.pop(seq)) {
            // 队列空：短自旋 + 批龄检查 + 让出 CPU（原逻辑不变）
            for (int i = 0; i < 1000; ++i) {
                if (!committed_seq_queue_.empty()) break;
                CPU_PAUSE();
            }
            if (batch_start_ns != 0 && !pended_batch_seqs.empty()) {
                uint64_t now = now_steady_ns();

                if (now - batch_start_ns >= WRITER_BATCH_DELAY_US * 1000ULL) {
                    // 强制推进水位
                    flushing_pended_batch();   // 时触发：批最多"新鲜 50µs"，低流量延迟有界
                }
            }
            std::this_thread::yield();
            continue;
        }
        // publish chain: commit->sort->pend->flush
        sorting_committed_seq(seq);
    }

    // ------------------ 排水（drain，原逻辑不变） ------------------
    // 契约：shutdown 前所有 Publisher 已 join（入口门闩保证无新数据）。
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
             total_published_batch_count ? (double)total_published_seq_count / total_published_batch_count : 0.0);
}

void Broker::walAppendBranch() {
    int core = CorePlanner::instance().acquireExclusive(CoreRole::WAL, "broker-wal");
    if (core >= 0) {
        pin_thread_to_core(core);
        LOG_INFO("Broker wal 绑核 %d", core);
    }

    constexpr size_t BATCH_SIZE = 64;
    constexpr uint64_t WAL_BATCH_DELAY_US = 50;
    // 调大 → 落盘批更大，IOPS 更低，但 WAL 延迟增加。
    // 调小 → 落盘更频繁，IOPS 上升。（原注释保留）

    // 标量完全够用, 数组非必要
    uint64_t seq_batch[BATCH_SIZE];
    size_t count = 0;
    uint64_t batch_start_ns = 0;
    uint64_t batch_count = 0;
    uint64_t timeout_triggers = 0;
    uint64_t total_appended = 0;
    uint64_t placeholder_count = 0;

    // ------------------------------------------------------------------
    // [DC-4a] flushing_pended_batch 消费点直读槽位
    //
    // 原委：旧实现遍历"载荷快照请求"逐条 append + 归还池对象。
    // 新实现按序号回读 ring 槽位、直接 append：
    //   1) 载荷路径 槽位→池对象→磁盘 变 槽位→磁盘，省一次 256B 拷贝；
    //   2) 槽位稳定性依据 [DC-2] 的不变式（领先量 ≤16.4k ≪ 环容量
    //      1M），批内最长滞留 50µs 远小于覆盖周期；
    //   3) 防御纵深统一：章校验失败或 len 非法，一律按 len=0 /
    //      FRAG_UNKNOWN 写入占位记录——保证 WAL"每个 seq 恰好一条
    //      记录"的段内连续性不被任何异常路径破坏（idx = seq -
    //      start_seq 定位公式成立的前提，见 WAL 站 [修改点5]）。
    //      publishChain 已验章，此分支正常永不触发，属保险丝。
    //
    // ★ I-WAL 时序对照（不变式 I：重传请求到达时数据必须可服务）：
    //   解耦前后 δ（WAL 可服务滞后）构成完全一致——队列滞后 +
    //   50µs 批节奏 + append 本身；拷贝只是 append 的前置工序，
    //   换线程执行不改变可用时刻。队列深度、背压链、暴露窗口
    //   （磁盘停顿时 ≤8~16ms 管道内容）均不变。约束依旧由余量
    //   保证（稳态 100 倍），结构性兜底归双源查找方案（另行排期）。
    // ------------------------------------------------------------------
    auto flushing_pended_batch = [&]() {
        PROBE_RECORD(PROBE_WAL_BATCH, count, batch_count);
        for (size_t i = 0; i < count; ++i) {
            const uint64_t seq = seq_batch[i];
            const Slot& slot = ring_.slotAt(seq);
            uint32_t len = slot.len;
            uint8_t  st  = slot.fragState;
            if (slot.seq != seq || len > MAX_MSG_SIZE) {
                LOG_WARN(1000, "[WAL] seq=%llu 槽位异常（slot.seq=%llu len=%u），按占位写入",
                         (unsigned long long)seq,
                         (unsigned long long)slot.seq, (unsigned)slot.len);
                len = 0;
                st  = FRAG_UNKNOWN;
                ++placeholder_count;
            }
            wal_->append(seq, slot.payload, len, st);   // 单拷贝：槽位→磁盘
            ++total_appended;
        }
        count = 0;
        batch_start_ns = 0;
        ++batch_count;
    };

    // ------------------ 主循环（结构与旧实现一致） ------------------
    while (wal_running_.load(std::memory_order_acquire)) {
        uint64_t seq;
        if (!wal_seq_queue_.pop(seq)) {
            // 队列空：批龄检查 + 短自旋 + 让出 CPU（原逻辑不变）
            if (count > 0 && batch_start_ns != 0) {
                uint64_t now = now_steady_ns();
                // 超时强制落盘
                if (now - batch_start_ns >= WAL_BATCH_DELAY_US * 1000ULL) {
                    flushing_pended_batch();                       // 时触发强制落盘
                    ++timeout_triggers;
                    PROBE_RECORD(PROBE_WAL_TIMEOUT, timeout_triggers, 0);
                }
            }
            for (int i = 0; i < 100; ++i) { CPU_PAUSE(); }
            std::this_thread::yield();
            continue;
        }
        if (count == 0) batch_start_ns = now_steady_ns();
        seq_batch[count++] = seq;
        PROBE_RECORD(PROBE_WAL_POP, seq, 0);
        if (count >= BATCH_SIZE) flushing_pended_batch();          // 量触发
    }

    // ------------------ 排水（drain） ------------------
    // 契约：writerLoop 先于本线程停止（析构次序：writer → wal），
    // writer 排水期间推入的序号全部在此落地，停机不丢已入队数据。
    uint64_t remaining = 0;
    uint64_t seq;
    while (wal_seq_queue_.pop(seq)) {
        seq_batch[count++] = seq;
        if (count >= BATCH_SIZE) flushing_pended_batch();
        ++remaining;
    }
    if (count > 0) flushing_pended_batch();
    LOG_INFO("[WAL] 退出：排水 %llu 条 | 总追加 %llu | 总批次 %llu（量触发为主为健康）| "
             "超时触发 %llu | 异常占位 %llu",
             (unsigned long long)remaining,
             (unsigned long long)total_appended,
             (unsigned long long)batch_count,
             (unsigned long long)timeout_triggers,
             (unsigned long long)placeholder_count);
}