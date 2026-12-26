// AdaptiveSubscriber.cxx
#include "AdaptiveSubscriber.h"
#include "Logger.h"
#include "Probe.h"
#include <chrono>
#include <thread>
#include <cstdio>
#include <cstdlib>

// 全局唤醒版本号（定义在 Coordinator.cxx）
extern std::atomic<uint64_t> g_wake_version;

// ============================================================
// 构造
// ============================================================
AdaptiveSubscriber::AdaptiveSubscriber(
    const std::string& name,
    MultiTierRingBuffer& ring,
    const MessageHandler& handler,
    RootCoordinator& coordinator,
    uint32_t consumer_id,
    int pin_core,
    uint64_t tier_check_interval_us,
    int force_tier)
    : name_(name)
    , ring_(ring)
    , handler_(handler)
    , coordinator_(coordinator)
    , consumer_id_(consumer_id)
    , shard_id_(static_cast<uint32_t>(coordinator_.getShardId(consumer_id_)))
    , current_tier_(0)
    , tier_start_(0)
    , running_(false)
    , pin_core_(pin_core)
    , force_tier_(force_tier)
    , tier_manager_(
          &ring,
          &tier_read_seq_,
          &current_tier_,
          [this](size_t new_tier, uint64_t tier_start) {
              size_t old_tier = current_tier_.load(std::memory_order_relaxed);
              if (new_tier != old_tier) {
                  if (new_tier > old_tier) {
                      metrics_.downgrade_count.fetch_add(1, std::memory_order_relaxed);
                  } else {
                      metrics_.upgrade_count.fetch_add(1, std::memory_order_relaxed);
                  }
                  current_tier_.store(new_tier, std::memory_order_relaxed);
                  uint64_t now_ns = std::chrono::steady_clock::now()
                                        .time_since_epoch().count();
                  if (metrics_.tier_enter_time_ns != 0) {
                      uint64_t stay = now_ns - metrics_.tier_enter_time_ns;
                      metrics_.tier_stay_ns.store(stay, std::memory_order_relaxed);
                  }
                  metrics_.tier_enter_time_ns = now_ns;
                  tier_start_ = tier_start;
              }
          },
          tier_check_interval_us) {

    my_ctx_ = coordinator_.registerConsumer(consumer_id_);
    if (!my_ctx_) {
        LOG_ERROR("AdaptiveSubscriber[%s] 注册消费者失败，consumer_id=%u",
                  name_.c_str(), consumer_id_);
        abort();
    }
    shard_ = coordinator_.getShardById(shard_id_);
    if (!shard_) {
        LOG_ERROR("AdaptiveSubscriber[%s] 获取分片指针失败，shard_id=%u",
                  name_.c_str(), shard_id_);
        abort();
    }

    coordinator_.getSlot(consumer_id_).target_seq = 0;

    LOG_INFO("AdaptiveSubscriber[%s] 创建，consumer_id=%u，分片=%u",
             name_.c_str(), consumer_id_, shard_id_);
}

// ============================================================
// 生命周期
// ============================================================
void AdaptiveSubscriber::start() {
    if (running_.exchange(true)) return;
    tier_manager_.start();
    thread_ = std::thread(&AdaptiveSubscriber::run, this);
    set_thread_name(thread_.native_handle(), "consumer%u", consumer_id_);
    LOG_INFO("AdaptiveSubscriber[%s] 启动", name_.c_str());
}

void AdaptiveSubscriber::stop() {
    if (!running_.exchange(false)) return;
    tier_manager_.stop();

    // 递增 per_epoch 保证 futex_wait 立即返回
    my_ctx_->per_epoch.fetch_add(1, std::memory_order_release);
    futex_wake(&my_ctx_->per_epoch, 1);

    if (thread_.joinable()) thread_.join();

    // ★ 线程已退，此时独占 reassembler_，收尾安全。
    //   不收尾的话，正在拼的那条永远停在 OPEN：
    //     - 消息守恒 opened_ == complete_ + Σabort_ + inMsg_ 会永久差 1；
    //     - 半个 buf_ 跟着对象一起释放，业务侧看不到任何异常。
    //   记在 AB_DRAIN 而不是 AB_UNKNOWN：正常停机也会 +1，不代表出错。
    reassembler_.drain();

    LOG_INFO("AdaptiveSubscriber[%s] 停止（拼包 read=%llu opened=%llu "
             "complete=%llu abort=%llu inMsg=%d）",
             name_.c_str(),
             (unsigned long long)reassembler_.fragmentsRead(),
             (unsigned long long)reassembler_.opened(),
             (unsigned long long)reassembler_.complete(),
             (unsigned long long)reassembler_.abortedTotal(),
             reassembler_.inMessage() ? 1 : 0);
}

// ============================================================
// 主循环
// ============================================================
void AdaptiveSubscriber::run() {
    std::string tag = "consumer-" + std::to_string(consumer_id_);
    int core = CorePlanner::instance().acquireExclusive(CoreRole::CONSUMER, tag);
    if (core < 0) core = pin_core_;
    if (core >= 0) pin_thread_to_core(core);

    // [RX-PERF ②A] 自旋预算（µs），RX_SPIN_US 环境变量可调，0=关闭
    static const uint64_t spin_ns = [] {
        const char* e = std::getenv("RX_SPIN_US");
        const unsigned long long us = e ? std::strtoull(e, nullptr, 10) : 20ull;
        return us * 1000ull;
    }();

    uint64_t my_rseq = 0;
    ConsumerSlot* my_slot = &coordinator_.getSlot(consumer_id_);
    my_slot->target_seq.store(0, std::memory_order_relaxed);
    my_slot->active.store(1, std::memory_order_release);

    while (running_.load(std::memory_order_relaxed)) {
        // 1. 消费所有可用数据
        {
            const uint64_t wseq0 = ring_.writeSeq();
            if (wseq0 > my_rseq) {
                // [RX-LAT] 每次唤醒只采样一次积压深度（条数）
                probe_lat(LAT_CONS_BACKLOG).add(wseq0 - my_rseq);
            }
            while (true) {
                uint64_t wseq = ring_.writeSeq();
                if (my_rseq >= wseq) break;
                consumeOne(my_slot, my_rseq);
            }
        }

        // 2. [RX-PERF ②A] 自适应自旋：预算内等新数据或精准唤醒，
        //    把高频提交下的 futex 往返（syscall+调度+缓存冷却）吸收成
        //    CPU_PAUSE。预算耗尽才走 futex 睡眠，低速率下浪费可忽略。
        if (spin_ns > 0) {
            const uint32_t cur0 = my_ctx_->per_epoch.load(std::memory_order_acquire);
            const uint64_t deadline = now_steady_ns() + spin_ns;
            long iters = 0;
            while (running_.load(std::memory_order_relaxed)) {
                if (ring_.writeSeq() > my_rseq) break;                     // 新数据
                if (my_ctx_->per_epoch.load(std::memory_order_acquire)
                        != cur0) break;                                    // 被精准唤醒
                if ((++iters & 63) == 0 && now_steady_ns() >= deadline) break;
                CPU_PAUSE();
            }
            if (ring_.writeSeq() > my_rseq) continue;   // 有活干，不睡
        }

        // 3. 预算耗尽才真正睡眠
        uint32_t cur = my_ctx_->per_epoch.load(std::memory_order_acquire);
        futex_wait(&my_ctx_->per_epoch, cur);
    }
    my_slot->active.store(0, std::memory_order_release);   // 线程退出前清零
}

// ============================================================
// 静态采样器：每 1000 条记录一次（避免刷屏）
// ============================================================
static ProbeSampler g_consume_sampler(1000);

// ============================================================
// 消费单条：正常路径读槽投递；异常路径（空洞/整圈覆盖/已提交空槽）
// 用"提交水位越过"统一兜底推进，绝不原地等待。
// ============================================================
inline void AdaptiveSubscriber::consumeOne(ConsumerSlot* my_slot, uint64_t& my_rseq) {
    const Slot& slot = ring_.slotAt(my_rseq);

    // [B-9] 只读一次 slot.seq：原来 if 读一次、后面 slotSeq 再读一次，
    // 两次之间写者若把槽改成 seq+MAX_CAP，就会走"整圈覆盖"分支跳 1M
    // 而不是 1 条。8 字节对齐读本身不会撕裂，但两次读不是同一瞬间。
    const uint64_t slotSeq0 = slot.seq;

    if (slotSeq0 == my_rseq && slot.len > 0) {
        // ---------- 正常路径：槽位有真实数据 ----------
        if (g_consume_sampler.should_record()) {
            PROBE_RECORD(PROBE_CONSUME, my_rseq, consumer_id_);
        }

        // [B-2] 交给拼包器，而不是直接给业务：一条消息可能由多片组成，
        // 拼包器负责"集齐再交付"。SINGLE 片会原样直通，零额外拷贝。
        //
        // feed() 的返回值恰好就是"这次交付了一条完整消息"：
        //   SINGLE → true（直通交付）
        //   LAST   → true（拼完交付）
        //   FIRST/MIDDLE/UNKNOWN → false
        // 所以 delivered 用 fetch_add(1)，只在真交付时写一次。
        const bool delivered_one = reassembler_.feed(
            MessageView{slotSeq0, slot.payload, slot.len, slot.fragState},
            my_rseq, handler_);

        metrics_.fragments_read.fetch_add(1, std::memory_order_relaxed);
        if (delivered_one) {
            metrics_.messages_delivered.fetch_add(1, std::memory_order_relaxed);
        }

        my_rseq++;
        my_slot->target_seq.store(my_rseq, std::memory_order_release);
        tier_read_seq_.store(my_rseq, std::memory_order_relaxed);
        return;
    }

    // ============================================================
    // [FIX-DELIVER] P0：越过"已提交但无数据"的区间
    //
    // 原委：SKIP-WAL（markEmpty）、死块占位（F7-1）、orphan 兜底
    // 提交的槽位形态是 len==0 且 slot.seq==my_rseq——已提交、永远
    // 不会有数据本体。原实现在这种槽位上只计数不前进（F3-1/F3-2
    // 与 slotSeq0==my_rseq&&len==0 的情形全部落入下面的异常分支后
    // 按旧逻辑逐条跳或干脆停住），delivered 冻结（实测卡在 200 万），
    // ring 在消费头前方被反复覆盖（日志实锤：环形覆盖跳跃
    // 丢 1048576 条 ×2，35s 丢 ~1000 万条已提交数据）。
    //
    // 原理：提交水位（write_seq_，由 commitBatch 唯一驱动）越过
    // my_rseq ⇒ 上游已明确放弃这段数据 ⇒ 消费者必须同步越过：
    // 计入丢失、推进到提交水位。水位没越过才是真的无数据，
    // 维持原有 F3-1/F3-2 语义。
    // ============================================================
    {
        const uint64_t wm = ring_.committedWatermark();
        if (wm > my_rseq) {
            const uint64_t lost = wm - my_rseq;
            lost_count_.fetch_add(lost, std::memory_order_relaxed);
            LOG_WARN(1000,
                     "[Consumer %u] 越过已提交空洞: %llu -> %llu（丢 %llu 条）",
                     consumer_id_,
                     (unsigned long long)my_rseq,
                     (unsigned long long)wm,
                     (unsigned long long)lost);
            my_rseq = wm;
            my_slot->target_seq.store(my_rseq, std::memory_order_release);
            tier_read_seq_.store(my_rseq, std::memory_order_relaxed);
            return;   // 外层 run() 的 while(true) 会立刻按新 rseq 重取
        }
        // wm == my_rseq：提交水位未动，说明上游还没放弃这段，
        // 走下面的原有区分逻辑（F3-1 / F3-2）。
    }

    // ============================================================
    // [F3-1] 区分"整圈覆盖"与"空洞"
    //
    // 槽位下标 = seq & (MAX_CAP-1)，所以槽内 seq 与 my_rseq 的差必然是
    // MAX_CAP 的整数倍：
    // - 差 == MAX_CAP：槽位被新一圈覆盖，内容确定丢失，只能跳到新一圈起点；
    // - 其它：这一条从未写过，属于空洞，只丢这一条。
    //
    // 注意：能走到这里说明提交水位还没越过 my_rseq（上面已兜底），
    // 所以两种情况都只发生在"数据在途但尚未提交"的窗口内，丢失量
    // 必然很小——真正的批量丢失已由上面的越过分支统一承担。
    // ============================================================
    const uint64_t slotSeq = slotSeq0;   // [B-9] 复用上面那一次读到的值
    const uint64_t cap = static_cast<uint64_t>(MultiTierRingBuffer::MAX_CAP);

    uint64_t target = 0;
    bool wrapped = false;
    if (slotSeq > my_rseq && (slotSeq - my_rseq) <= cap) {
        target = slotSeq;            // 整圈覆盖：跳到新一圈的第一个可读位置
        wrapped = true;
    } else {
        target = my_rseq + 1;        // 空洞：只丢这一条
    }

    const uint64_t skipped = target - my_rseq;
    lost_count_.fetch_add(skipped, std::memory_order_relaxed);

    if (wrapped) {
        LOG_WARN(1000,
                 "[Consumer %u] 环形缓冲被覆盖，跳跃 %llu -> %llu（丢 %llu 条）",
                 consumer_id_,
                 (unsigned long long)my_rseq,
                 (unsigned long long)target,
                 (unsigned long long)skipped);
    } else {
        // 空洞是常态（丢包/死块），限流打点，便于统计有损率
        LOG_DEBUG(1000,
                  "[Consumer %u] 空洞 seq=%llu（len 缺失），跳过 1 条",
                  consumer_id_,
                  (unsigned long long)my_rseq);
    }

    my_rseq = target;
    my_slot->target_seq.store(my_rseq, std::memory_order_release);
    tier_read_seq_.store(my_rseq, std::memory_order_relaxed);
}