// Coordinator.cxx
#include "Coordinator.h"

// ============================================================
// 全局唤醒版本号
// ============================================================
std::atomic<uint64_t> g_wake_version{0};

// ============================================================
// ShardContext 实现
// ============================================================
void ShardContext::start() {
    if (running_.exchange(true)) return;

    dispatcher_thread_ = std::thread(&ShardContext::dispatcher_loop, this);
    set_thread_name(dispatcher_thread_.native_handle(), "shard%zu-disp", shard_id_);
    LOG_DEBUG("分片 %llu dispatcher 线程已启动",
              (unsigned long long)shard_id_);

    agent_running_.store(true);
    agent_thread_ = std::thread(&ShardContext::agent_loop, this);
    set_thread_name(agent_thread_.native_handle(), "shard%zu-agent", shard_id_);
    LOG_DEBUG("分片 %llu agent 线程已启动",
              (unsigned long long)shard_id_);
}

void ShardContext::stop() {
    if (!running_.exchange(false)) return;

    // 唤醒 dispatcher 退出
    dispatcher_epoch_.fetch_add(1, std::memory_order_release);
    futex_wake(&dispatcher_epoch_, 1);
    if (dispatcher_thread_.joinable()) dispatcher_thread_.join();

    // 唤醒 agent 退出
    agent_running_.store(false);
    global_epoch_.fetch_add(1, std::memory_order_release);
    futex_wake(&global_epoch_, 1);
    if (agent_thread_.joinable()) agent_thread_.join();

    LOG_DEBUG("分片 %llu 所有线程已停止",
              (unsigned long long)shard_id_);
}

void ShardContext::request_scan() {
    dispatcher_epoch_.fetch_add(1, std::memory_order_release);
    futex_wake(&dispatcher_epoch_, 1);
}

void ShardContext::dispatcher_loop() {
    std::string tag = "dispatcher-" + std::to_string(shard_id_);
    int core = CorePlanner::instance().acquireExclusive(
        CoreRole::DISPATCHER, tag);
    if (core >= 0) pin_thread_to_core(core);

    while (running_.load(std::memory_order_relaxed)) {
        uint32_t cur = dispatcher_epoch_.load(std::memory_order_acquire);
        futex_wait(&dispatcher_epoch_, cur);
        if (!running_.load(std::memory_order_relaxed)) break;

        uint64_t watermark = ring_->writeSeq();

        size_t pushed_count = 0;
        for (size_t id = start_slot_idx_; id < end_slot_idx_; ++id) {
            if (slots_base_[id].active.load(std::memory_order_acquire) &&
                slots_base_[id].target_seq.load(std::memory_order_acquire) < watermark) {
                while (!l1_queue_.push(static_cast<uint32_t>(id))) { CPU_PAUSE(); }
                ++pushed_count;
            }
        }

        if (pushed_count > 0) {
            LOG_TRACE("[DISPATCHER] Shard %llu pushed %llu IDs to L1",
                      (unsigned long long)shard_id_,
                      (unsigned long long)pushed_count);
            futex_wake(&global_epoch_, 1);
        }
    }
}

void ShardContext::agent_loop() {
    LOG_INFO("分片 %llu agent 线程启动",
             (unsigned long long)shard_id_);

    while (agent_running_.load(std::memory_order_relaxed)) {
        uint32_t cur = global_epoch_.load(std::memory_order_acquire);
        futex_wait(&global_epoch_, cur);
        if (!agent_running_.load(std::memory_order_relaxed)) break;

        uint32_t consumer_id;
        uint32_t popped_count = 0;
        while (l1_queue_.pop(consumer_id)) {
            ++popped_count;
            wake_consumer(consumer_id);
        }

        if (popped_count > 0) {
            LOG_TRACE("[AGENT] Shard %llu woke %llu consumers",
                      (unsigned long long)shard_id_,
                      (unsigned long long)popped_count);
        }
    }
    LOG_DEBUG("分片 %llu agent 线程退出",
              (unsigned long long)shard_id_);
}

// ============================================================
// RootCoordinator 实现
// ============================================================
RootCoordinator::RootCoordinator(size_t num_consumers, MultiTierRingBuffer* ring)
    : ring_(ring), num_consumers_(num_consumers), running_(false) {

    // 1. 分配 ConsumerSlot 数组 (64 字节对齐) 
    void* raw = ::aligned_alloc(alignof(ConsumerSlot),
                                 num_consumers * sizeof(ConsumerSlot));
    if (!raw) {
        LOG_ERROR("aligned_alloc 失败，请求 %llu 字节",
                  (unsigned long long)(num_consumers * sizeof(ConsumerSlot)));
        throw std::bad_alloc();
    }
    slots_.reset(static_cast<ConsumerSlot*>(raw));
    for (size_t i = 0; i < num_consumers; ++i) {
        new (&slots_.get()[i]) ConsumerSlot();
    }

    // 2. 初始化查找表
    consumer_ctx_lookup_.resize(num_consumers_, nullptr);

    // 3. 根据 CPU 核心数和 CorePlanner 决定分片数
    size_t num_cores = std::thread::hardware_concurrency();
    if (num_cores == 0) num_cores = 1;

    // ★ 修复：shard 数不应该超过 consumer 数。
    //   原实现 min(num_cores, 8) 在单 consumer 场景会启动 8 个 shard，
    //   16 个 dispatcher/agent 线程挤占 CorePlanner 的 domain 内核心，
    //   导致 4 个 UDPSwiftRXLane 有 2 个拿不到核 (unbound) 。
    //   改成按 consumer 数，单 consumer → 1 shard → 2 线程，释放 14 核。
    size_t num_shards = std::min<size_t>(num_consumers_, 8);
    if (num_shards == 0) num_shards = 1;
    int planner_avail = CorePlanner::instance().availableFor(CoreRole::DISPATCHER);
    if (planner_avail > 0 && num_shards > (size_t)planner_avail) {
        num_shards = (size_t)planner_avail;
    }
    if (num_shards == 0) num_shards = 1;

    LOG_INFO("RootCoordinator 初始化: consumers=%llu, cores=%llu, shards=%llu",
             (unsigned long long)num_consumers,
             (unsigned long long)num_cores,
             (unsigned long long)num_shards);

    // 4. 均匀分配分片区间
    size_t slots_per_shard = num_consumers / num_shards;
    size_t remainder = num_consumers % num_shards;
    size_t start = 0;

    shards_.reserve(num_shards);
    for (size_t i = 0; i < num_shards; ++i) {
        size_t end = start + slots_per_shard + (i < remainder ? 1 : 0);
        if (end > num_consumers) end = num_consumers;
        if (start >= end) break;

        shards_.emplace_back(new ShardContext(
            i, start, end, slots_.get(), ring_, &consumer_ctx_lookup_));

        LOG_DEBUG("分片 %llu: 负责 Slot [%llu, %llu)，消费者数 %llu",
                  (unsigned long long)i,
                  (unsigned long long)start,
                  (unsigned long long)end,
                  (unsigned long long)(end - start));

        for (size_t id = start; id < end; ++id) {
            auto ctx = new PerConsumerCtx();
            all_contexts_.emplace_back(ctx);
            consumer_ctx_lookup_[id] = ctx;
        }

        start = end;
    }

    if (!verify_consumer_mapping()) {
        LOG_ERROR("RootCoordinator: consumer 上下文映射不完整");
        abort();
    }
}

RootCoordinator::~RootCoordinator() {
    stop_all();
}

PerConsumerCtx* RootCoordinator::registerConsumer(uint32_t consumer_id) {
    if (consumer_id >= consumer_ctx_lookup_.size()) {
        LOG_ERROR("registerConsumer: consumer_id %u out of range (max %llu)",
                  consumer_id,
                  (unsigned long long)consumer_ctx_lookup_.size());
        return nullptr;
    }
    PerConsumerCtx* ctx = consumer_ctx_lookup_[consumer_id];
    if (!ctx) {
        LOG_ERROR("registerConsumer: consumer_id %u has no context", consumer_id);
    }
    return ctx;
}

bool RootCoordinator::verify_consumer_mapping() const {
    for (size_t id = 0; id < consumer_ctx_lookup_.size(); ++id) {
        if (consumer_ctx_lookup_[id] == nullptr) {
            LOG_ERROR("verify_consumer_mapping: consumer %llu has no context",
                      (unsigned long long)id);
            return false;
        }
    }
    return true;
}

void RootCoordinator::start_all() {
    if (running_.exchange(true)) return;
    for (auto& shard : shards_) {
        shard->start();
    }
    root_thread_ = std::thread(&RootCoordinator::root_loop, this);
    set_thread_name(root_thread_.native_handle(), "coord-root");
    LOG_INFO("RootCoordinator 已启动，共 %llu 个分片",
             (unsigned long long)shards_.size());
}

void RootCoordinator::stop_all() {
    if (!running_.exchange(false)) return;
    for (auto& shard : shards_) { shard->stop(); }
    {
        // ★ 让 root_loop 的 pred 重新检查 running_，并确保通知不落在
        //   "pred 已检查、尚未 wait" 的窗口里丢失
        std::lock_guard<std::mutex> lk(mu_);
    }
    cv_.notify_all();
    if (root_thread_.joinable()) root_thread_.join();
    LOG_INFO("RootCoordinator 已停止");
}

// ============================================================
// notify_commit —— 合并通知
//   多个 PhysicalExecutor commit 在短时间内连续触发时，
//   只有第一个真正 notify_one，后续的被合并，避免无效唤醒。
// ============================================================
void RootCoordinator::notify_commit() {
    uint64_t old_epoch = commit_epoch_.fetch_add(1, std::memory_order_release);
    uint64_t new_epoch = old_epoch + 1;

    PROBE_RECORD(PROBE_NOTIFY, new_epoch, 0);

    uint64_t processed = last_processed_epoch_.load(std::memory_order_acquire);
    uint64_t last_notified = last_notified_epoch_.load(std::memory_order_acquire);

    if (processed >= new_epoch) return;
    if (last_notified > processed) return;

    if (last_notified_epoch_.compare_exchange_weak(
            last_notified, new_epoch,
            std::memory_order_acq_rel,
            std::memory_order_acquire)) {
        std::lock_guard<std::mutex> lk(mu_);
        cv_.notify_one();
    }
}

void RootCoordinator::root_loop() {
    pin_thread_to_core(ROOT_LOOP_PIN_CORE);
    uint64_t last_epoch = 0;

    while (running_.load(std::memory_order_relaxed)) {
        std::unique_lock<std::mutex> lk(mu_);
        cv_.wait(lk, [&] {
            return commit_epoch_.load(std::memory_order_acquire) > last_epoch
                || !running_.load(std::memory_order_relaxed);
        });
        if (!running_.load()) break;

        uint64_t cur_epoch = commit_epoch_.load(std::memory_order_acquire);
        last_epoch = cur_epoch;
        last_processed_epoch_.store(cur_epoch, std::memory_order_release);
        lk.unlock();

        for (auto& shard : shards_) {
            shard->request_scan();
        }

        last_notified_epoch_.store(last_epoch, std::memory_order_release);
    }
}

ConsumerSlot& RootCoordinator::getSlot(uint32_t consumer_id) {
    if (consumer_id >= num_consumers_) {
        LOG_ERROR("consumer_id %u out of range, max %llu",
                  consumer_id, (unsigned long long)num_consumers_);
        abort();
    }
    return slots_.get()[consumer_id];
}

size_t RootCoordinator::getShardId(uint32_t consumer_id) const {
    // 分片区间是连续等分的，可以直接算
    // 但如果分片数较少 (≤8) ，线性搜索成本也可接受
    for (size_t i = 0; i < shards_.size(); ++i) {
        if (consumer_id >= shards_[i]->start_slot_idx_ &&
            consumer_id < shards_[i]->end_slot_idx_) {
            return i;
        }
    }
    return shards_.size() - 1;   // 兜底
}

// ============================================================
// TierManager 实现
// ============================================================
TierManager::TierManager(const MultiTierRingBuffer* ring,
                         std::atomic<uint64_t>* read_seq,
                         std::atomic<size_t>* current_tier,
                         TierUpdateCallback on_update,
                         uint64_t timeout_us)
    : ring_(ring)
    , read_seq_(read_seq)
    , current_tier_(current_tier)
    , on_update_(std::move(on_update))
    , timeout_us_(timeout_us)
    , running_(false) {}

TierManager::~TierManager() {
    stop();
}

void TierManager::start() {
    if (running_.exchange(true)) return;
    thread_ = std::thread(&TierManager::run, this);
}

void TierManager::stop() {
    if (!running_.exchange(false)) return;
    cv_.notify_all();
    if (thread_.joinable()) thread_.join();
}

void TierManager::notify() {
    cv_.notify_one();
}

size_t TierManager::current_tier() const {
    return current_tier_->load(std::memory_order_acquire);
}

void TierManager::run() {
    while (running_.load(std::memory_order_relaxed)) {
        std::unique_lock<std::mutex> lk(mu_);

        // 双重唤醒：notify() 或超时托底
        cv_.wait_for(lk, std::chrono::microseconds(timeout_us_), [this]() {
            return !running_.load(std::memory_order_relaxed);
        });

        if (!running_.load(std::memory_order_relaxed)) break;
        check_and_update();
    }
}

void TierManager::check_and_update() {
    uint64_t wseq = ring_->writeSeq();
    uint64_t rseq = read_seq_->load(std::memory_order_acquire);

    if (rseq > wseq) return;

    uint64_t lag = wseq - rseq;
    size_t target_tier = TierPolicy::select_tier(lag);

    // 超出最大容量 → 物理覆盖
    if (target_tier == MultiTierRingBuffer::COUNT) {
        size_t old_tier = current_tier_->load(std::memory_order_relaxed);
        if (old_tier != MultiTierRingBuffer::COUNT) {
            current_tier_->store(MultiTierRingBuffer::COUNT,
                                 std::memory_order_release);
            if (on_update_) on_update_(MultiTierRingBuffer::COUNT, 0);
            LOG_DEBUG("TierManager: 层级切换 %llu -> COUNT (超出容量), lag=%llu",
                      (unsigned long long)old_tier,
                      (unsigned long long)lag);
        }
        return;
    }

    size_t old_tier = current_tier_->load(std::memory_order_relaxed);
    if (target_tier != old_tier) {
        current_tier_->store(target_tier, std::memory_order_release);
        uint64_t tier_start = (wseq > TierPolicy::tier_capacity(target_tier))
                            ? wseq - TierPolicy::tier_capacity(target_tier)
                            : 0;
        if (on_update_) on_update_(target_tier, tier_start);
        LOG_DEBUG("TierManager: 层级切换 %llu -> %llu, lag=%llu",
                  (unsigned long long)old_tier,
                  (unsigned long long)target_tier,
                  (unsigned long long)lag);
    }
}