// Coordinator.h
#pragma once

#include <atomic>
#include <mutex>
#include <condition_variable>
#include <thread>
#include <memory>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <chrono>
#include <algorithm>
#include <vector>
#include "PlatformUtil.h"
#include "Logger.h"
#include "CorePlanner.h"
#include "LockFreeQueue.h"
#include "ConsumerBase.h"
#include "MultiTierRingBuffer.h"
#include "Probe.h"

// 全局唤醒版本号 (定义在 Coordinator.cxx) 
extern std::atomic<uint64_t> g_wake_version;

// ============================================================
// PerConsumerCtx —— 每个消费者的专属上下文
// ============================================================
struct alignas(64) PerConsumerCtx {
    std::atomic<uint32_t> per_epoch{0};
    std::atomic<uint64_t> last_wake_version{0};
    std::atomic<uint64_t> consumed_version{0};
};
static_assert(sizeof(PerConsumerCtx) <= 64, "PerConsumerCtx should fit one cache line");

// ============================================================
// ShardContext —— 每个分片的上下文 (不可复制，不可移动) 
//   每个分片由 dispatcher + agent 两个线程协作：
//     - dispatcher: 扫描本分片消费者的 target_seq，推入 L1 队列
//     - agent:      从 L1 取出 consumer_id，精准唤醒对应的 per_epoch
// ============================================================
struct ShardContext {
    // ---------- 静态配置 ----------
    size_t shard_id_;
    size_t start_slot_idx_;
    size_t end_slot_idx_;
    ConsumerSlot* slots_base_;
    MultiTierRingBuffer* ring_;

    // ---------- 同步面 ----------
    alignas(64) std::atomic<uint32_t> global_epoch_{0};      // agent 唤醒用
    alignas(64) std::atomic<uint32_t> dispatcher_epoch_{0};  // dispatcher 唤醒用

    // ---------- 数据面 ----------
    MPSCQueue<uint32_t, 1024> l1_queue_;

    // ---------- 线程 ----------
    std::thread dispatcher_thread_;
    std::atomic<bool> running_;

    std::thread agent_thread_;
    std::atomic<bool> agent_running_;

    std::vector<PerConsumerCtx*>* consumer_ctx_lookup_;

    // ---------- 构造 / 析构 ----------
    ShardContext(size_t id, 
                 size_t start, 
                 size_t end,
                 ConsumerSlot* slots, 
                 MultiTierRingBuffer* ring,
                 std::vector<PerConsumerCtx*>* lookup)
        : shard_id_(id), 
          start_slot_idx_(start), 
          end_slot_idx_(end),
          slots_base_(slots), 
          ring_(ring),
          running_(false),
          agent_running_(false), 
          consumer_ctx_lookup_(lookup) {}

    ShardContext(const ShardContext&) = delete;
    ShardContext& operator=(const ShardContext&) = delete;
    ShardContext(ShardContext&&) = delete;
    ShardContext& operator=(ShardContext&&) = delete;

    // ---------- 生命周期 ----------
    void start();
    void stop();
    void request_scan();

    // ---------- 线程主函数 ----------
    void dispatcher_loop();
    void agent_loop();

private:
    // 精准唤醒一个消费者
    inline void wake_consumer(uint32_t consumer_id) {
        if (!consumer_ctx_lookup_) return;
        if (consumer_id >= consumer_ctx_lookup_->size()) return;
        PerConsumerCtx* ctx = (*consumer_ctx_lookup_)[consumer_id];
        if (!ctx) return;

        ctx->per_epoch.fetch_add(1, std::memory_order_release);
        futex_wake(&ctx->per_epoch, 1);
    }
};

// ============================================================
// RootCoordinator —— 根协调器
//   职责：
//     1. 接收 PhysicalExecutor 的 notify_commit 通知
//     2. 扇出到所有 ShardContext，触发 request_scan
//     3. 管理 ConsumerSlot 数组的生命周期
// ============================================================
class RootCoordinator {
public:
    RootCoordinator(size_t num_consumers, MultiTierRingBuffer* ring);
    ~RootCoordinator();

    RootCoordinator(const RootCoordinator&) = delete;
    RootCoordinator& operator=(const RootCoordinator&) = delete;

    // ---------- Committer 专用接口 ----------
    // 由 PhysicalExecutor 在 commit_batch 之后调用
    void notify_commit();

    // ---------- 消费者专用接口 ----------
    ConsumerSlot& getSlot(uint32_t consumer_id);
    size_t getShardId(uint32_t consumer_id) const;

    // ---------- 生命周期 ----------
    void start_all();
    void stop_all();

    inline size_t shard_count() const { return shards_.size(); }

    // ---------- 消费者注册 ----------
    PerConsumerCtx* registerConsumer(uint32_t consumer_id);

    inline PerConsumerCtx* get_per_consumer_ctx(uint32_t consumer_id) {
        if (consumer_id >= consumer_ctx_lookup_.size()) return nullptr;
        return consumer_ctx_lookup_[consumer_id];
    }

    inline ShardContext* getShardById(size_t shard_id) {
        if (shard_id >= shards_.size()) return nullptr;
        return shards_[shard_id].get();
    }

private:
    void root_loop();

    MultiTierRingBuffer* ring_;

    // ConsumerSlot 数组用 aligned_alloc 分配，保证 64 字节对齐
    struct AlignedDeleter {
        void operator()(ConsumerSlot* p) const { std::free(p); }
    };
    std::unique_ptr<ConsumerSlot[], AlignedDeleter> slots_;
    std::vector<std::unique_ptr<ShardContext>> shards_;

    // 根协调器同步原语
    std::atomic<uint64_t> commit_epoch_{0};
    std::atomic<uint64_t> last_notified_epoch_{0};
    std::atomic<uint64_t> last_processed_epoch_{0};
    std::mutex mu_;
    std::condition_variable cv_;
    std::thread root_thread_;

    size_t num_consumers_;

    std::atomic<bool> running_{false};
    std::vector<std::unique_ptr<PerConsumerCtx>> all_contexts_;
    std::vector<PerConsumerCtx*> consumer_ctx_lookup_;

    bool verify_consumer_mapping() const;
};

// ============================================================
// TierManager —— 每个 Subscriber 专属的层级管理器
//   职责：监测 lag 变化，维护 current_tier_
//   特点：事件驱动 (层级切换时 notify) + 超时托底
// ============================================================
class TierManager {
public:
    using TierUpdateCallback =
        std::function<void(size_t new_tier, uint64_t tier_start)>;

    TierManager(const MultiTierRingBuffer* ring,
                std::atomic<uint64_t>* read_seq,
                std::atomic<size_t>* current_tier,
                TierUpdateCallback on_update,
                uint64_t timeout_us = 1000);

    ~TierManager();

    void start();
    void stop();

    // Subscriber 在层级切换时调用 (不是每次消费都调用) 
    void notify();

    size_t current_tier() const;

private:
    void run();
    void check_and_update();

    const MultiTierRingBuffer* ring_;
    std::atomic<uint64_t>* read_seq_;
    std::atomic<size_t>* current_tier_;
    TierUpdateCallback on_update_;
    uint64_t timeout_us_;

    std::atomic<bool> running_;
    std::thread thread_;
    std::mutex mu_;
    std::condition_variable cv_;
};