// AdaptiveSubscriber.h
#pragma once

#include <atomic>
#include <thread>
#include <functional>
#include <string>
#include <chrono>
#include <cstdio>
#include "PlatformUtil.h"
#include "MultiTierRingBuffer.h"
#include "Coordinator.h"
#include "NetMessage.h"
#include "FragmentReassembler.h"      // [B-2]
#include "CorePlanner.h"
#include "Logger.h"

// ============================================================
// ConsumerMetrics —— 消费者性能统计
// ============================================================
struct ConsumerMetrics {
    std::atomic<uint64_t> fragments_read{0};     // [OBS] 进入拼包器的片数 (原 delivered) 
    std::atomic<uint64_t> messages_delivered{0}; // [OBS] 真正交到业务的消息条数
    std::atomic<uint64_t> read_seq{0};
    std::atomic<size_t>   current_tier{0};
    std::atomic<uint64_t> upgrade_count{0};
    std::atomic<uint64_t> downgrade_count{0};
    std::atomic<uint64_t> tier_stay_ns{0};
    uint64_t tier_enter_time_ns{0};
};

// ============================================================
// AdaptiveSubscriber —— 纯消费者
//   从 RingBuffer 读取数据，调用 handler
//   FEC 恢复由 FECBlockManager 完成
// ============================================================
class AdaptiveSubscriber {
public:
    AdaptiveSubscriber(
        const std::string& name,
        MultiTierRingBuffer& ring,
        const MessageHandler& handler,
        RootCoordinator& coordinator,
        uint32_t consumer_id,
        int pin_core = -1,
        uint64_t tier_check_interval_us = 1000,
        int force_tier = -1
    );

    ~AdaptiveSubscriber() { stop(); }

    AdaptiveSubscriber(const AdaptiveSubscriber&) = delete;
    AdaptiveSubscriber& operator=(const AdaptiveSubscriber&) = delete;

    void start();
    void stop();

    inline const std::string& name() const { return name_; }
    inline const ConsumerMetrics& metrics() const { return metrics_; }

    inline uint64_t delivered() const {
        return metrics_.messages_delivered.load(std::memory_order_relaxed);   // [OBS] 消息条数
    }

    // [OBS] 拼包守恒 (到达守恒 && 消息守恒) ，由 diag 输出处调用
    inline bool reassemblyBalanced() const { return reassembler_.balanced(); }

    // [OBS] 进片总数：到达守恒等式左边，也是"feed 被调了多少次"
    inline uint64_t reassemblerStats() const { return reassembler_.fragmentsRead(); }

    // [OBS] 同一件事的另一个来源：consumeOne 里每喂一片 +1。
    //   两个数必须相等；不等说明有片绕过了 feed() (或有人只改了一边) 。
    inline uint64_t fragmentsFed() const {
        return metrics_.fragments_read.load(std::memory_order_relaxed);
    }

    // [OBS] 消息侧：opened == complete + Σabort + inMsg
    inline uint64_t reassemblerOpened()   const { return reassembler_.opened(); }
    inline uint64_t reassemblerComplete() const { return reassembler_.complete(); }
    inline uint64_t reassemblerIllegal()  const { return reassembler_.illegal(); }
    inline uint64_t reassemblerInMsg()    const { return reassembler_.inMessage() ? 1u : 0u; }

    // [OBS] 中止分桶 (五类修法完全不同，所以必须分开看) 
    //   HOLE  = seq 跳号   → 丢包 / ring 覆盖 / CONSUME_LAG_LIMIT
    //   BND   = 边界错     → 发送端分片逻辑或拼包器 nextSeq_ 维护
    //   BIG   = 单条超限   → 应用层 chunk 太大
    //   UNK   = 恢复片打断 → FEC 恢复率 / 旁路状态 (D 之后应为 0 或极小) 
    //   DRAIN = 停机收尾   → 正常停机也会有，看量级不看有无
    inline uint64_t abortHole()     const { return reassembler_.abortHole(); }
    inline uint64_t abortBoundary() const { return reassembler_.abortBoundary(); }
    inline uint64_t abortOversize() const { return reassembler_.abortOversize(); }
    inline uint64_t abortUnknown()  const { return reassembler_.abortUnknown(); }
    inline uint64_t abortDrain()    const { return reassembler_.abortDrain(); }

    inline size_t currentTier() const {
        return current_tier_.load(std::memory_order_acquire);
    }

    inline uint64_t consumedSeq() const {
        return coordinator_.getSlot(consumer_id_).target_seq.load(
            std::memory_order_acquire);
    }

    inline uint64_t lost() const {
        return lost_count_.load(std::memory_order_relaxed);
    }

    inline uint64_t errorCount() const {
        return error_count_.load(std::memory_order_relaxed);
    }

private:
    void run();
    inline void consumeOne(ConsumerSlot* my_slot, uint64_t& my_rseq);

    std::string name_;
    MultiTierRingBuffer& ring_;
    MessageHandler handler_;

    RootCoordinator& coordinator_;
    uint32_t consumer_id_;
    uint32_t shard_id_;

    ShardContext* shard_;
    PerConsumerCtx* my_ctx_;

    std::atomic<size_t> current_tier_;
    uint64_t tier_start_;

    std::atomic<bool> running_;
    std::thread thread_;

    int pin_core_;
    int force_tier_;

    std::atomic<uint64_t> tier_read_seq_{0};

    std::atomic<uint64_t> error_count_{0};
    std::atomic<uint64_t> lost_count_{0};

    TierManager tier_manager_;

    ConsumerMetrics metrics_;

    FragmentReassembler reassembler_;   // [B-2]
};