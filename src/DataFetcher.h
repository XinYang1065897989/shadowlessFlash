// DataFetcher.h
#pragma once

#include <atomic>
#include <thread>
#include "MultiTierRingBuffer.h"
#include "CorePlanner.h"
#include "PlatformUtil.h"

class NetSender;

// ============================================================
// DataFetcher —— 从 RingBuffer 读取数据并推送给 NetSender
//   单线程，自旋 + yield 模型
// ============================================================
class DataFetcher {
public:
    // [BP-3] 进度改报 ring 水位：不再需要任何 Broker 侧类型
    DataFetcher(MultiTierRingBuffer& ring, NetSender& sender);
    ~DataFetcher();
    void start();
    void stop();
    uint64_t readSeq() const { return read_seq_.load(std::memory_order_relaxed); }

private:
    void run();
    MultiTierRingBuffer& ring_;
    NetSender& sender_;
    std::atomic<uint64_t> read_seq_{0};
    std::atomic<bool> running_{false};
    std::thread thread_;
};