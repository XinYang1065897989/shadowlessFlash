// DataFetcher.h
#pragma once

#include <atomic>
#include <thread>
#include <mutex>
#include <condition_variable>
#include "MultiTierRingBuffer.h"
#include "NetSender.h"
#include "CorePlanner.h"
#include "PlatformUtil.h"

// ============================================================
// DataFetcher —— 从 RingBuffer 读取数据并推送给 NetSender
//   单线程，自旋 + yield 模型
// ============================================================
class DataFetcher {
public:
    DataFetcher(MultiTierRingBuffer& ring, 
                NetSender& sender,
                std::atomic<uint64_t>* progress_out = nullptr);  // [修改点4]

    ~DataFetcher();

    void start();
    void stop();
    void notifyNewData();   // 由 Broker 调用（当前实现为空操作）

    uint64_t readSeq() const {
        return read_seq_.load(std::memory_order_relaxed);
    }

private:
    void run();

    MultiTierRingBuffer& ring_;
    NetSender& sender_;
    std::atomic<uint64_t> read_seq_{0};
    std::atomic<bool> running_{false};
    std::thread thread_;
    std::mutex mu_;
    std::condition_variable cv_;
    std::atomic<uint64_t>* progress_out_;  // [修改点5]
};