// Publisher.h
#pragma once

#include <atomic>
#include <thread>
#include <cstdint>
#include <memory>
#include <vector>
#include "MsgCodec.h"
#include "CorePlanner.h"
#include "PlatformUtil.h"
#include "Broker.h"
#include "GlobalConfig.h"

// ============================================================
// Publisher —— 生产者客户端，无状态，多实例并发
//   - 每个 Publisher 跑在自己线程里，按速率发布消息
//   - thread_id 仅用于日志/探针
// ============================================================
class Publisher {
public:
    Publisher(Broker& broker, int total_msgs, double rate_per_sec,
              int thread_id = 0);
    ~Publisher();

    void start();
    void stop();

    inline bool isRunning() const {
        return running_.load(std::memory_order_relaxed);
    }

private:
    void run();

    Broker& broker_;
    int total_msgs_;
    double rate_per_sec_;
    int thread_id_;
    std::atomic<bool> running_;
    std::thread thread_;
    // [CODEC] ZSTD_ENABLE=0 时恒为空指针，所有调用点天然跳过
    std::unique_ptr<MsgCodec> codec_;
#if SERIALIZE_ENABLE
    // [SER] TLV 编码输出缓冲，run() 独占一个线程，全程复用
    std::vector<uint8_t> tlv_;
#endif
};