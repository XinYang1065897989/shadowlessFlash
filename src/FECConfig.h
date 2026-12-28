// FECConfig.h
#pragma once

#include <cstdint>
#include <cstddef>
#include "GlobalConfig.h"   // MAX_MSG_SIZE

// ============================================================
// 【顶层】唯一需要改的地方
// ============================================================
#ifndef FEC_PROFILE_ID
  #define FEC_PROFILE_ID 6
#endif

// ============================================================
// 【第 2 层】方案表 (编译期常量，唯一一处数据) 
// ============================================================
struct FECProfileConfig {
    int dataK;
    int redundantM;
    int maxWaitUs;
    int fecTimeoutUs;
    int retryTimeoutUs;
    int retryIntervalUs;
    int deadTimeoutUs;
};

constexpr FECProfileConfig FEC_PROFILES[] = {
    // dataK  rM   maxWait  fecTm   retryTm  retryIv  deadTm
    {  16,   4,      50,    500,    3000,    2000,   10000},   // 1 LOW_LATENCY
    {  32,   8,     100,    800,    4000,    2000,   10000},   // 2 BALANCED
    {  32,  16,    2000,  10000,  500000,   20000, 1000000},   // 3 HIGH_RELIABILITY
    {  64,  32,     200,   2000,    8000,    2000,   15000},   // 4 EXTREME
    {  48,   8,     150,   1200,    4000,    2000,   10000},   // 5 LOW_BANDWIDTH
    // // 旧：
    // {  32,   8,    2000,  10000,  500000,   20000, 1000000},   // 6 LAN_LOW_LATENCY
    // ★ P0-1: fecTimeoutUs 10000 → 100000 (10ms → 100ms)
    //         retryIntervalUs 20000 → 50000 (20ms → 50ms)
    //   单机回环到达延迟 < 100us，100ms 阈值留 3 个数量级余量
    //   生命线：firstSeen → 100ms → RETRY(1) → +50ms → RETRY(2) → +50ms → DEAD
    {  32,   8,    2000, 100000,  500000,   50000, 1000000},   // 6 LAN_LOW_LATENCY
};

constexpr size_t FEC_PROFILE_COUNT =
    sizeof(FEC_PROFILES) / sizeof(FEC_PROFILES[0]);

static_assert(FEC_PROFILE_ID >= 1, "FEC_PROFILE_ID must be >= 1");
static_assert(FEC_PROFILE_ID <= (int)FEC_PROFILE_COUNT,
              "FEC_PROFILE_ID out of range");

constexpr FECProfileConfig FEC_CFG = FEC_PROFILES[FEC_PROFILE_ID - 1];

// ---------- 编译期求最大维度 ----------
constexpr int max_of_dataK(size_t i, int cur) {
    return i >= FEC_PROFILE_COUNT ? cur
         : max_of_dataK(i + 1,
             FEC_PROFILES[i].dataK > cur ? FEC_PROFILES[i].dataK : cur);
}
constexpr int max_of_redundantM(size_t i, int cur) {
    return i >= FEC_PROFILE_COUNT ? cur
         : max_of_redundantM(i + 1,
             FEC_PROFILES[i].redundantM > cur ? FEC_PROFILES[i].redundantM : cur);
}

// ============================================================
// 【第 3 层】FECConfig：所有派生常量，全部 constexpr
// ============================================================
class FECConfig {
public:
    enum FECProfileId : uint8_t {
        PROFILE_LOW_LATENCY      = 1,
        PROFILE_BALANCED         = 2,
        PROFILE_HIGH_RELIABILITY = 3,
        PROFILE_EXTREME          = 4,
        PROFILE_LOW_BANDWIDTH    = 5,
        PROFILE_LAN_LOW_LATENCY  = 6,
    };

    static constexpr FECProfileId currentProfile =
        static_cast<FECProfileId>(FEC_PROFILE_ID);
    static constexpr int profileId = FEC_PROFILE_ID;

    static constexpr const char* profileName =
        (FEC_PROFILE_ID == 1) ? "LOW_LATENCY"      :
        (FEC_PROFILE_ID == 2) ? "BALANCED"         :
        (FEC_PROFILE_ID == 3) ? "HIGH_RELIABILITY" :
        (FEC_PROFILE_ID == 4) ? "EXTREME"          :
        (FEC_PROFILE_ID == 5) ? "LOW_BANDWIDTH"    :
        (FEC_PROFILE_ID == 6) ? "LAN_LOW_LATENCY"  :
                                "UNKNOWN";

    // ---------- 块包数 ----------
    static constexpr int DATA_K      = FEC_CFG.dataK;
    static constexpr int REDUNDANT_M = FEC_CFG.redundantM;
    static constexpr int ACTUAL_N    = DATA_K + REDUNDANT_M;
    static constexpr int BATCH_SIZE  = ACTUAL_N;

    // ============================================================
    // [A-DRAIN-1] 收包批大小 128 → 256 —— [DRAIN-500K] 第一刀
    // 原委：500k 实测 40s 起 rx-udp×8 全部 96-97% (625k 包/s、
    // 78k 包/s/线程 ≈ 12-13µs/包) ，排水饱和 → 内核真丢包
    // ~25 万包/s → 缺口风暴 → 修复带宽盖不住 → pm 积压 21 万块。
    // 原理：批大小翻倍 = recvmmsg 系统调用次数减半 (每线程
    // 610 次/s → 305 次/s) ，syscall 与内核出入栈成本按批摊薄。
    // 预期收益：每线程 CPU 降 15-25% (内核逐包成本是主体，
    // 系统调用只占小头——诚实预估，不是翻倍) 。
    // 边界核对 (全部自动派生，零额外改动) ：
    // - UDPLaneBatch 的 msgs/iovecs/bufs 模板尺寸随本常量
    // - 内存：8 流 × 池 8 × 256 包 × ~272B ≈ 4.5MB (原 2.2MB，噪声级) 
    // - 单管线在途上限 256×池8=2048 包 ≈ 26ms 深度 @78k 包/s，充足
    // - 非阻塞 recvmmsg (MSG_DONTWAIT) ：批是上限不是配额，
    //   低负载时照常小批返回，无副作用
    // - 发送端 sendmmsg 每块 40 包一发，与本常量无关
    // ============================================================
    static constexpr int UDP_RECV_BATCH_SIZE = 256;
    // FECCommon.h，UDPLaneBatch 类前：
    // 两种用法、同一份脚手架：
    //  - 接收端 recvmmsg：prepareIovec() 把 iov 指向本对象的 headers/payloads（一次收一批）
    //  - 发送端 sendmmsg：UDPSwiftTXLane 不调 prepareIovec，手工把 [2i] 指向 getHeader(i)、
    //    [2i+1] 指向 FECBlock 缓冲（零拷贝）——payloads[16KB] 在发送端是闲置的接收端成员
    static_assert(UDP_RECV_BATCH_SIZE >= static_cast<size_t>(ACTUAL_N),
                  "UDPLaneBatch 容量 (UDP_RECV_BATCH_SIZE) 必须 >= ACTUAL_N：发送端整块一次 sendmmsg 会越界");
    // ---------- 数组维度上限 ----------
    static constexpr int MAX_DATA_K      = max_of_dataK(0, 0);
    static constexpr int MAX_REDUNDANT_M = max_of_redundantM(0, 0);

    // ---------- 尺寸 ----------
    static constexpr size_t SYMBOL_SIZE       = MAX_MSG_SIZE;
    static constexpr size_t BLOCK_BUFFER_SIZE = (size_t)ACTUAL_N * SYMBOL_SIZE;

    // ---------- 超时参数 ----------
    static constexpr int K_MIN            = 1;
    static constexpr int MAX_WAIT_US      = FEC_CFG.maxWaitUs;
    static constexpr int FEC_TIMEOUT_US   = FEC_CFG.fecTimeoutUs;
    static constexpr int RETRY_TIMEOUT_US = FEC_CFG.retryTimeoutUs;
    static constexpr int RETRY_INTERVAL_US= FEC_CFG.retryIntervalUs;
    static constexpr int DEAD_TIMEOUT_US  = FEC_CFG.deadTimeoutUs;
    static constexpr int MAX_RETRY_COUNT  = 3;

    // [P1-3] DEAD 块宽限期：DEAD 判定后保留块在 shard.blocks 中的时长。
    //   原委：原 DEAD 块立即 markEmpty + push 空 info + erase，
    //   grace 期内到达的重传无法让数据进入业务层 (P0-C 的救援分支永远走不到) 。
    //   原理：DEAD 块保留 grace 时长，期间：
    //     - injectRetransmittedPacketBatch 的 DEAD 分支能查到块，
    //       写入 ring 并更新 receivedMask (P0-C 逻辑，已修 receivedDataCount 递增) 
    //     - 如果 receivedMask 补齐 → 转 COMPLETE → 正常提交
    //     - grace 期结束仍未补齐 → markEmpty + push 空 info + erase
    //   取值：500ms (FEC 生命线上限 250ms 的 2 倍) 。
    //   自平衡：committer 已推进过此块 (maxSeq < next_expected_seq_) 时
    //   立即 finalize，不会积累多个宽限期块。
    static constexpr int DEAD_GRACE_US = 500 * 1000;

    // // ---------- WAL 保留窗口 ----------
    // // ★ P1-2: WAL 保留窗口落进 FECConfig，与 FEC 生命线强耦合
    // //
    // // 取值推导 (按 profile 6 LAN_LOW_LATENCY) ：
    // //   接收端从块首次观测到 DEAD 的总时长上界：
    // //     FEC_TIMEOUT_US (100ms)
    // //   + RETRY_INTERVAL_US × MAX_RETRY_COUNT (50ms × 3)
    // //   + RETRY_TIMEOUT_US (500ms)
    // //   + committer 探测间隔 GAP_RETRY_INTERVAL_US (200ms)
    // //   + 网络 RTT / 调度抖动余量 (~500ms)
    // //   ≈ 1.8s
    // //
    // //   2x 余量 → 3.6s 消息量
    // //
    // // 在 1M msg/s 场景下：3.6s × 1M ≈ 3.6M 条
    // //   取整 2M 条 (2s 消息量) 
    // //
    // // 注意：
    // //   - 这是"消息数"，不是"时间"。消息速率变化时要重新评估。
    // //   - 当前假定 1M msg/s 稳态。
    // //   - WAL 实际占用 = WAL_RETAIN_MSGS × RECORD_SIZE (272B)
    // //                   = 2M × 272B ≈ 544MB
    // //     配合 WAL segment_size = 64MB，需要约 9 段循环使用。
    // ---------- WAL 保留窗口 ----------
    // [修改点1] 取值与推导对齐 (原注释推导 2M、实际值 20M，相差 10 倍) 。
    // 推导 (profile 6) ：块生命线上界 ≈ 100ms + 3×50ms + 500ms + 200ms
    //   + 抖动余量 ~500ms ≈ 1.8s；保留取 8s ≈ 4.4 倍余量
    //    (原推导 2 倍偏紧，重传排队会吃掉余量) 。
    //   8s × 1M msg/s = 8M 条 ≈ 2.1GB ≈ 33 个 64MB 段。
    // 注意：消息数口径，速率变化时按 walRetainSeconds() 校验等效秒数。
    static constexpr uint64_t WAL_RETAIN_MSGS = 8000000;

    // [修改点2] 等效保留秒数，供启动期校验
    static constexpr double walRetainSeconds(double peak_rate) {
        return peak_rate > 0 ? (double)WAL_RETAIN_MSGS / peak_rate : 0.0;
    }

    // ---------- 协议版本 ----------
    // [B-1] v3：包头换版。整体平移 1，保持"版本 = 2 + profile"，
    //   旧端 (v2 = 1 + profile) 收到新包一定在 version 校验处被拒。
    static constexpr uint8_t PROTOCOL_VERSION =
        static_cast<uint8_t>(2 + FEC_PROFILE_ID);
};

// ============================================================
// 【第 4 层】编译期校验
// ============================================================
static_assert(FECConfig::DATA_K >= 1, "DATA_K must be >= 1");
static_assert(FECConfig::DATA_K <= FECConfig::MAX_DATA_K,
              "DATA_K exceeds MAX_DATA_K");
static_assert(FECConfig::REDUNDANT_M <= FECConfig::MAX_REDUNDANT_M,
              "REDUNDANT_M exceeds MAX_REDUNDANT_M");
static_assert(FECConfig::DATA_K + FECConfig::REDUNDANT_M <= 256,
              "ShortRS: K + M must be <= 256");
static_assert(FECConfig::ACTUAL_N >= 1 && FECConfig::ACTUAL_N <= 255,
              "ACTUAL_N must be in [1, 255]");
static_assert(FECConfig::BATCH_SIZE == FECConfig::ACTUAL_N,
              "BATCH_SIZE must equal ACTUAL_N");
// [PARAM] 符号大小的下界/对齐守卫；MTU 上界放在 FECCommon.h (那里能看到 PacketHeader) 
static_assert(FECConfig::SYMBOL_SIZE >= 16,    "[PARAM] SYMBOL_SIZE 过小，FEC 收益趋零");
static_assert(FECConfig::SYMBOL_SIZE % 4 == 0, "[PARAM] SYMBOL_SIZE 建议 4 字节对齐");
static_assert(FECConfig::DATA_K <= 32,         "[PARAM] DATA_K > 32：块级 end_mask 只有 4 字节(32 位)");
static_assert(FECConfig::PROTOCOL_VERSION >= 3,
              "PROTOCOL_VERSION must be >= 3");

// ============================================================
// C++11: static constexpr 成员的类外定义 (ODR-use 需要) 
// 放在头文件末尾，避免链接错误；多个 TU 编译时会合并
// ============================================================
// 注：以下定义在多个 TU 中重复，C++11 允许 (inline 语义) 
//     如果编译器报重复定义，改成只在一个 .cxx 里定义
// 由于 C++11 不允许多次定义，这里不再逐一定义；
// 所有调用点都是值语境 (数组维度、printf、算术) ，不会 ODR-use