// probe.h
// 探针框架：无锁环形事件缓冲区 + 日志导出
// 版本: 2.0 (X-MACRO 自动注册)
#pragma once

#include <atomic>
#include <cstdint>
#include <chrono>
#include <cstring>
#include <thread>
#include <string>
#include <cstdio>    // snprintf
#include "Logger.h"
#include "PlatformUtil.h"

// ============================================================
// ★ 探针事件列表 (只需在此维护) 
// ============================================================
// probe.h
#define PROBE_EVENT_LIST \
    X(NET_RECV) \
    X(FEC_GROUP) \
    X(DECODE_START) \
    X(DECODE_DONE) \
    X(COMMIT_FLUSH) \
    X(PHYSICAL_DONE) \
    X(NOTIFY) \
    X(CONSUME) \
    X(COMMIT_SKIP) \
    X(RETRANSMIT_REQ) \
    X(RETRANSMIT_RECV) \
    X(WRITE_AT) \
    X(PLACE_BATCH) \
    X(WATERMARK_ROLLBACK) \
    X(SEND_RAW) \
    X(FEC_ENCODE) \
    X(FEC_ENCODE_DONE) \
    X(SEND_ENCODE) \
    X(SENDMMSG) \
    X(RETRANSMIT_CONNECT) \
    X(RETRANSMIT_MSG) \
    /* ★ 新增发送端验证探针 */ \
    X(PUBLISH_START) \
    X(BROKER_RESERVE_SEQ) \
    X(BROKER_WRITE_AT_SAFE) \
    X(BROKER_ENQUEUE) \
    X(WRITER_POP) \
    X(WRITER_BATCH) \
    X(WRITER_COMMIT) \
    X(WRITER_PENDING) \
    X(WAL_POP) \
    X(WAL_BATCH) \
    X(WAL_TIMEOUT) \
    X(WAL_APPEND) \
    X(DATAFETCHER_READ) \
    X(DATAFETCHER_PUSH)

// 自动生成枚举
enum ProbeType : uint32_t {
    #define X(name) PROBE_##name,
    PROBE_EVENT_LIST
    #undef X
    PROBE_COUNT
};

// ============================================================
// 探针事件结构 (32 字节，对齐 cache line) 
// ============================================================
struct ProbeEvent {
    uint64_t seq;           // 关联序号或 watermark -> 8 字节
    uint64_t timestamp_us;  // 微秒时间戳 (单调时钟) -> 8 字节
    uint32_t type;          // ProbeType           -> 4 字节
    uint32_t extra;         // 块ID、包数、count 等 -> 4 字节
    uint32_t cpu_id;        // CPU 核心号           -> 4 字节
    uint32_t padding;       // 对齐保留             -> 4 字节
};
// 总大小：8+8+4+4+4+4 = 32 字节。
static_assert(sizeof(ProbeEvent) == 32, "ProbeEvent must be 32 bytes");
// ↑ 32 字节对齐 cache line 的一半，两条事件一个 cache line。

// ============================================================
// 探针主类 (单例) 
// ============================================================
class Probe {
public:
    // 环形缓冲区大小：1,048,576 事件 (约 32MB) 
    static constexpr size_t RING_SIZE = 1 << 20;

    // 获取全局单例
    static Probe& instance() {
        static Probe inst;
        return inst;
    }

    // ---- 核心记录接口 (内联，零开销)  ----
    inline void record(uint32_t type, uint64_t seq, uint32_t extra = 0) {
        // ↑ inline：头文件内联，零开销。
        uint64_t idx = head_.fetch_add(1, std::memory_order_relaxed) & (RING_SIZE - 1);
        // ↑ head_ 是 std::atomic<uint64_t>，环形缓冲区写指针。
        // ↑ fetch_add(1)：原子递增，返回旧值。
        // ↑ & (RING_SIZE - 1)：取模，RING_SIZE = 1<<20，2 的幂。
        // ↑ relaxed：探针是尽力而为，不需要严格同步。
        auto& ev = ring_[idx];
        // ↑ 获取槽位。
        ev.seq = seq;
        // ↑ 写 seq。
        ev.timestamp_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
        // ↑ 写时间戳 (微秒) 。
        // ↑ steady_clock 单调。
        ev.type = type;
        // ↑ 写事件类型。
        ev.extra = extra;
        // ↑ 写附加信息。
        // [P0-6] thread_local 缓存：本系统所有线程经 CorePlanner 绑核，
        // 运行期 cpu 不变；每条事件调一次 vDSO (~20ns) 纯属浪费，
        // 1M msg/s 下约省 20ms/s 的纯开销。缓存于线程首次打点时求值一次。
        // 边界：未绑核且被迁移的线程，cpu_id 停留在首打点值——探针的
        // cpu_id 用于粗粒度"哪个核在打点"观测，此误差可接受；精确需求
        // 以 CorePlanner 分配记录为准。
#if defined(__linux__)
        static thread_local uint32_t tls_cpu = static_cast<uint32_t>(sched_getcpu());
#else
        static thread_local uint32_t tls_cpu = 0;
#endif
        ev.cpu_id = tls_cpu;
        // ↑ 写 CPU 核心号。
        // ↑ sched_getcpu() 是 Linux 系统调用，返回当前 CPU。
        // ↑ 非 Linux 平台可能需要替换。
        ev.padding = 0;
        // ↑ 对齐填充，清零。
    }

    // ---- 导出最近 N 条事件到日志 ----
    void dump_to_log(size_t count = 200, LogLevel lvl = LogLevel::DEBUG) {
        uint64_t head = head_.load(std::memory_order_acquire);
        uint64_t start = (head > count) ? (head - count) : 0;
        size_t dumped = 0;

        LOG_INTERNAL(lvl, "========== 探针事件导出 (最近 %zu 条) ==========", count);
        for (uint64_t i = start; i < head && dumped < count; ++i) {
            const auto& ev = ring_[i & (RING_SIZE - 1)];
            if (ev.timestamp_us == 0) continue; // 未初始化
            LOG_INTERNAL(lvl, "[PROBE] %s | seq=%llu extra=%u cpu=%u ts=%llu",
                         type_to_string(ev.type),
                         (unsigned long long)ev.seq,
                         ev.extra,
                         ev.cpu_id,
                         (unsigned long long)ev.timestamp_us);
            ++dumped;
        }
        LOG_INTERNAL(lvl, "========== 探针事件导出结束 (共 %zu 条) ==========", dumped);
    }
    // ---- 聚合出口：每 interval_ms 输出一行 [PROBE-AGG] 按类型计数 ----
    void start_aggregator(uint32_t interval_ms = 1000) {
        if (agg_running_.exchange(true, std::memory_order_acq_rel)) return;
        agg_last_head_.store(head_.load(std::memory_order_acquire),
                             std::memory_order_relaxed);
        agg_thread_ = std::thread([this, interval_ms] { agg_loop(interval_ms); });

        set_thread_name(agg_thread_.native_handle(), "probe-agg");   // ← 新增
    }

    void stop_aggregator() {
        if (!agg_running_.exchange(false, std::memory_order_acq_rel)) return;
        if (agg_thread_.joinable()) agg_thread_.join();
    }

    // ---- 获取当前写入位置 ----
    uint64_t head() const { return head_.load(std::memory_order_acquire); }

    // ---- 重置 (用于测试)  ----
    void reset() {
        head_.store(0, std::memory_order_relaxed);
        std::memset(ring_, 0, sizeof(ring_));
    }

    // ---- 禁止拷贝 ----
    Probe(const Probe&) = delete;
    Probe& operator=(const Probe&) = delete;

    ~Probe() { stop_aggregator(); }   // 幂等，重复调用无害

private:
    void agg_loop(uint32_t interval_ms) {
        uint64_t counts[PROBE_COUNT];
        while (agg_running_.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(interval_ms));
            const uint64_t h = head_.load(std::memory_order_acquire);
            const uint64_t last = agg_last_head_.load(std::memory_order_relaxed);
            const uint64_t produced = h - last;
            agg_last_head_.store(h, std::memory_order_relaxed);
            if (produced == 0) continue;
            const uint64_t lost = (produced > RING_SIZE) ? (produced - RING_SIZE) : 0;
            const uint64_t readable = (produced > RING_SIZE) ? RING_SIZE : produced;
            std::memset(counts, 0, sizeof(counts));
            for (uint64_t i = h - readable; i < h; ++i) {
                const ProbeEvent& ev = ring_[i & (RING_SIZE - 1)];
                if (ev.type >= PROBE_COUNT) continue;
                counts[ev.type]++;
            }
            std::string line = "[PROBE-AGG] ";
            char buf[64];
            snprintf(buf, sizeof(buf), "%ums:", (unsigned)interval_ms);
            line += buf;
            bool any = false;
            for (uint32_t t = 0; t < PROBE_COUNT; ++t) {
                if (counts[t] == 0) continue;
                snprintf(buf, sizeof(buf), " %s=%llu", type_to_string(t),
                         (unsigned long long)counts[t]);
                line += buf; any = true;
            }
            if (lost > 0) {
                snprintf(buf, sizeof(buf), " OVERWRITTEN=%llu",
                         (unsigned long long)lost);
                line += buf;
            }
            if (!any && lost == 0) continue;
            LOG_INFO("%s", line.c_str());
        }
    }
    std::atomic<bool> agg_running_{false};
    std::atomic<uint64_t> agg_last_head_{0};
    std::thread agg_thread_;

    Probe() {
        std::memset(ring_, 0, sizeof(ring_));
    }

    // ★ 自动生成名称映射 (X-MACRO) 
    static const char* type_to_string(uint32_t type) {
        static const char* names[] = {
            #define X(name) #name,
            PROBE_EVENT_LIST
            #undef X
        };
        if (type < PROBE_COUNT) return names[type];
        return "UNKNOWN";
    }

    std::atomic<uint64_t> head_{0};
    ProbeEvent ring_[RING_SIZE];
};

// 便捷宏 (用于快速记录) 
#define PROBE_RECORD(type, seq, extra) Probe::instance().record(type, seq, extra)
// ↑ 宏：调用 Probe 单例的 record 方法。
// ↑ type：ProbeType 枚举，如 PROBE_BROKER_RESERVE_SEQ。
// ↑ seq：关联序号或 watermark。
// ↑ extra：附加信息，如 len、队列大小、thread_id。

// ============================================================
// 探针采样控制 (用于高频场景，如 PROBE_CONSUME) 
// ============================================================
class ProbeSampler {
public:
    explicit ProbeSampler(uint32_t sample_rate = 1000) 
        : sample_rate_(sample_rate), counter_(0) {}

    inline bool should_record() {
        if (sample_rate_ == 0) return false;
        if (sample_rate_ == 1) return true;
        uint32_t c = counter_.fetch_add(1, std::memory_order_relaxed);
        return (c % sample_rate_) == 0;
    }

    void set_rate(uint32_t rate) { sample_rate_ = rate; }

private:
    uint32_t sample_rate_;
    std::atomic<uint32_t> counter_{0};
};

// ============================================================
// [RX-PERF ①] ThreadCounters —— 高频计数器 thread_local 聚合
//   原委：pkt_total_/pkt_accepted_/write_count_ 被多个热路径线程
//   逐包 fetch_add，同一 cacheline 在 N 核间乒乓 (1M pps 下 ~1 核) 。
//   原理：每线程绑一个槽位做本地累加 (uncontended RMW ~15 cycles) ，
//   1Hz 快照时求和。超 64 线程共享末槽 (仅退化为竞争，不出错) 。
// ============================================================
class ThreadCounters {
public:
    static constexpr int MAX_THREADS = 64;
    enum Id : int {
        TC_FEC_PKT_TOTAL = 0,   // onBatchReceived 进入闸口的包数
        TC_FEC_PKT_ACCEPTED,    // 通过全部校验入组的包数
        TC_RING_WRITE,          // writeAt 落 ring 次数 (含重传/恢复) 
        TC_ID_COUNT
    };
    static ThreadCounters& instance() {
        static ThreadCounters c;
        return c;
    }
    // 热路径
    void add(int id, uint64_t n) {
        slots_[my_slot()].v[id].fetch_add(n, std::memory_order_relaxed);
    }
    // 1Hz 快照
    uint64_t sum(int id) const {
        uint64_t s = 0;
        int n = next_.load(std::memory_order_acquire);
        if (n > MAX_THREADS) n = MAX_THREADS;
        for (int i = 0; i < n; ++i)
            s += slots_[i].v[id].load(std::memory_order_relaxed);
        return s;
    }
private:
    ThreadCounters() {
        for (int i = 0; i < MAX_THREADS; ++i)
            for (int j = 0; j < TC_ID_COUNT; ++j)
                slots_[i].v[j].store(0, std::memory_order_relaxed);
    }
    ThreadCounters(const ThreadCounters&) = delete;
    ThreadCounters& operator=(const ThreadCounters&) = delete;
    int my_slot() {
        // C++11 magic static：每线程恰好绑定一次
        static thread_local int slot = [this] {
            const int i = next_.fetch_add(1, std::memory_order_relaxed);
            return (i < MAX_THREADS) ? i : (MAX_THREADS - 1);
        }();
        return slot;
    }
    std::atomic<int> next_{0};
    struct Slot {
        alignas(64) std::atomic<uint64_t> v[TC_ID_COUNT];   // 每线程独占一条 cache line
    };
    Slot slots_[MAX_THREADS];
};

// ============================================================
// [RX-LAT] LatHist —— log2 分桶直方图 (1Hz 差分输出 p50/p90/p99/max) 
//   add(): 一次 relaxed RMW + 一次 CAS 取 max (低频采样用) 。
//   桶代表值 = 桶下界 (2^b) ，粒度 ±2x，够定位毛刺用。
//   max_ 用 exchange(0) 取窗口最大值：并发下极小概率丢一个样本，可接受。
// ============================================================
class LatHist {
public:
    static constexpr int BUCKETS = 40;
    LatHist() {
        for (int i = 0; i < BUCKETS; ++i) buckets_[i].store(0, std::memory_order_relaxed);
        max_.store(0, std::memory_order_relaxed);
        for (int i = 0; i < BUCKETS; ++i) prev_[i] = 0;
    }
    void add(uint64_t v) {
        int b = log2_floor(v ? v : 1);
        if (b >= BUCKETS) b = BUCKETS - 1;
        buckets_[b].fetch_add(1, std::memory_order_relaxed);
        uint64_t m = max_.load(std::memory_order_relaxed);
        while (v > m &&
               !max_.compare_exchange_weak(m, v, std::memory_order_relaxed)) {}
    }
    struct Snap { uint64_t p50, p90, p99, max, count; };
    Snap delta() {
        uint64_t d[BUCKETS], tot = 0;
        for (int i = 0; i < BUCKETS; ++i) {
            const uint64_t c = buckets_[i].load(std::memory_order_relaxed);
            d[i] = (c >= prev_[i]) ? (c - prev_[i]) : c;
            prev_[i] = c;
            tot += d[i];
        }
        Snap s;
        s.count = tot; s.max = max_.exchange(0, std::memory_order_relaxed);
        if (tot == 0) { s.p50 = s.p90 = s.p99 = 0; return s; }
        auto pick = [&](double p) {
            uint64_t target = static_cast<uint64_t>(tot * p);
            if (target < 1) target = 1;
            uint64_t acc = 0;
            for (int i = 0; i < BUCKETS; ++i) {
                acc += d[i];
                if (acc >= target) return (static_cast<uint64_t>(1) << i);
            }
            return (static_cast<uint64_t>(1) << (BUCKETS - 1));
        };
        s.p50 = pick(0.50); s.p90 = pick(0.90); s.p99 = pick(0.99);
        return s;
    }
private:
    static int log2_floor(uint64_t v) {
#if defined(__GNUC__) || defined(__clang__)
        return 63 - __builtin_clzll(v);
#else
        int b = 0;
        while ((v >>= 1)) ++b;
        return b;
#endif
    }
    std::atomic<uint64_t> buckets_[BUCKETS];
    std::atomic<uint64_t> max_;
    uint64_t prev_[BUCKETS];
};

enum LatHistId {
    LAT_CONS_BACKLOG = 0,   // 消费者唤醒时的积压深度 (条) 
    LAT_COMMIT_BATCH_US,    // committer 攒批到 flush 的时长 (µs) 
    LAT_E2E_MS,             // Publisher.ts_ms → 业务回调 (ms) 
    LAT_WRITER_COMMIT_US,   // 发送端 publishChain 提交批
    LAT_ID_COUNT
};

inline LatHist& probe_lat(int id) {
    static LatHist h[LAT_ID_COUNT];
    return h[id];
}