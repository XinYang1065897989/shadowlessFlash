// MainSender.cxx
#include <cstdio>
#include <cstring>
#include <thread>
#include <chrono>
#include <atomic>
#include <vector>
#include <memory>
#include <csignal>
#include <iostream>   // std::cerr（CorePlanner dump）
#include "Broker.h"
#include "NetSender.h"
#include "MultiTierRingBuffer.h"
#include "NetMessage.h"
#include "DataFetcher.h"
#include "Publisher.h"
#include "Statistics.h"
#include "Logger.h"
#include "GlobalConfig.h"
#include "CorePlanner.h"

static std::atomic<bool> g_shutdown_requested{false};
inline void signalHandler(int) { g_shutdown_requested.store(true, std::memory_order_relaxed); }

// ============ 配置区 ============
#define USE_UNICAST 0

static const char* MCAST_GROUP   = "239.1.1.1";
// static const char* UNICAST_TARGET = "127.0.0.1";
static const uint16_t MCAST_PORT = 5000;
static const uint16_t TCP_PORT   = 6000;
static const int SEND_COUNT      = 30000000;
static const double TARGET_RATE  = 500000.0;
static const int PUBLISHER_THREADS = 4;
// ================================

int main() {
    struct sigaction sa{}; 
    sa.sa_handler = signalHandler;
    sigemptyset(&sa.sa_mask); sigaction(SIGINT, &sa, nullptr); sigaction(SIGTERM, &sa, nullptr);
    // ---------- CorePlanner 初始化 ----------
    {
        CorePlanner::Config cfg;
        cfg.reserved_cores       = {0};
        // ★ P1-1: 核心隔离。发送端只用 1..15（8 个物理核的第一超线程）。
        //   接收端用 16..31（8 个物理核的第二超线程）。
        //   假设 SMT 拓扑：物理核 N 的逻辑核是 {N, N+16}（x86 常见）。
        //   如果实际拓扑不同，需按 /sys/devices/system/cpu/cpuN/topology/
        //   thread_siblings_list 调整。
        cfg.domain_cores         = {1,2,3,4,5,6,7,8,9,10,11,12,13,14,15};  // 15 核
        cfg.encoder_pool_size    = 2;
        cfg.decode_pool_size     = 0;
        cfg.background_pool_size = 1;
        cfg.exclusive_reserve    = 4;
        cfg.smt_aware            = false;   // WSL2 vCPU 同质，SMT 感知无意义
        CorePlanner::instance().init(cfg);
    }

    // ---------- 日志初始化 ----------
    log_init(true, "logs/sender.log", 5 * 1024 * 1024, 3, true);
    configure_logging();
    Probe::instance().start_aggregator(1000);

    static ThreadCpuMonitor g_mon; 
    g_mon.start(1000, -1, -1);

    // [修改点3] 等效秒数低于生命线上界 2 倍（3.6s）即告警
    {
        double retain_s = FECConfig::walRetainSeconds(TARGET_RATE);
        if (retain_s < 3.6) {
            LOG_WARN("[WAL] 保留窗口等效 %.2fs，低于 FEC 生命线 2 倍余量(3.6s)，"
                    "重传可能越界触发 SKIP-WAL", retain_s);
        } else {
            LOG_INFO("[WAL] 保留窗口 %llu 条 ≈ %.2fs @ %.0f msg/s",
                    (unsigned long long)FECConfig::WAL_RETAIN_MSGS, retain_s, TARGET_RATE);
        }
    }

    // ---------- 预分配关键角色的核 ----------
    {
        for (int i = 0; i < PUBLISHER_THREADS; ++i) {
            CorePlanner::instance().acquireExclusive(
                CoreRole::PUBLISHER, "publisher-" + std::to_string(i));
        }
        CorePlanner::instance().acquirePool(
            CoreRole::ENCODER_POOL, "net-sender-encoder");
        CorePlanner::instance().acquireExclusive(
            CoreRole::DATAFETCHER, "datafetcher");
        CorePlanner::instance().acquireExclusive(
            CoreRole::PROCESSOR, "net-sender-processor");
        for (int i = 0; i < 4; ++i) {
            CorePlanner::instance().acquireExclusive(
                CoreRole::SENDER, "net-sender-sender-" + std::to_string(i));
        }
        CorePlanner::instance().acquireExclusive(
            CoreRole::WRITER, "broker-writer");
        CorePlanner::instance().acquireExclusive(
            CoreRole::WAL, "broker-wal");
        CorePlanner::instance().acquirePool(
            CoreRole::BACKGROUND_POOL, "wal-background");
    }

#if USE_UNICAST
    const char* target_ip = UNICAST_TARGET;
    LOG_INFO("=== 发送端启动（单播模式，目标 %s:%u） ===", target_ip, MCAST_PORT);
#else
    const char* target_ip = MCAST_GROUP;
    LOG_INFO("=== 发送端启动（组播模式，组播 %s:%u） ===", target_ip, MCAST_PORT);
#endif
    LOG_INFO("消息数: %d", SEND_COUNT);
    LOG_INFO("目标速率: %.0f msg/s", TARGET_RATE);
    LOG_INFO("发布线程数: %d", PUBLISHER_THREADS);

    // ---------- 创建核心组件 ----------
    MultiTierRingBuffer ring;
    Broker broker("sender_wal.bin", ring);
    if (!broker.getWAL().healthy()) {
        LOG_ERROR("[WAL] 初始化失败（磁盘不可写/路径无效），退出");
        log_flush();
        return 1;
    }

    NetSender net_sender(target_ip, MCAST_PORT, TCP_PORT, broker.getWAL());
    net_sender.start();

    DataFetcher fetcher(ring, net_sender, &broker.downstreamSeq());
    fetcher.start();
    // broker.setDataFetcher(&fetcher);
    broker.enableDownstreamBackpressure();

    broker.startAll();

    // ---------- 启动 Publisher ----------
    int per_thread_msgs = SEND_COUNT / PUBLISHER_THREADS;
    std::vector<std::unique_ptr<Publisher>> publishers;
    for (int i = 0; i < PUBLISHER_THREADS; ++i) {
        int count = (i == PUBLISHER_THREADS - 1)
                    ? (SEND_COUNT - i * per_thread_msgs)
                    : per_thread_msgs;
        double rate = TARGET_RATE / PUBLISHER_THREADS;
        auto pub = new Publisher(broker, count, rate, i);
        pub->start();
        publishers.emplace_back(pub);
    }

    // ---------- 等待 Publisher 完成 ----------
    auto start_time = std::chrono::steady_clock::now();
    while (true) {
        std::this_thread::sleep_for(std::chrono::seconds(2));

        auto now = std::chrono::steady_clock::now();
        double elapsed = std::chrono::duration<double>(now - start_time).count();

        LOG_INFO("\n[%6.1fs] 发送端状态:\n"
                 "  Broker 发布计数: %llu\n"
                 "  RingBuffer write_seq: %llu\n"
                 "  DataFetcher read_seq: %llu\n"
                 "  NetSender UDP 发送: %llu\n"
                 "  FEC 块数: %llu\n"
                 "  FEC 总包数: %llu\n"
                 "  input_queue:  %llu\n"
                 "  encode_queue: %llu\n"
                 "  send_queue:   %llu\n"
                 "  接收端上报跳过: %llu msgs, last=[%llu, %llu]",
                 elapsed,
                 (unsigned long long)broker.publishCount(),
                 (unsigned long long)ring.writeSeq(),
                 (unsigned long long)fetcher.readSeq(),
                 (unsigned long long)net_sender.udpSentCount(),
                 (unsigned long long)net_sender.fecStats().blocksEncoded.load(),
                 (unsigned long long)net_sender.fecStats().packetsSent.load(),
                 (unsigned long long)net_sender.inputQueueSize(),
                 (unsigned long long)net_sender.encodeQueueSize(),
                 (unsigned long long)net_sender.sendQueueSize(),
                 (unsigned long long)net_sender.receiverSkippedMsgs(),
                 (unsigned long long)net_sender.receiverSkippedLastMin(),
                 (unsigned long long)net_sender.receiverSkippedLastMax());

        {
            const auto w = probe_lat(LAT_WRITER_COMMIT_US).delta();
            if (w.count > 0)
                LOG_INFO("[SX-LAT] writer-commit p50=%llu p99=%llu max=%llu us (n=%llu)",
                        (unsigned long long)w.p50, (unsigned long long)w.p99,
                        (unsigned long long)w.max, (unsigned long long)w.count);
        }

        bool all_done = true;
        for (auto& pub : publishers) {
            if (pub->isRunning()) { all_done = false; break; }
        }
        if (all_done) {
            LOG_INFO("所有 Publisher 已完成，等待发送队列清空...");
            break;
        }
        
        // [FIX] 响应 Ctrl+C：停掉生产者后走同一套 drain 路径
        if (g_shutdown_requested.load(std::memory_order_relaxed)) {
            LOG_WARN("收到退出信号，停止所有 Publisher...");
            for (auto& pub : publishers) pub->stop();
            LOG_INFO("所有 Publisher 已停止，等待发送队列清空...");
            break;
        }
    }
    auto pub_done_time = std::chrono::steady_clock::now();
    double pub_elapsed = std::chrono::duration<double>(
        pub_done_time - start_time).count();
    LOG_INFO("Publisher 完成，耗时 %.2f s，平均速率 %.2f msg/s",
             pub_elapsed, SEND_COUNT / pub_elapsed);

    // ---------- 分段测量 drain ----------
    auto drain_start = std::chrono::steady_clock::now();

    LOG_INFO("[Sender] 停止 DataFetcher...");
    fetcher.stop();
    auto t_fetcher = std::chrono::steady_clock::now();

    LOG_INFO("[Sender] 停止 NetSender（内部会 drain 剩余块）...");
    net_sender.stop();
    auto t_netsender = std::chrono::steady_clock::now();

    double fetcher_time =
        std::chrono::duration<double>(t_fetcher - drain_start).count();
    double netsender_time =
        std::chrono::duration<double>(t_netsender - t_fetcher).count();
    LOG_INFO("\n========== Drain 总耗时 ==========\n"
             "  DataFetcher.stop(): %.2f s\n"
             "  NetSender.stop():   %.2f s\n"
             "  total:              %.2f s\n"
             "==================================",
             fetcher_time, netsender_time, fetcher_time + netsender_time);

    // ---------- 最终 FEC 统计 ----------
    LOG_INFO("\n========== FEC 统计 ==========\n"
             "  FEC 块发送: %llu\n"
             "  FEC 总包数: %llu\n"
             "  数据包: %llu\n"
             "  冗余包: %llu\n"
             "===============================",
             (unsigned long long)net_sender.fecStats().blocksEncoded.load(),
             (unsigned long long)net_sender.fecStats().packetsSent.load(),
             (unsigned long long)net_sender.fecStats().dataPacketsSent.load(),
             (unsigned long long)net_sender.fecStats().redundantPacketsSent.load());

    broker.shutdown();

    LOG_INFO("=== 发送端退出 ===");

    CorePlanner::instance().dump(std::cerr);

    Probe::instance().stop_aggregator();

    log_flush();

    return 0;
}