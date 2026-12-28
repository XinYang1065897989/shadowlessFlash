// MainSender.cxx
#include <cstdio>
#include <cstring>
#include <thread>
#include <chrono>
#include <atomic>
#include <vector>
#include <memory>
#include <csignal>
#include <iostream>   // std::cerr (CorePlanner dump) 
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
static const uint16_t MCAST_PORT = 5000;
static const uint16_t TCP_PORT   = 6000;
static const int SEND_COUNT      = 60000000;
static const double TARGET_RATE  = 1000000.0;
static const int PUBLISHER_THREADS = 2;   // [D3-提前] 4→2
// ============================================================
// [D1-5] 发送端物理核域 (编译期常量，取代环境变量方案) 
// 原委：用户决策不用环境变量。域跟二进制走有三个好处——
// ① 部署不可变：不存在 shell 漏设/错设的可能 (上一版 TX/RX
//    一字母之差就让 D1 全盘失效，这类错误在编译期常量下
//    于 code review 显形，而不是埋在运行环境里) ；
// ② 两侧常量各自命名 TX_/RX_，名字即身份，不可能互换；
// ③ 换机器时改此行重编，与 MCAST_GROUP/SEND_COUNT 同区可见。
// 划法 (16 物理核 / 32 逻辑核，i 与 i+16 为 SMT 兄弟，core 0 留白) ：
// [A1-修] 4→8 流重划 (审核修正版) ：发送域 "1-7,16-23" = 15 逻辑槽，
// 物理核 1-7 整核归属 (SMT 兄弟同域，与接收域零共享物理核) ：
//   tcp1 + encoder池2 + fetcher1 + processor1 + UDPSwiftTXLane×8
//   + writer1 + wal1 = 15 恰好装满
//   pub×2 与 background 池浮动 (pub 150k msg/s/线程才 ~15% 负载；
//   pub 预留循环已移至 NetSender 构造之后——顺序即优先级) 。
// 接收域 "8-15,24-31" = 16 逻辑槽 (定义在 MainReceiver.cxx) ，
// 物理核 8-15 整核归属；两域合计 31 槽，core 0 留白。
// 审核原委：上一版 "1-7,16-22"(14 槽) 预算算错——tcp+pub×2+enc×2
// +fetch+proc+sender×8+writer+wal 需 17 槽，队尾的 writer/wal 会
// 静默浮动；且 7∈TX、23∈RX 把物理核 7 的 SMT 对拆到两域。
// ============================================================
static const char* TX_CORE_DOMAIN = "1-7,16-23";
// 原委（[A1-修] 后）：域 15 槽 = tcp1 + encoder池2 + fetcher1 + processor1 + UDPSwiftTXLane×8 + writer1 + wal1，恰好装满；
// pub×2 与 background 池浮动（pub 申请在 NetSender::start() 之后——顺序即优先级）
// 150k msg/s/线程的 publishChain 才 ~15% 负载，余量巨大
// (Phase 3 本来就要修，这里被域预算提前拉动) 。
int main() {
    struct sigaction sa{}; 
    sa.sa_handler = signalHandler;
    sigemptyset(&sa.sa_mask); sigaction(SIGINT, &sa, nullptr); sigaction(SIGTERM, &sa, nullptr);
    // ---------- CorePlanner 初始化 ----------
    {
        CorePlanner::Config cfg;

        // [BUGFIX-6] smt_aware 显式关闭，与注释声明对齐。
        // 原委：Config 默认 smt_aware=true，之前两个 main 从未显式设置，
        // 注释说"保持 false"而代码走 true——WSL2 的 sysfs 拓扑检测不可信
        //  (日志曾现 physical=16/logical=16 自相矛盾) ，
        // 手动域 (domain_cores) 是确定性方案，拓扑分组只在域内排序生效。
        cfg.smt_aware = false;
        // [BUGFIX-5] 池尺寸回归修复：恢复 300k 日志实值。
        // 原委：本段重写时丢了旧值、落到 Config 默认 (encoder 8) 。
        // 15 逻辑槽会一口抢走所有余量，
        // 把 UDPSwiftTXLane/writer/wal 挤成无核——浮动线程会漂进接收域，
        // 跨进程干扰原样回归。
        // 域内预算核算 (15 槽)：tcp1 + fetcher1 + processor1 + UDPSwiftTXLane×8 + encoder池2 + writer1 + wal1 = 15 恰好装满；
        // pub×2 与 background 池(1) 拿 0 核 → 不绑 (低负载，可浮) 
        cfg.encoder_pool_size    = 2;   // 实值恢复 (默认 8 是错的) 
        cfg.decode_pool_size     = 0;   // 发送端无解码线程，预算归零防误占
        cfg.background_pool_size = 1;   // 实值恢复
        cfg.tcp_retrans_pool_size = 1;  // [C4-2] 一个 worker 配 4 核纯浪费
        // reserve 4 → 1：域内只需要给 TCP_RETRANS 保 1 核。
        // 留 4 会把 encoder 池挤到 0 (available=15-used-4) ，编码线程全浮。
        cfg.exclusive_reserve = 1;
        // ============================================================
        // [D1-5] 核域装载：编译期常量 + 合法性自检 (取代环境变量方案，
        //         原 [BUGFIX-7] 的 <cstdlib> 需求随 getenv 一并消失) 
        // 自检原委：常量按 16 物理核机器硬编码，换机器运行时核号可能越界。
        // 越界核号在 init() 的 in_domain 过滤里永远匹配不到任何真实核——
        // 表现为"域内核数不足 → 后申请的线程拿不到核 → 静默退化"，
        // 与其静默降级，不如显式校验：任一核号越界 → 整体回退全核 + WARN
        //  (不部分采纳：半个域的性能行为比没有域更难排查；
        //   回退全核 = 恢复 D1 之前的旧行为，功能正确、性能模型回退，
        //   WARN 一眼可见，改顶部常量重编即恢复) 。
        // 原理：parseCpuList 是纯解析不校验范围，这里补 [0, hw) 界检；
        // hardware_concurrency 为 0 (未知) 时跳过界检、按常量直用
        //  (无法证伪就按声明执行——WSL2 上实测返回 32，不走此分支) 。
        // ============================================================
        const std::vector<int> tx_dom = CorePlanner::parseCpuList(TX_CORE_DOMAIN);
        const int hw_logical = static_cast<int>(std::thread::hardware_concurrency());
        bool dom_valid = !tx_dom.empty();
        if (hw_logical > 0) {
            for (int c : tx_dom) {
                if (c < 0 || c >= hw_logical) { dom_valid = false; break; }
            }
        }
        if (dom_valid) {
            cfg.domain_cores = tx_dom;
        } else {
            LOG_WARN("[D1] 核域常量 \"%s\" 与本机逻辑核数(%d)不匹配，回退全核"
                     " (两进程将共享核域，性能模型退回 D1 之前——请修改顶部常量) ",
                     TX_CORE_DOMAIN, hw_logical);
        }
        CorePlanner::instance().init(cfg);
        LOG_INFO("[D1] 发送端核域: %s (%zu 逻辑核生效)",
                 TX_CORE_DOMAIN, cfg.domain_cores.size());

        // ============================================================
        // [C4-3] (由 MainReceiver 迁入——TCP_RETRANS 是发送端角色) 
        // 重传池先于一切池化/独占申请落位 (init 之后立刻) 
        // 原委：acquireExclusive 不受 reserve 约束 (allocLogicalCore 不看
        // reserve) ，15 槽域被独占吃满后，最晚申请的 TCP_RETRANS
        // 必然拿 0——两轮日志的 "available=0" 就是这条路径。
        // 原理：acquirePool 按 role 缓存 (assigned_pool_) ，先到者定核；
        // 这里先申请占进缓存，NetSender 里的正式调用直接命中——
        // 顺序即优先级，零行为差异。
        // ============================================================
        CorePlanner::instance().acquirePool(CoreRole::TCP_RETRANS_POOL, "sender-retrans");
    }

    // ---------- 日志初始化 ----------
    log_init(true, "logs/sender.log", 5 * 1024 * 1024, 3, true);
    configure_logging();
    Probe::instance().start_aggregator(1000);

    static ThreadCpuMonitor g_mon; 
    g_mon.start(1000, -1, -1);

    // [修改点3] 等效秒数低于生命线上界 2 倍 (3.6s) 即告警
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

    // ---------- 创建发送端引擎 ([PIPE-2]：管线即 NetSender 本体)  ----------
    NetSender::SenderConfig cfg;
    cfg.wal_path    = "sender_wal.bin";
    cfg.mcast_group = MCAST_GROUP;
    cfg.mcast_port  = MCAST_PORT;
    cfg.tcp_port     = TCP_PORT;
    NetSender net_sender(cfg);
    if (!net_sender.healthy()) {
        LOG_ERROR("[WAL] 初始化失败 (磁盘不可写/路径无效) ，退出");
        log_flush();
        return 1;
    }
    net_sender.start();
    // ---------- 预分配 Publisher 核（在 start() 之后——顺序即优先级：此时 15 槽已满，pub 按设计浮动，见 [A1-修]）----------
    {
        for (int i = 0; i < PUBLISHER_THREADS; ++i) {
            CorePlanner::instance().acquireExclusive(
                CoreRole::PUBLISHER, "publisher-" + std::to_string(i));
        }
    }

    Broker&               broker  = net_sender.broker();   // 仅 Publisher 装配需要
    MultiTierRingBuffer&  ring    = net_sender.ring();
    DataFetcher& fetcher          = net_sender.fetcher();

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

    // ---------- 分段 drain (编排已内嵌引擎，耗时统计随 stop 打印)  ----------
    LOG_INFO("[Sender] 停止引擎 (fetcher 排水 → sender 排水 → broker 收尾) ...");
    net_sender.stop();
    //  (旧 drain 计时块与结尾 broker.shutdown() 行删除) 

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

    LOG_INFO("=== 发送端退出 ===");
    CorePlanner::instance().dump(std::cerr);
    // ============================================================
    // [FIX-SD3-③] 显式停 CPU 监视线程
    // 原委：g_mon 是 static 对象，其析构 (内含 stop→join) 要等 main
    // 返回后的静态析构阶段——时点在 log_flush 之后，退出路径不可控。
    // 原理：显式 stop = 置 run_ 标志 + join (≤1 个 1s 打印周期返回) ，
    // 监控线程退出时点从此确定；stop 幂等，析构阶段再调一次无害。
    // ============================================================
    g_mon.stop();
    Probe::instance().stop_aggregator();
    log_flush();
    return 0;
}