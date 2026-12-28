// MainReceiver.cxx
#include <cstdio>
#include <cstring>
#include <thread>
#include <chrono>
#include <atomic>
#include <csignal>
#include <vector>
#include <string>
#include <memory>
#include <algorithm>
#include "Broker.h"
#include "NetReceiver.h"
#include "MultiTierRingBuffer.h"
#include "AdaptiveSubscriber.h"
#include "ConsumerBase.h"
#include "MsgTypes.h"          // [SER] 业务消息定义 (含 MsgTlv.h) 
#include "NetMessage.h"
#include "Coordinator.h"
#include "Probe.h"
#include "CorePlanner.h"
#include "Statistics.h"
#include "Logger.h"
#include "GlobalConfig.h"

// ============ 配置区 ============
#define USE_UNICAST 0

static const char* MCAST_GROUP   = "239.1.1.1";
static const char* SENDER_HOST = "127.0.0.1";
static const uint16_t MCAST_PORT = 5000;
static const uint16_t SENDER_TCP = 6000;

// ============================================================
// [D1-5]/[A1-修] 接收端物理核域 (编译期常量，理由同 MainSender 的 [D1-5]) 
// 划法：接收域 "8-15,24-31" = 16 逻辑槽 ([A1] 4→8 流重划·审核修正版) ：
//   recv×8 + retsnd1(预留) + disp/agent2 + decode池2 + commit1
//   + phys1 + proc×1 = 16 装满即止；proc 其余 7 个负载轻
//    (78k 包/s/线程 ≈ 15-30% CPU) 浮动可接受。
// 物理核 8-15 整核归属 (与发送域 "1-7,16-23" 零共享物理核——
// 上一版 23∈RX 与 7∈TX 同属物理核 7 的 SMT 对，本次归位) 。
// ============================================================
static const char* RX_CORE_DOMAIN = "8-15,24-31";

static const int RUN_SECONDS = 300;
static const int STAT_INTERVAL = 5;
static const size_t CONSUMER_COUNT = 1;
// [RX-PERF ③] 接收端 UDP payload CRC 校验开关：0=关 (可信内网，省 ~0.3-0.6 核) 
#define RX_VERIFY_CRC 0
// ================================
MultiTierRingBuffer ring;
Broker broker(ring);   // [WAL-1] 接收端模式 = 无 WAL (类型即模式) 
std::unique_ptr<NetReceiver> net_receiver;
std::unique_ptr<RootCoordinator> coordinator;
std::atomic<bool> g_shutdown_requested{false};
std::atomic<uint64_t> total_received{0};
// ==========================================
// 信号处理
// ==========================================
inline void signalHandler(int /*sig*/) {
    g_shutdown_requested.store(true, std::memory_order_relaxed);
}

inline void installSignalHandler() {
    struct sigaction sa{};
    sa.sa_handler = signalHandler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);
    LOG_INFO("[Signal] Signal handlers installed");
}

// ==========================================
// 业务服务
// ==========================================
class BusinessService {
public:
    void processNormal(uint64_t seq, const void* data, uint32_t len) {
        (void)seq;
        // [RX-LAT] 端到端延迟采样 (1/1000) ：Publisher 载荷自带 ms 时间戳
        static ProbeSampler g_e2e_sampler(1000);
        if (len >= 27 && g_e2e_sampler.should_record()) {
            uint64_t ts_ms = 0;
#if SERIALIZE_ENABLE
            const PubMsg& m = *static_cast<const PubMsg*>(data);
            ts_ms = m.ts_ms;
            (void)m;
#else
            // 非 SER 路径：载荷头 13 字节 ASCII 毫秒时间戳；zstd 帧首字节不是
            // 数字，digits_ok 会兜住 (压缩帧不会误采) 
            bool digits_ok = true;
            const char* p = static_cast<const char*>(data);
            for (int i = 0; i < 13; ++i) {
                const char c = p[i];
                if (c < '0' || c > '9') { digits_ok = false; break; }
                ts_ms = ts_ms * 10u + static_cast<uint64_t>(c - '0');
            }
            if (!digits_ok) ts_ms = 0;
#endif
            if (ts_ms > 0) {
                const uint64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch()).count();
                if (ts_ms <= now_ms && now_ms - ts_ms < 60000u) {   // 时钟回拨/脏数据防护
                    probe_lat(LAT_E2E_MS).add(now_ms - ts_ms);
                }
            }
        }
#if SERIALIZE_ENABLE
        (void)len;
        // ★ "应用只拿结构体"的兑现点 (原注释保留) ：m.seq 是 Publisher 自己的
        //   序号，与 Broker 全局 seq 无关，勿混用。
        const PubMsg& m = *static_cast<const PubMsg*>(data);
        (void)m;
#else
        (void)data; (void)len;
#endif
        total_received.fetch_add(1, std::memory_order_relaxed);
    }

    void processCompensate(uint64_t seq, const void* data, uint32_t len) {
        processNormal(seq, data, len);   // 补偿与正常处理同一套解析
    }
};

// ==========================================
// 主程序
// ==========================================
int main() {
    set_thread_name_self("main-rx");
    installSignalHandler();
    {
        CorePlanner::Config cfg;

        cfg.smt_aware = false;   // [BUGFIX-6] 同 MainSender，与注释对齐
        // [BUGFIX-5] 池尺寸回归修复 (对照 300k 日志实值 decode=2/bg=1)
        // 域内预算核算 (16 槽，[A1-修] 后)：recv×8 + retsnd1 + disp/agent2 + decode池2
        // + commit1 + phys1 + proc×1 = 16 装满即止；proc 其余 7 个浮动 (≈15-30% CPU)
        // reserve 2：decode 池在 NetReceiver 构造期申请，available = 16 − 已用 − 2 仍 ≥ 预算 2；
        // 留 4 没必要 (域已装满，不存在"晚到的池申请")
        cfg.encoder_pool_size    = 0;   // 接收端无编码线程，预算归零
        cfg.decode_pool_size     = 2;   // 实值恢复 (默认 8 会在域内抢 6 核，
                                        // 挤得 commit/retwk 无核——最危险的一项) 
        cfg.background_pool_size = 1;   // 实值恢复
        cfg.tcp_retrans_pool_size = 0;  // 接收端 retsnd 走 SENDER 角色独占，本池预算归零
        cfg.exclusive_reserve = 2;

        // ============================================================
        // [D1-5] 核域装载：编译期常量 + 合法性自检 (取代环境变量方案) 
        // 历史教训 (原 [BUGFIX-1]) ：环境变量版曾把 TX/RX 写反，
        // 双进程将落进同一个发送域——常量化后此类错误的显形位置
        // 从运行环境前移到 code review (TX_/RX_ 命名即身份) 。
        // 自检原委与原理：同 MainSender 的 [D1-5]——常量按 16 物理核
        // 机器硬编码，任一核号越界即整体回退全核 + WARN，不部分采纳。
        // ============================================================
        const std::vector<int> rx_dom = CorePlanner::parseCpuList(RX_CORE_DOMAIN);
        const int hw_logical = static_cast<int>(std::thread::hardware_concurrency());
        bool dom_valid = !rx_dom.empty();
        if (hw_logical > 0) {
            for (int c : rx_dom) {
                if (c < 0 || c >= hw_logical) { dom_valid = false; break; }
            }
        }
        if (dom_valid) {
            cfg.domain_cores = rx_dom;
        } else {
            LOG_WARN("[D1] 核域常量 \"%s\" 与本机逻辑核数(%d)不匹配，回退全核"
                     " (两进程将共享核域，性能模型退回 D1 之前——请修改顶部常量) ",
                     RX_CORE_DOMAIN, hw_logical);
        }
        CorePlanner::instance().init(cfg);
        LOG_INFO("[D1] 接收端核域: %s (%zu 逻辑核生效)",
                 RX_CORE_DOMAIN, cfg.domain_cores.size());
        // [BUGFIX-3] TCP_RETRANS_POOL 预申请已移至 MainSender (发送端角色) 
    }

    log_init(true, "logs/receiver.log", 5 * 1024 * 1024, 3, true);
    configure_logging();
    Probe::instance().start_aggregator(1000);

    // [RX-OBS] 1Hz 线程 CPU% + 内核 UDP 丢包 (端口区间 = 组播 8 流) 
    static ThreadCpuMonitor g_cpu_mon;
    g_cpu_mon.start(1000, MCAST_PORT, MCAST_PORT + NET_UDP_LANES - 1);

#if USE_UNICAST
    LOG_INFO("=== 接收端启动 (单播模式，%llu 消费者，类Epoll多分片架构)  ===",
             (unsigned long long)CONSUMER_COUNT);
#else
    LOG_INFO("=== 接收端启动 (组播模式，%llu 消费者，类Epoll多分片架构)  ===",
             (unsigned long long)CONSUMER_COUNT);
#endif
    LOG_INFO("发送端 TCP 重传端口: %u", SENDER_TCP);
    LOG_INFO("运行时间: %d 秒", RUN_SECONDS);
    LOG_INFO("CPU 核心数: %u", std::thread::hardware_concurrency());

    // ---------- 业务服务 ----------
    BusinessService business_logic;

    // ---------- 配置 ReliableConsumer ----------
    ReliableConsumer::Config rc_cfg;
    rc_cfg.dedup_window = 1 << 20;
    rc_cfg.reorder_depth = 4096;
    rc_cfg.max_retry = 3;
    rc_cfg.retry_interval_ms = 100;
    rc_cfg.enable_compensation = true;

    ReliableConsumer::Callbacks rc_cbs;
    rc_cbs.on_message = [&](uint64_t seq, const void* data, uint32_t len) {
        business_logic.processNormal(seq, data, len);
    };
    rc_cbs.on_compensate = [&](uint64_t seq, const void* data, uint32_t len) {
        business_logic.processCompensate(seq, data, len);
    };
    rc_cbs.on_failure = [](uint64_t seq, int retry, const char* reason) {
        (void)seq; (void)retry; (void)reason;
    };
    rc_cbs.on_dead_letter = [](uint64_t seq, const void* data, uint32_t len) {
        (void)seq; (void)data; (void)len;
    };
#if SERIALIZE_ENABLE
    // [SER] TLV → PubMsg。
    //   thread_local：hook 的存储必须活到回调返回之后，而 dispatch 是同步调用，
    //   每 consumer 一个线程 → thread_local 天然一人一份，多消费者也不竞争。
    rc_cbs.on_decode = [](const void* d, uint32_t n,
                          const void** od, uint32_t* ol) -> bool {
        thread_local PubMsg m;
        if (!bus::decodeMsg(MSG_TYPE_PUB, d, n, m)) {
            return false;
        }
        *od = &m;
        *ol = static_cast<uint32_t>(sizeof(m));
        return true;
    };
#endif

    // ============================================================
    // [A1] UDP_RECV 预留循环 4 → NET_UDP_LANES (= 8) + retsnd 预留
    // 原委①：循环上限硬编码 4，扩容后 4 个新收包线程拿不到核
    // (静默浮动，排水余量白扩) 。改按常量派生。
    // 原委②：retsnd (重传请求线程) 的申请在启动序里排在 8 个处理
    // 线程之后——16 槽装到它时已无核。500k 丢包场景它 90%+ CPU，
    // 浮动会漂进发送域。按 [C4-3] 顺序即优先级原理先申请占进缓存
    // (tag 与 retransmitSenderLoop 内部一致，启动时直接命中) 。
    // ============================================================
    for (int i = 0; i < NET_UDP_LANES; ++i) {
        CorePlanner::instance().acquireExclusive(
            CoreRole::UDP_RECV, "net-receiver-udp-" + std::to_string(i));
    }
    CorePlanner::instance().acquireExclusive(
        CoreRole::SENDER, "net-receiver-tcp-retrans");
    // ---------- 创建根协调器 ----------
    // ★ 修复：num_consumers_ 参数同时决定 slots_ 数组容量和 shard 数。
    //   传 MAX_CONSUMERS(2048) 会让 num_shards = min(2048, 8) = 8，
    //   启动 16 个 dispatcher/agent 线程，占满 CorePlanner 的 domain 内核心，
    //   导致 UDPSwiftRXLane 拿不到核 (unbound) 。
    //   实际消费者数是 CONSUMER_COUNT(1)，传它即可。
    coordinator.reset(new RootCoordinator(CONSUMER_COUNT, &ring));
    coordinator->start_all();
    LOG_INFO("[协调器] 已启动，分片数=%llu",
             (unsigned long long)coordinator->shard_count());

    // ---------- 创建消费者 ----------
    std::vector<ReliableConsumer*> consumers;
    consumers.reserve(CONSUMER_COUNT);

    size_t num_cores = std::thread::hardware_concurrency();
    if (num_cores == 0) num_cores = 1;

    for (uint32_t i = 0; i < CONSUMER_COUNT; ++i) {
        auto* rc = new ReliableConsumer(rc_cfg, rc_cbs);
        consumers.push_back(rc);

        // int bind_core = static_cast<int>(i % num_cores);

        // bind_core = i % num_cores 会在 CONSUMER_COUNT=1 时绑到核 0 (系统预留核) 
        broker.addSubscriber("Consumer-" + std::to_string(i), 
                             ring, 
                             rc->get_handler(),
                             *coordinator, 
                             i,
                             /*bind_core=*/
                             -1,
                             1000, 
                             -1);
    }

    // ---------- 创建网络接收器 ----------
    {
#if USE_UNICAST
        net_receiver.reset(new NetReceiver(SENDER_HOST, 
                                           MCAST_PORT,
                                           SENDER_HOST, 
                                           SENDER_TCP, 
                                           ring));
#else
        net_receiver.reset(new NetReceiver(MCAST_GROUP, 
                                           MCAST_PORT,
                                           SENDER_HOST, 
                                           SENDER_TCP, 
                                           ring));
#endif
        // [LIFETIME] coord_ptr 的生命周期由清理顺序保证：
        //   net_receiver 必须先于 coordinator 销毁。
        //   当前 MainReceiver.cxx 尾部清理顺序满足此约定。
        RootCoordinator* coord_ptr = coordinator.get();
        auto* fm = net_receiver->fecManager();
        net_receiver->fecManager()->setCommitNotifier(
            [coord_ptr, fm, &consumers]() { 
                coord_ptr->notify_commit(); 
                // [FIX-RB-SKIP] committer 推进水位 → consumer 越过跳过区间
                // watermark = 推进后的 next_expected_seq_ (其下全部已提交/跳过) 
                if (!consumers.empty()) {
                    consumers.front()->reorder().markCommittedTo(fm->nextExpectedSeq());
                }
            });

        // ============================================================
        // [D2] 停滞跳过默认开启
        // 原委：300k 实测铁证——头部一个死块把 committer 卡死 45 秒，
        // 期间 ring 里 ready=10,952,416 条已解码数据无法交付。
        // 跳过上报还会推动发送端 WAL min_read → floor 推进，
        // 让 [COMMITTER-SKIP-WAL] 分段跳正常运转。
        // 原理：阈值 1000ms 与缺口探测 gapTriggerMs(200ms) 解耦 ([F5-1]) ，
        // 探测/重传节奏不受影响。需要旧行为做 A/B 时改 false 重编。
        // ============================================================
        bool stall_skip = true;
        net_receiver->fecManager()->setStallSkipEnabled(stall_skip);
        net_receiver->fecManager()->setStallSkipMs(1000);
        LOG_INFO("[配置] committer 停滞跳过：%s，超时阈值：%lld ms",
                 stall_skip ? "开启" : "关闭",
                 (long long)net_receiver->fecManager()->stallSkipMs());

#if !RX_VERIFY_CRC
        net_receiver->fecManager()->setVerifyCrc(false);
        LOG_WARN("[RX-PERF] verify_crc=OFF (可信内网模式；要校验改 RX_VERIFY_CRC=1) ");
#endif
    }

    // ---------- 启动网络接收器 ----------
    net_receiver->start();
    broker.startAll();

    const auto& subs = broker.subscribers();
    LOG_INFO("[系统] %llu 个消费者已启动，运行 %d 秒...",
             (unsigned long long)subs.size(), RUN_SECONDS);

    // ---------- 主循环 ----------
    auto start_time = std::chrono::steady_clock::now();
    int elapsed_seconds = 0;
    const int CHECK_INTERVAL_MS = 100;
    bool exited_by_signal = false;

    uint64_t last_write_seq = 0;
    int stall_count = 0;
    const int STALL_THRESHOLD = 3;

    while (elapsed_seconds < RUN_SECONDS && !g_shutdown_requested.load()) {
        int remaining_ms = STAT_INTERVAL * 1000;
        while (remaining_ms > 0 && !g_shutdown_requested.load()) {
            int wait_ms = std::min(remaining_ms, CHECK_INTERVAL_MS);
            std::this_thread::sleep_for(std::chrono::milliseconds(wait_ms));
            remaining_ms -= wait_ms;
        }
        if (g_shutdown_requested.load()) {
            exited_by_signal = true;
            break;
        }
        elapsed_seconds += STAT_INTERVAL;
        if (elapsed_seconds > RUN_SECONDS) break;

        auto now = std::chrono::steady_clock::now();
        double elapsed = std::chrono::duration<double>(now - start_time).count();

        // ---------- 网络层统计 ----------
        LOG_INFO("\n[%6.1fs] 网络层:\n"
                 "  UDP 收到: %llu | 写 RingBuffer: %llu | CRC 失败: %llu\n"
                 "  重传请求: %llu | 重传消息收到: %llu",
                 elapsed,
                 (unsigned long long)net_receiver->udpReceived(),
                 (unsigned long long)net_receiver->ringPublishedUdp(),
                 (unsigned long long)net_receiver->udpCrcFail(),
                 (unsigned long long)net_receiver->retransmitRequested(),
                 (unsigned long long)net_receiver->retransmitMsgsReceived());

        {
            auto snap = net_receiver->fecManager()->diagSnapshot();
            if (snap.blocks_created_total == 0) {
                LOG_INFO("  ── FEC 块快照 ──\n"
                         "  blockSeen范围: (none)  active=0");
            } else {
                LOG_INFO("  ── FEC 块快照 ──\n"
                         "  blockSeen范围: [%llu, %llu]  active=%llu\n"
                         "  created=%llu completed=%llu dead=%llu retried=%llu "
                         "decOk=%llu decFail=%llu",
                         (unsigned long long)snap.min_block_seen,
                         (unsigned long long)snap.max_block_seen,
                         (unsigned long long)snap.active_blocks,
                         (unsigned long long)snap.blocks_created_total,
                         (unsigned long long)snap.blocks_completed_total,
                         (unsigned long long)snap.blocks_dead_total,
                         (unsigned long long)snap.blocks_retried_total,
                         (unsigned long long)snap.blocks_decoded_ok_total,
                         (unsigned long long)snap.blocks_decoded_fail_total);
            }
        }

        uint64_t cur_write = ring.writeSeq();
        if (cur_write == last_write_seq) {
            stall_count++;
            if (stall_count >= STALL_THRESHOLD) {
                LOG_WARN("检测到水位停滞，导出探针事件 (当前水位=%llu, 已停滞 %d 个周期)",
                         (unsigned long long)cur_write, stall_count);
                Probe::instance().dump_to_log(300, LogLevel::WARN);

                net_receiver->fecManager()->dumpStuckBlocks(cur_write, 500);
                stall_count = 0;
            }
        } else {
            stall_count = 0;
            last_write_seq = cur_write;
        }

        {
            auto* fm = net_receiver->fecManager();
            uint64_t skBlocks = fm->skippedBlocksTotal();
            uint64_t skMsgs = fm->skippedMsgsTotal();
            if (skBlocks > 0) {
                LOG_WARN("  ── 跳过统计 ──\n"
                         "  skipped: blocks=%llu msgs=%llu last=[%llu, %llu]",
                         (unsigned long long)skBlocks,
                         (unsigned long long)skMsgs,
                         (unsigned long long)fm->lastSkipMin(),
                         (unsigned long long)fm->lastSkipMax());
            } else {
                LOG_INFO("  ── 跳过统计 ──\n"
                         "  skipped: 0");
            }
        }

        // ---------- 消费者状态 ----------
        size_t tier_counts[MultiTierRingBuffer::COUNT] = {0};
        uint64_t wseq = ring.writeSeq();
        size_t print_limit = std::min(subs.size(), size_t(10));

        // 上一次 diag 时的"拼包中止总数"，用于"只在变化时打印"。
        //   abort 与守恒是正交的：丢包链路上 abort 一直涨、但两条等式仍然成立，
        //   所以不能只在 !balanced() 时打，那样永远看不到它；
        //   也不能每周期都打 (100ms 一次 = 每秒 10 行) 。
        //   稳态 0 则完全安静。
        //   diag 只在一个线程里跑，static 无需保护；subs 数量变了就重置。
        static std::vector<uint64_t> last_abort;
        if (last_abort.size() != subs.size()) last_abort.assign(subs.size(), 0);

        for (size_t idx = 0; idx < print_limit; ++idx) {
            auto* sub = subs[idx].get();
            uint64_t rseq = sub->consumedSeq();
            uint64_t delivered = sub->delivered();
            // ---------- 编解码 / 序列化失败 ----------
            //   两个桶修法不同，所以分开打：
            //     decode_fail = 压缩帧解不出来 → 字典/ZSTD_ENABLE/CODEC_COMPRESS
            //     parse_fail  = 解出来了但不是 TLV → 两端 SERIALIZE_ENABLE 或字段号
            const uint64_t dec_fail = (idx < consumers.size())
                ? consumers[idx]->stats_.decode_fail.load(std::memory_order_relaxed)
                : 0;
            if (dec_fail != 0) {
                LOG_ERROR("  [OBS] %s 解码失败 %llu 条"
                          " (守恒：收到 = ok + dead_letter + decode_fail + parse_fail) ",
                          sub->name().c_str(), (unsigned long long)dec_fail);
            }
            const uint64_t parse_fail = (idx < consumers.size())
                ? consumers[idx]->stats_.parse_fail.load(std::memory_order_relaxed)
                : 0;
            if (parse_fail != 0) {
                LOG_ERROR("  [OBS] %s TLV 解析失败 %llu 条"
                          " (守恒：收到 = ok + dead_letter + decode_fail + parse_fail) ",
                          sub->name().c_str(), (unsigned long long)parse_fail);
            }

            // ---------- 拼包：两条等式 + 五类中止 ----------
            //   到达守恒：read == single + first + middle + last + unknownArrivals
            //   消息守恒：opened == complete + Σabort + (inMsg ? 1 : 0)
            const uint64_t ab_hole = sub->abortHole();
            const uint64_t ab_bnd  = sub->abortBoundary();
            const uint64_t ab_big  = sub->abortOversize();
            const uint64_t ab_unk  = sub->abortUnknown();
            const uint64_t ab_drn  = sub->abortDrain();
            const uint64_t ab_tot  = ab_hole + ab_bnd + ab_big + ab_unk + ab_drn;
            const bool     bal     = sub->reassemblyBalanced();

            // 守恒不成立 → 每次必打 (这是真错误) ；
            // 守恒成立但中止数变化 → 打一次 (这是"发生了什么"，不是错误) 。
            if (!bal || ab_tot != last_abort[idx]) {
                LOG_ERROR("  [OBS] %s 拼包 read=%llu opened=%llu done=%llu inMsg=%llu "
                          "illegal=%llu | abort 合计=%llu「HOLE=%llu BND=%llu BIG=%llu "
                          "UNK=%llu DRAIN=%llu」| %s",
                          sub->name().c_str(),
                          (unsigned long long)sub->reassemblerStats(),
                          (unsigned long long)sub->reassemblerOpened(),
                          (unsigned long long)sub->reassemblerComplete(),
                          (unsigned long long)sub->reassemblerInMsg(),
                          (unsigned long long)sub->reassemblerIllegal(),
                          (unsigned long long)ab_tot,
                          (unsigned long long)ab_hole,
                          (unsigned long long)ab_bnd,
                          (unsigned long long)ab_big,
                          (unsigned long long)ab_unk,
                          (unsigned long long)ab_drn,
                          bal ? "守恒成立" : "★★ 守恒不成立");
                last_abort[idx] = ab_tot;
            }

            // 进片对账：metrics_.fragments_read 与 reassembler.read_ 必须相等。
            // [FIX-OBS] skip 后两口径必然分叉 (差值 ≈ skipped 总量) ，属预期，
            // 不再按 ERROR 误报；只有超出 skip 解释范围 (+64 统计窗口抖动) 
            // 的分叉才是真异常 (有人绕过 feed() 或只改了一边) 。
            {
                const uint64_t fed = sub->fragmentsFed();
                const uint64_t rd  = sub->reassemblerStats();
                if (fed != rd) {
                    const uint64_t skipped_total =
                        net_receiver->fecManager()->skippedMsgsTotal();
                    const int64_t  drift = (int64_t)fed - (int64_t)rd;
                    const uint64_t abs_drift =
                        (uint64_t)(drift < 0 ? -drift : drift);
                    if (abs_drift > skipped_total + 64) {
                        LOG_ERROR(" [OBS] %s 进片计数异常分叉 metrics=%llu "
                                 "reassembler=%llu skipped=%llu (超出 skip 解释范围) ",
                                 sub->name().c_str(),
                                 (unsigned long long)fed,
                                 (unsigned long long)rd,
                                 (unsigned long long)skipped_total);
                    } else {
                        LOG_INFO(" [OBS] %s 进片计数差为 skip 预期 metrics=%llu "
                                 "reassembler=%llu skipped=%llu",
                                 sub->name().c_str(),
                                 (unsigned long long)fed,
                                 (unsigned long long)rd,
                                 (unsigned long long)skipped_total);
                    }
                }
            }

            size_t tier = sub->currentTier();
            uint64_t lag = (rseq > wseq) ? 0 : (wseq - rseq);
            if (tier < MultiTierRingBuffer::COUNT) tier_counts[tier]++;

            LOG_INFO("  %-12s | consumed=%llu | delivered=%llu | tier=%llu | lag=%llu",
                     sub->name().c_str(),
                     (unsigned long long)rseq,
                     (unsigned long long)delivered,
                     (unsigned long long)tier,
                     (unsigned long long)lag);
        }
        if (subs.size() > 10) {
            LOG_INFO("  ... (其余 %llu 个消费者省略)",
                     (unsigned long long)(subs.size() - 10));
        }

        // ---------- FEC 重传注入路径观测 ----------
        // injectRetransmittedPacket 的 6 个丢弃出口计数 + orphan 兜底两格。
        // 判读：orph 涨必须被 saved 同步消化 ([FIX-ORPHAN] 兜底写 ring) ，
        // 稳态 orph 趨零；ready 是兜底上界，committer 依此做无块推进。
        // c 涨=块COMPLETE但committer不认；d 涨=receivedMask提前置位；
        // s 涨=水位错位；全不动+dead=0=接受但状态机无人收尾。
        {
            auto* fm = net_receiver->fecManager();
            auto rs = fm->retransStats();
            LOG_INFO(" ── retrans 注入 ── s=%llu d=%llu dead=%llu c=%llu oob=%llu "
                     "orph=%llu saved=%llu ready=%llu",
                     (unsigned long long)rs.stale, (unsigned long long)rs.dedup,
                     (unsigned long long)rs.dead, (unsigned long long)rs.complete,
                     (unsigned long long)rs.oob, (unsigned long long)rs.orphan,
                     (unsigned long long)rs.orphan_saved, (unsigned long long)rs.orphan_ready);
            // ============================================================
            // [AUD-3] 完成触发来源 (5s 快照) 
            // 原委：悬案 1 判决数据——块"凑齐"由谁触发：UDP 批路径
            // 还是重传注入路径。判读：注入路径长期为 0 而注入量很大
            // = 注入永远补不完块 (完成判断缺失) ，实锤悬案 1；
            // 两者都涨且与 blocks_completed 同趋势 = 完成机制健康。
            // 口径：两计数是"触发次数"不是"块数" (转 DECODING 也算一次) ，
            // 与 diagSnapshot 的 blocks_completed 不做绝对对账，看趋势。
            // ============================================================
            LOG_INFO(" ── 完成触发 ── UDP批=%u 注入=%u",
                     fm->audCompleteUdp(), fm->audCompleteInject());
        }

        LOG_INFO("  ── 层级分布: L0=%llu L1=%llu L2=%llu L3=%llu",
                 (unsigned long long)tier_counts[0],
                 (unsigned long long)tier_counts[1],
                 (unsigned long long)tier_counts[2],
                 (unsigned long long)tier_counts[3]);

        {
            auto rd = net_receiver->retransDiag();
            LOG_INFO("  ── 重传链路诊断 ──\n"
                     "  conn: attempt=%llu fail=%llu ok=%llu closed=%llu\n"
                     "  req:  started=%llu done=%llu timeout=%llu rq=%llu\n"
                     "  recv: timeouts=%llu ends=%llu",
                     (unsigned long long)rd.conn_attempts,
                     (unsigned long long)rd.conn_fails,
                     (unsigned long long)rd.conn_ok,
                     (unsigned long long)rd.conn_closed,
                     (unsigned long long)rd.req_started,
                     (unsigned long long)rd.req_completed,
                     (unsigned long long)rd.req_timed_out,
                     (unsigned long long)rd.rq_depth,
                     (unsigned long long)rd.recv_timeouts,
                     (unsigned long long)rd.end_received);

            // [B-6] 入口校验出口 + [OBS] 守恒自检
            {
                auto bp = net_receiver->fecManager()->badPacketStats();
                LOG_INFO("  ── 入口校验 ──\n"
                         "  crcFail=%llu verMismatch=%llu badLen=%llu\n"
                         "  badIndexOOB=%llu badClass=%llu badRange=%llu\n"
                         "  fragStateInv=%llu fragStateCfl=%llu retransHoles=%llu",
                         (unsigned long long)bp.crc_fail,
                         (unsigned long long)bp.bad_version,
                         (unsigned long long)bp.bad_len,
                         (unsigned long long)bp.bad_index_oob,
                         (unsigned long long)bp.bad_class,
                         (unsigned long long)bp.bad_range,
                         (unsigned long long)bp.frag_state_invalid,
                         (unsigned long long)bp.frag_state_conflict,
                         (unsigned long long)rd.holes);
                // [OBS] 守恒：进来的 = 收下的 + 各类丢弃
                LOG_INFO(" ── 入口守恒 ── total=%llu accepted=%llu inflight=%lld %s",
                         (unsigned long long)bp.total, 
                         (unsigned long long)bp.accepted,
                         (long long)bp.inflight,
                         bp.balanced ? "OK" : "*** 不成立：有一条没计数的丢弃路径 ***");
            }
            if (rd.cur_begin != 0) {
                LOG_INFO("  cur:  [%llu, %llu) got=%llu elapsed=%llums",
                         (unsigned long long)rd.cur_begin,
                         (unsigned long long)rd.cur_end,
                         (unsigned long long)rd.cur_got,
                         (unsigned long long)rd.cur_elapsed_ms);
            }
        }
    }

    // ---------- 收集统计数据 ----------
    auto collect_stats = [&]() {
        Statistics stats;
        stats.udpReceived = net_receiver->udpReceived();
        stats.udpCrcFail = net_receiver->udpCrcFail();
        stats.udpSimDropped = net_receiver->udpSimDropped();
        stats.ringPublishedUdp = net_receiver->ringPublishedUdp();
        stats.retransmitRequests = net_receiver->retransmitRequested();
        stats.retransmitRequestedMsgs = net_receiver->retransmitRequestedMsgs();
        stats.retransmitMsgsReceived = net_receiver->retransmitMsgsReceived();

        uint64_t total_delivered = 0, total_lost = 0;
        uint64_t total_upgrades = 0, total_downgrades = 0;
        for (const auto& sub : subs) {
            total_delivered += sub->delivered();
            total_lost += sub->lost();
            const auto& m = sub->metrics();
            total_upgrades += m.upgrade_count.load(std::memory_order_relaxed);
            total_downgrades += m.downgrade_count.load(std::memory_order_relaxed);
        }
        stats.totalDelivered = total_delivered;
        stats.totalLost = total_lost;
        stats.totalUpgrades = total_upgrades;
        stats.totalDowngrades = total_downgrades;

        uint64_t max_biz = 0, dedup_skipped = 0, process_ok = 0;
        uint64_t process_fail = 0, compensate_ok = 0, dead_letter = 0;
        for (auto* rc : consumers) {
            auto& s = rc->stats_;
            max_biz = std::max(max_biz,
                s.business_consumed_seq.load(std::memory_order_relaxed));
            dedup_skipped += s.dedup_skipped.load(std::memory_order_relaxed);
            process_ok += s.process_ok.load(std::memory_order_relaxed);
            process_fail += s.process_fail.load(std::memory_order_relaxed);
            compensate_ok += s.compensate_ok.load(std::memory_order_relaxed);
            dead_letter += s.dead_letter.load(std::memory_order_relaxed);
        }
        stats.maxBusinessConsumedSeq = max_biz;
        stats.totalDedupSkipped = dedup_skipped;
        stats.totalProcessOk = process_ok;
        stats.totalProcessFail = process_fail;
        stats.totalCompensateOk = compensate_ok;
        stats.totalDeadLetter = dead_letter;

        return stats;
    };

    // ---------- 信号强制退出 ----------
    if (exited_by_signal) {
        LOG_INFO("\n[信号] 收到退出信号，立即输出统计并退出...");
        // 退出前记录日志
        auto stats = collect_stats();
        stats.dump();
        LOG_INFO("=== 接收端退出 (信号强制)  ===");
        log_flush();          // ← 补这一行，把统计行刷进文件
        _exit(0);
    }

    // ---------- 正常超时退出 ----------
    LOG_INFO("\n[超时] 运行时间到，正在清理...");
    auto stats = collect_stats();
    stats.dump();

    // ---------- 严格逆序清理 ----------
    LOG_INFO("[清理] 停止并销毁所有订阅者...");
    broker.shutdown();

    LOG_INFO("[清理] 停止网络接收器...");
    net_receiver->stop();
    net_receiver.reset();

    LOG_INFO("[清理] 停止业务消费者...");
    for (auto* rc : consumers) {
        rc->stop();
        delete rc;
    }
    consumers.clear();

    LOG_INFO("[清理] 停止协调器...");
    coordinator->stop_all();
    coordinator.reset();

    LOG_INFO("[清理] 完成");

    g_cpu_mon.stop();

    Probe::instance().stop_aggregator();

    log_flush();

    return 0;
}