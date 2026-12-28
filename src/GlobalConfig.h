// GlobalConfig.h
#pragma once

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include "Logger.h"

// ================================= 操作系统调优 =================================
// sysctl net.core.netdev_max_backlog (默认1000)
// sudo sysctl -w net.core.netdev_max_backlog=65536
// ================================= 全局配置 =================================
// =============================== 符号与 MTU =================================
// [PARAM] 符号字节数：整个工程的唯一真源 (= 线上每个 UDP 包承载的 payload 字节数) 。
//   改这一个数即可调整 payload 规模；其余全部派生：
//     FECConfig::SYMBOL_SIZE / BLOCK_BUFFER_SIZE / UDPLaneBatch::PAYLOAD_SIZE
//     Slot::payload[] / NetReceiver 的收包缓冲 / NetSender 的 iovec 长度
//   可用 -DSYMBOL_BYTES=512 覆盖，便于按不同规模压测。
//   ★ 改大之前必须同步复核两处 (都有编译期断言把关) ：
//       - MTU 预算：FECCommon.h 里 sizeof(PacketHeader)+SYMBOL_SIZE <= UDP_PAYLOAD_MAX
//       - ring 内存：MultiTierRingBuffer.h 里 sizeof(Slot)*MAX_CAP <= RING_BUDGET_MB
#ifndef SYMBOL_BYTES
  #define SYMBOL_BYTES 256
#endif
// ============================================================
// [DEBUG-HOLE] 空洞注入测试钩子 (编译期) 
// 把 seq == DEBUG_HOLE_INJECT_SEQ 的消息强制当成环覆盖占位 (len=0) ，
// 走 [HOLE-HEAL] 的真实自愈路径。UINT64_MAX = 关闭 (默认，产物零差异) 。
// 用法：编译时加 -DDEBUG_FAKE_HOLE_SEQ=5000000
// ============================================================
#ifndef DEBUG_FAKE_HOLE_SEQ
#define DEBUG_FAKE_HOLE_SEQ UINT64_MAX
#endif
static constexpr uint64_t DEBUG_HOLE_INJECT_SEQ = DEBUG_FAKE_HOLE_SEQ;
// [PARAM] MAX_MSG_SIZE 保留为兼容别名。
//   len 退出协议后它已不再表示"单条消息上限" (消息可以任意长，由应用层自述) ，
//   只是"符号字节数"。保留旧名以免牵动 40 余处引用。
static const uint32_t MAX_MSG_SIZE  = SYMBOL_BYTES;
// [BP] 发布背压阈值：fetcher 落后 ≥256k 条即阻塞 Publisher。≪ MAX_CAP(1M)，保护 SenderDataItem 持的槽位裸指针
static constexpr uint64_t CONSUME_LAG_LIMIT = 262144;
  
static constexpr int ROOT_LOOP_PIN_CORE = 0;
// [RX-PERF ②A] 消费者唤醒自旋预算 (µs)：预算内用 CPU_PAUSE 吸收高频提交下的 futex 往返，耗尽才睡；0 = 关闭
#ifndef RX_CONSUMER_SPIN_US_DEFAULT
#define RX_CONSUMER_SPIN_US_DEFAULT 20
#endif
static constexpr uint64_t RX_CONSUMER_SPIN_US = RX_CONSUMER_SPIN_US_DEFAULT;
// ---------------- MTU 预算：保证单个 UDP 数据报不被 IP 分片 ----------------
//   Linux 没有能直接 include 的"链路 MTU 宏" (内核 IP_MAX_MTU=65535 与以太网 MTU
//   无关，include 了只会误导) 。所以：
//     * 编译期：取最坏情况的保守常量 NIC_MTU_BYTES=1500；
//     * 运行期：NetSender 用 setsockopt(IP_MTU_DISCOVER, IP_PMTUDISC_DO) 让内核
//               在超限时直接返回 EMSGSIZE，而不是静默切分片 (见 NetSender 构造函数) 。
#ifndef NIC_MTU_BYTES
  #define NIC_MTU_BYTES 1500      // 标准以太网；巨帧环境可覆盖为 9000
#endif
static const uint32_t MTU_IP_UDP_OVERHEAD = 20 + 8;   // IPv4 头(20) + UDP 头(8)
static const uint32_t MTU_SAFETY_BYTES    = 32;       // VLAN 4B / PPPoE 8B / 隧道预留
// 单个 UDP 数据报可承载的最大字节数 (含 PacketHeader) 
static const uint32_t UDP_PAYLOAD_MAX = NIC_MTU_BYTES
                                      - MTU_IP_UDP_OVERHEAD
                                      - MTU_SAFETY_BYTES;   // 1500-28-32 = 1440

// ======================= 消息分片 (阶段 A：仅传输层)  =======================
// 背景：底层符号固定 SYMBOL_SIZE，应用消息可以任意长；一条长消息要拆成
//       ceil(len/SYMBOL_SIZE) 个连续 seq 的符号。这里只定义"能拆多大"。
//
// ★ 总开关默认 0：接收端拼包器尚未就位 (阶段 B/C) ，此刻放行长消息会让
//   业务把每个分片当成一条独立消息。阶段 C 完成后改成 1。
#ifndef ENABLE_MSG_FRAGMENTATION
  #define ENABLE_MSG_FRAGMENTATION 1
#endif

// 片内状态：随 Slot.fragState 一路带下去 (WAL/重传/拼包器都靠它) 
enum FragStateEnum : uint8_t {
    FRAG_SINGLE  = 0,   // 本片独自构成一条完整消息
    FRAG_FIRST   = 1,   // 消息首片 (后面还有) 
    FRAG_MIDDLE  = 2,   // 消息中间片
    FRAG_LAST    = 3,   // 消息末片 (收尾) 
    FRAG_UNKNOWN = 0xFF // 不可信 (FEC 恢复出的片：包头没参与编码) 
};

// 单条消息上限 (8MB) 。不是协议限制，是"防呆"：一条消息占用 ring 槽位的
// 时间与它的片数成正比，太长的消息会把背压窗口挤爆。
// 此处可以设计成与 RingBuffer 的容量联动, 而不是孤立的宏
#ifndef MAX_MSG_BYTES
  #define MAX_MSG_BYTES (8u << 20)
#endif
static const uint32_t MAX_MSG_FRAGMENTS = MAX_MSG_BYTES / MAX_MSG_SIZE;   // 默认 32768

// 片数不能超过 ring 容量的 1/4：否则单条消息自己就能把 ring 写满，
// 背压会退化成死锁 (生产者等消费者，消费者等生产者让位) 。
static_assert(MAX_MSG_FRAGMENTS * 4 <= 1048576u,
              "[FRAG] MAX_MSG_BYTES 过大：单条消息的片数不应超过 ring 容量的 1/4");

static const size_t   RING_CAPACITY = 4096;    // 必须为 2 的幂
static const size_t   RING_MASK     = RING_CAPACITY - 1;
static const size_t   BLOCK_MARGIN  = 256;     // BLOCK 策略的安全余量

// ★ 多组播流：发送端 sender 数 / 接收端 UDP socket 数
// 两端必须一致：发送端把 FEC 块按 blockId % NET_UDP_LANES 分流，
// 接收端每条流一个 socket 一个 recv 线程，各自绑 mcast_port + i。
// 改这个值需要同时确保：
// - 发送端 UDP 源端口范围 [mcast_port, mcast_port + NET_UDP_LANES)
// - 接收端 bind 端口范围相同
// - 组播场景下 IGMP 加入覆盖整个端口范围
// ============================================================
// [A1] 4 → 8 —— 接收端排水扩容 (500k 实测触发的容量修复) 
// 原委：500k msg/s 实测，4 流 × 625k 包/s 时每流 156k 包/s，
// rx-udp 线程 95%+ 仍排不干，64MB rcvbuf 秒满 → 内核丢包 ~25%
// → 修复通道过载 → committer 积压 17 万块 → e2e 16s → delivered 腰斩。
// 单流排水速率是硬常数，唯一解法是增加流数把每流到达率摊薄。
// 原理：4→8 后每流到达率减半 (78k 包/s) ，排水余量 ×2。
// 下游全部按本常量派生，零代码自动适配：
// - NetSender::NET_UDP_TX_LANES / NetReceiver::NET_UDP_RX_LANES (= NET_UDP_LANES) 
// - 端口区间 5000~5007、routeBlock %8
// - detectGapsInBatch 的 NORMAL_SPACING = (8-1)*32 = 224
//    (V3.1 守卫公式已参数化，新间距自动正确) 
// 连带调整 (本批一起落，见各自修改点) ：
// - 接收端 rcvbuf 64MB×4 → 32MB×8 (总量不变 256MB；每流到达率减半后
//   32MB 的时间深度反而翻倍) 
// - NetSender::ReservedCores 与 MainReceiver 预留循环的硬编码 4
//   改为按常量派生 (否则新流线程静默浮动) 
// - 双端核域重划 (TX 14 / RX 17 槽，core 0 留白；
//   32 逻辑核装不下全绑 → 热绑冷浮，见两个 main 的 [D1-5] 注释) 
static constexpr int NET_UDP_LANES = 8;
static_assert(NET_UDP_LANES >= 1 && NET_UDP_LANES <= 64, "NET_UDP_LANES must be in [1, 64]");
// [BATCH-POP] encodeDispatch 一次 pop 的上限 (原 netsender.cxx 局部常量 BATCH_POP 退休) 。
// 64 ≈ 500k 下两块的量；与 input_queue_ 容量 8192、ENCODE_QUEUE_HIGH_WATERMARK 一起调。
// 栈上 batch[] = 该值 × sizeof(SenderDataItem)。
static constexpr int SENDER_PROCESSOR_BATCH = 64;
// =============================== 层级策略 ===================================
//   默认 4 级 (生产环境) 
//   定义 ENABLE_6_TIER 宏切换为 6 级 (极端情况) 
class TierPolicy {
public:
#ifdef ENABLE_6_TIER
    static constexpr size_t COUNT = 6;
    static constexpr size_t tier_capacity(size_t idx) {
        return (idx == 0) ? 256      :   // L0: 极速档
               (idx == 1) ? 1024     :   // L1: 快速档
               (idx == 2) ? 8192     :   // L2: 正常档
               (idx == 3) ? 65536    :   // L3: 慢速档
               (idx == 4) ? 524288   :   // L4: 备用档
               (idx == 5) ? 4194304  :   // L5: 终极档
               0;
    }
#else
    static constexpr size_t COUNT = 4;
    static constexpr size_t tier_capacity(size_t idx) {
        return (idx == 0) ? 256      :   // L0: 极速档
               (idx == 1) ? 4096     :   // L1: 正常档
               (idx == 2) ? 65536    :   // L2: 慢速档
               (idx == 3) ? 1048576  :   // L3: 救援档
               0;
    }
#endif

    static constexpr size_t max_capacity() {
        return tier_capacity(COUNT - 1);
    }
    // 编译期展开的层级选择器 (O(COUNT)) 
    static inline size_t select_tier(uint64_t lag) {
        if (lag <= tier_capacity(0)) return 0;
        if (lag <= tier_capacity(1)) return 1;
        if (lag <= tier_capacity(2)) return 2;
        if (lag <= tier_capacity(3)) return 3;
#ifdef ENABLE_6_TIER
        if (lag <= tier_capacity(4)) return 4;
        if (lag <= tier_capacity(5)) return 5;
#endif
        return COUNT;   // 超出最大容量
    }
};
// ======================= 组播出口强制 loopback (编译期调试开关) =======================
// 用途：WSL2/同节点回环测试时，组播经虚拟交换机路径丢包严重，
// 强制出口与成员加入都走 lo (纯内核内存路径) 。
// 真实部署【必须为 0】：真实场景组播需经物理网卡到达其他节点，
// 走 lo 会导致远端订阅者收不到任何数据。
//
// 测试时编译：make CXXFLAGS+=-DMCAST_FORCE_LO=1    (或在 makefile 里临时改) 
// 默认：0 (关闭，行为与改造前完全一致) 
#ifndef MCAST_FORCE_LO
#define MCAST_FORCE_LO 0
#endif

static constexpr bool MCAST_FORCE_LO_ENABLED = (MCAST_FORCE_LO != 0);
// =============================== 统一日志配置 ===============================
// 所有测试程序 (receiver、sender、standalone) 共用此配置
//
// 模块名来源 (Logger::process_msg 的两条解析路径) ：
//   1. parse_class_name(__PRETTY_FUNCTION__) → 类名，保留原始大小写
//   2. get_short_filename(__FILE__)         → 短文件名，保留原始大小写
//
// 列表必须与代码实际打日志的模块一一对应，避免：
//   - 模块未配置 → 回退到全局 default_level_，无法单独调节
//   - 大小写不一致 → 同文件日志走两条路径 (如 NetSender / netsender) 
inline void configure_logging() {
    log_set_default_level(LogLevel::INFO);

    log_set_levels({
        // ---------- 主程序：周期状态统计 ----------
        {"MainSender",          LogLevel::INFO},
        {"MainReceiver",        LogLevel::INFO},

        // ---------- 发送端管线 ----------
        {"Publisher",           LogLevel::INFO},
        {"DataFetcher",         LogLevel::INFO},
        {"NetSender",           LogLevel::INFO},

        // ---------- 接收端网络层 ----------
        {"NetReceiver",         LogLevel::INFO},

        // ---------- Broker + 存储 ----------
        {"Broker",              LogLevel::INFO},
        {"WAL",                 LogLevel::INFO},
        {"MultiTierRingBuffer", LogLevel::WARN},

        // ---------- FEC ----------
        {"FECBlockManager",     LogLevel::INFO},
        {"FECBlockState",       LogLevel::WARN},

        // ---------- 协调器 ----------
        {"RootCoordinator",     LogLevel::WARN},
        {"ShardContext",        LogLevel::WARN},
        {"TierManager",         LogLevel::WARN},

        // ---------- 消费者 ----------
        {"AdaptiveSubscriber",  LogLevel::WARN},
        {"ReliableConsumer",    LogLevel::WARN},
        {"ReorderBuffer",       LogLevel::WARN},

        // ---------- 工具 ----------
        {"CorePlanner",         LogLevel::INFO},
        {"Probe",               LogLevel::WARN},
        {"Statistics",          LogLevel::INFO},
    });
}
// ============================================================
//  [CODEC] 编解码层：三个独立开关
//
//  1) SERIALIZE_ENABLE (编译期) —— 结构体 ↔ TLV 字节
//       0 = 不序列化 (当前状态，业务自己管字节) 
//       1 = 走 TLV (★尚未接入，见下方 #error) 
//       ★ 改这个 = 改消息语义，两端必须一致
//
//  2) ZSTD_ENABLE (编译期) —— 编入 zstd、具备解压能力
//       0 = 整层不参与：不编 zstd、不要头文件路径、线格式 = 裸字节
//       1 = 具备探测/解压能力，线格式上"可能是帧"
//       ★ 改这个 = 改线格式能力，所有接收端必须先开
//
//  3) CODEC_COMPRESS (运行期) —— 发送端压不压
//       默认值 CODEC_COMPRESS_DEFAULT，可被环境变量 CODEC_COMPRESS=0/1 覆盖
//       ★ 只影响发送端，接收端自适应，可逐节点灰度
//       ★ 必须 ZSTD_ENABLE=1
//
//  上线顺序：先让所有接收端 ZSTD_ENABLE=1 → 再逐节点开 CODEC_COMPRESS
// ============================================================
#ifndef SERIALIZE_ENABLE
  #define SERIALIZE_ENABLE 0
#endif

#ifndef ZSTD_ENABLE
  #define ZSTD_ENABLE 0
#endif

#define CODEC_COMPRESS_DEFAULT 1
#define CODEC_LEVEL            3
#define CODEC_DICT_PATH        nullptr      // 例："dict/zstd_dict.bin"
#define CODEC_DICT_ID          0u           // 字典的 dictID；0 = 不校验
// 解压后长度硬上限 = 业务单条上限。解压结果不可能比原始消息更大，
// 所以这里不能用比 MAX_MSG_BYTES 更宽的值，否则等于给伪造帧头开 OOM 口子。
#define CODEC_MAX_DECODED_BYTES (MAX_MSG_BYTES + 0u)
// ---- 非法组合归一化：没有压缩能力时，压缩策略一律归零 ----
// ZSTD_ENABLE=0 时整层是空实现，但如果这里留着 1，
// 日志、诊断、日后新增的判断都可能读到"要压缩"的错觉。
// 直接改掉，保证任何代码路径都读不到 1。
#if !ZSTD_ENABLE
  #undef  CODEC_COMPRESS_DEFAULT
  #define CODEC_COMPRESS_DEFAULT 0
#endif
// ---- 编译期约束 ----
// 注意：这里故意不加
//   #if CODEC_COMPRESS_DEFAULT && !ZSTD_ENABLE
//     #error ...
//   #endif
// 归一化块 (上面) + 启动 reportConfig() 告警已经把这个组合处理干净了。

// 序列化：消息体先编码成 TLV，再进 Broker。
//   - 线格式变化 (不再有裸字节) ，收发两端必须同时为 1；
//   - 与 ZSTD_ENABLE 无关，可以"只序列化不压缩"；
//   - 打开后，回调里的 data 指向业务结构体而不是字节流 (见 ConsumerBase::Callbacks::on_decode) 。
// 保持默认 0，★2~★6 全部落地后再翻 1。