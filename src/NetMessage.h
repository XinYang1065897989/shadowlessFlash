// NetMessage.h
#pragma once

#include <cstddef>   // offsetof
#include <cstdint>
#include <functional>
#include "PlatformUtil.h"
// [B-RETRANS-4] 派生 RETRANS_REQ_SLICE_CAP 需要 MAX_MSG_SIZE (payload 上界) 
#include "GlobalConfig.h"

// ============================== 消息视图 ====================================
struct MessageView {
    uint64_t    seq;      // 全局序号
    const void* data;     // 指向 payload 的指针，不拥有数据
    uint32_t    len;      // payload 长度
    uint8_t     fragState;  // [B-2] 分片状态 (SINGLE/FIRST/MIDDLE/LAST/UNKNOWN) 
};

// 第二个参数 true 表示这是重传补发的消息 (乱序到达) 
typedef std::function<void(const MessageView&, bool /*replay*/)> MessageHandler;

enum SlowConsumerPolicy {
    POLICY_DROP_AND_RETRANSMIT,   // 跳过缺口 + WAL 异步补发 (默认，实时优先) 
    POLICY_DETACH,                // 摘除慢消费者并告警
    POLICY_BLOCK_PUBLISHER        // 阻塞发送端直到追上 (可靠优先，牺牲实时) 
};

// ============================== UDP 包协议 ==================================
#pragma pack(push, 1)
struct UDPPacket {
    uint64_t seq;      // 全局序号
    uint32_t len;      // payload 长度
    uint32_t crc;      // payload CRC32
    // payload 紧跟其后
};
#pragma pack(pop)

// ============================== TCP 重传协议 ================================
// [MODIFIED] TCP 重传改为多区间请求 + 批量响应。
// 旧单区间请求 (TCP_RETRANSMIT_REQ/DATA/END) 全部废弃。
// 最多 RETRANS_PROTO_MAX_RANGES 个区间 (见下) ，一次响应携带 N 条 (seq, len, payload)。
enum TCPMsgType : uint8_t {
    TCP_RETRANSMIT_REQ_MULTI = 1,   // 多区间请求
    TCP_RETRANSMIT_BATCH     = 2,   // 批量响应
    TCP_HEARTBEAT            = 3,   // [ADD]
};

#pragma pack(push, 1)

// ============================================================
// [PROTO-CAP] TCP 重传响应的物理上限 (单点定义，收发两端同源) 。
// 这是线路协议约束：发送端按它截断构造响应 (超出部分以
// resume_seq 续请) ，接收端按它做响应头合法性校验
//  (count 上界 = CAP / sizeof(item)) 。两端引用同一常量，
// 任何一端单独修改都会在编译期对不上语义，而不是运行期互踢。
// 历史教训：旧值 128KB 时派生上界 ~512 条，发送端升 1MB 后
// 接收端魔数 (MAX_RANGES*32) 没跟上，合法响应被 RECV_BAD_COUNT
// 拒收 → RST 风暴 (2813 次重连) 。
// ============================================================
static constexpr size_t TCP_RETRANS_RESP_MAX = 4 * 1024 * 1024;

// ★ Step 6: REQ 头扩展。
//   sizeof 从 5 → 29 字节。收发两端必须同时更新。
//   新增字段用于接收端 → 发送端上报 skip 统计。
struct TCPRetransmitReqHeader {
    uint8_t  type;                  // TCP_RETRANSMIT_REQ_MULTI
    uint16_t range_count;           // 1 ~ RETRANS_PROTO_MAX_RANGES
    uint16_t reserved;
    // ★ Step 6: skip 上报 (delta 语义，幂等) 
    uint64_t skipped_msgs_delta;    // 自上次 REQ 以来新增的跳过消息数
    uint64_t last_skip_min;         // 最近一次跳过区间的起点 (0 = 无) 
    uint64_t last_skip_max;         // 最近一次跳过区间的终点
};

static_assert(sizeof(TCPRetransmitReqHeader)   == 29, "REQ 头变更需收发两端同步");

struct TCPRetransmitRange {
    uint64_t begin;         // 闭区间
    uint64_t end;           // 开区间
};

// ============================================================
// [F6-1] 响应头扩展：新增 resume_seq / hole_count
//
//   原问题：
//     1) 发送端超过 TCP_RETRANS_RESP_MAX(128KB) 就 break，剩余区间不告知；
//     2) WAL 里查不到该 seq 时静默 continue；
//     3) 接收端发请求前已把区间从 rq_map_ 摘除，只有 connect/send
//        失败才回灌 —— 截断与 hole 都会导致区间永久丢失，
//        只能等下一次 gap 重新发现 (而那次代价是 1s 停滞) 。
//
//   resume_seq (exclusive) ：seq < resume_seq 的请求都已处理完
//      (发出或判定不可服务) 。接收端据此把 [resume_seq, total_end)
//     重新入队即可 —— 请求区间升序，所以不需要逐区间 ACK。
//   hole_count + 尾部 uint64_t[hole_count]：本次判定"WAL 已无此 seq"
//     的序号。接收端立刻 markEmpty + recordSkip，把"补不上"显式化。
//
//   布局：[header][items...][holes...]
//   收发两端必须同时更新 (本头文件长度变了：17 → 25 字节) 。
// ============================================================
static constexpr uint16_t RETRANS_MAX_HOLE = 64;
// ============================================================
// [PROTO-RANGES] 请求区间数协议上限 —— 单点真源 (两侧联动) 
// 原委：发送端 NetSender::RETRANS_MAX_RANGES 与接收端
// retransmitSenderLoop 的 MAX_RANGES 原是两侧各自手拍的 16，靠注释对齐
// (隐式耦合) ：接收端 range_count 超过发送端上限 → 发送端判 malformed
// 直接断连。与 [B-RETRANS-4] 治的是同一种病。
// 原理：这是线路协议约束 (TCPRetransmitReqHeader.range_count 的合法
// 上界) ，归 NetMessage.h 所有；两侧引用同一常量——改此处一处自动生效。
// ============================================================
static constexpr uint16_t RETRANS_PROTO_MAX_RANGES = 16;
static_assert(RETRANS_PROTO_MAX_RANGES >= 1 && RETRANS_PROTO_MAX_RANGES <= 0xFFFF,
              "range_count 字段为 uint16_t");

#pragma pack(push, 1)
struct TCPRetransmitBatchHeader {
    uint8_t  type;              // TCP_RETRANSMIT_BATCH
    uint16_t count;             // item 个数
    uint16_t hole_count;        // [F6-1] 尾部 hole 序号个数，0 ~ RETRANS_MAX_HOLE
    uint32_t total_payload;     // 后续 payload 字节数 (校验用) 
    uint64_t max_sent_seq;      // 发送端最新 seq (原 max_sent_seq) 
    uint64_t resume_seq;        // [F6-1] 下一个应从该 seq 继续请求 (exclusive) 
};
#pragma pack(pop)

static_assert(sizeof(TCPRetransmitBatchHeader) == 25, "BATCH 头变更需收发两端同步");

// [F7] 重传批次条目：pack(1) 下 11 字节，线格式为变长记录：
//   [item 11B][payload len B]
// 每条比自然对齐布局省 5 字节尾部 pad，且线上无 padding 字节，
// 不存在"pad 内容不确定"问题。本结构依赖 pack(1)，offset 断言
// 防止将来有人调整字段顺序/宽度导致 payload 起点错位。
struct TCPRetransmitBatchItem {
    uint64_t seq;        // offset 0
    uint16_t len;        // offset 8，payload 紧跟其后，长度 = len
    uint8_t  fragState;  // offset 10，[D] 分片状态 (0..4 / 0xFF) 
};
static_assert(sizeof(TCPRetransmitBatchItem) == 11,
              "item 线格式为 11B + payload；若要改布局，收发两端同步更新");
static_assert(offsetof(TCPRetransmitBatchItem, seq)       == 0  &&
              offsetof(TCPRetransmitBatchItem, len)       == 8  &&
              offsetof(TCPRetransmitBatchItem, fragState) == 10,
              "字段 offset 变化会错位 payload");

// ============================================================
// [B-RETRANS-4] 单次请求切片上界 —— 两宏联动，单点真源
// 原委：接收端请求切片与发送端响应字节上限必须满足
// "一次请求 ≈ 一次完整响应"：切片响应字节超过 RESP_MAX 时，
// 发送端截断 + resume 回队——[C1] 消灭的"请求-截断-回队"空转复活。
// 两处独立手改必然失配 (上一批的 8192 就是手拍值：
// RESP_MAX 若回调 1MB 它就错，且编译期毫无声张) 。
// 原理：单条消息的响应字节成本上界 = 条目头 11B + payload
// (len ≤ MAX_MSG_SIZE) ；按上界除得条数，任何消息构成下都不截断。
// 预留 1KB 覆盖响应头(25B) + hole 列表(≤512B)。
// 下限钳制：响应头 count 字段是 uint16，派生值不得超过 65535。
// ★ 联动语义：只改 TCP_RETRANS_RESP_MAX 一处，本值自动跟随；
//   接收端 netreceiver.cxx 的 REQ_SLICE_CAP 与 RESP_BUF_SIZE
//   均由本族派生——三处同源，永不失配。
// ============================================================
static constexpr uint64_t RETRANS_REQ_SLICE_CAP_RAW =
    (static_cast<uint64_t>(TCP_RETRANS_RESP_MAX) - 1024) /
    (sizeof(TCPRetransmitBatchItem) + MAX_MSG_SIZE);
static constexpr uint64_t RETRANS_REQ_SLICE_CAP =
    (RETRANS_REQ_SLICE_CAP_RAW > 65535) ? 65535 : RETRANS_REQ_SLICE_CAP_RAW;

// [ADD] 心跳：发送端 → 接收端
//
// ★ Step 2: 新增 min_available_seq。
//   语义：发送端 WAL 里最早还能重传的 seq。
//   接收端据此判断重传请求是否可能成功。
//
//   ★ 结构变更：sizeof 从 20 → 28 字节。
//     收发两端必须同时更新，否则会读错后续字节。
struct TCPHeartbeat {
    uint8_t  type;                  // TCP_HEARTBEAT
    uint8_t  reserved[3];
    uint64_t max_sent_seq;          // 发送端最新 seq
    uint64_t min_available_seq;     // ★ 新增：WAL 里最早可重传的 seq
    uint64_t timestamp_us;
};
#pragma pack(pop)

static_assert(sizeof(TCPHeartbeat) == 28, "心跳变更需收发两端同步");