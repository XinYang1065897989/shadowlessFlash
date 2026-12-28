// FECCommon.h
#pragma once

#include <sys/socket.h>
#include <sys/uio.h>
#include <cstdint>
#include <array>
#include <chrono>
#include <atomic>
#include <cstring>
#include <vector>
#include <mutex>
#include <memory>      // [F2-0] unique_ptr
#include <unordered_map>
#include <functional>
#include "Logger.h"
#include "FECConfig.h"

// ============================================================
// 1. 网络协议头
// ============================================================
#pragma pack(push, 1)
// ============================================================
// PacketHeader v3 (32 字节，无填充) 
//
//   相对 v2 的两处替换：
//     uint16_t len            → uint8_t lastFragLen    (省 1B，只在末片有意义；0 表示 SYMBOL_SIZE) 
//     uint8_t  reserved[4]    → uint32_t endMask       (字节数不变，语义从"保留"变"块内末片位图") 
//   新增 uint8_t fragState     (占用 len 省下的那 1 字节) 
//
//   字段顺序是刻意排的：8+8+2+2+1+1+1+1+4+4 = 32，所有 2/4 字节字段都落在自然对齐位置，
//   任何一处换序都会引入 padding，sizeof 直接变 36 —— 所以不要"顺手整理"这个结构。
//   对齐到 32/64 的四条好处:
//   1.Cacheline 边界对齐 → 减少跨行访问
//      一个未对齐的 mmsghdr 可能横跨两个 cacheline
//      内核（__sys_sendmmsg）遍历 msgvec 时，每个元素要触碰两条缓存行
//      L1 miss 概率翻倍。对齐后一个元素 = 一条缓存行，内核逐元素处理时
//      是干净的顺序流式访问，硬件预取器工作效率最高。
//   2.避免伪共享（False Sharing）——多车道场景的最大收益
//      如果批量结构跨车道共享（或相邻车道的数据落在同一 cacheline）
//      不同 worker 各自写自己的 count/msgs[i]，却因同处一条缓存行
//      而反复互踢缓存（MESI 协议下的 cache line ping-pong）
//      N 个发送线程 = N 个物理核各写各的, 对齐后核间零伪共享
//      N 个并发收发时通常是最大的性能差异来源（实测可差 20–50%）
//   3.SIMD 友好（间接收益）
//      虽然 sendmmsg 本身不走 SIMD，但构造 batch 的代码走
//      批量填 iovec.len（如固定 MTU 大小）可用 AVX 一次写 4 个
//      count 累加、batch 满判断等热点循环，对齐的数据让编译器敢自动向量化
//      对齐到 32B（AVX 一步）是 SIMD 的下限；64B 则同时覆盖 cacheline 和 AVX-512。
//   4.NUMA 本地性（多 socket 服务器）
//      N 个发送端通常绑核到不同 NUMA 节点。
//      每条 lane 的 batch 结构在对齐基础上再按 worker 的 NUMA 节点分配（numa_alloc_onnode）
//      配合 cacheline 对齐，确保 worker 触碰的 batch 数据永远在本节点内存里，跨节点访问延迟差 1.5–2 倍
//   endMask 位序：符号 i (块内位置 i，0 ~ ACTUAL_N-1) 对应
//   (endMask >> i) & 1，1 表示"该符号是它所属消息的末片"。
//   本阶段 (B-1) 每条消息 1 片，故数据的 bit 全为 1，filler 的 bit 为 0。
// ============================================================
struct PacketHeader {
    uint64_t minSeq;         // 0   块起点 seq，同时是块的唯一标识
    uint64_t maxSeq;         // 8   块终点 seq
    uint16_t packetIndex;    // 16  块内位置 0 ~ ACTUAL_N-1
    uint16_t flags;          // 18  data/redundant/filler/profileId，见下方位定义
    uint8_t  fragState;      // 20  FragStateEnum (GlobalConfig.h) 
    uint8_t  lastFragLen;    // 21  末片有效字节数，0 表示 SYMBOL_SIZE；非末片填 0
    uint8_t  version;        // 22  协议版本
    uint8_t  flushReason;    // 23  块发送原因
    uint32_t crc;            // 24  payload CRC32 (覆盖有效长度，与今天一致) 
    uint32_t endMask;        // 28  块内末片位图
};
#pragma pack(pop)

static_assert(sizeof(PacketHeader) == 32,
              "[B-1] PacketHeader 必须恰好 32 字节：字段顺序被改动会引入 padding");

// [MTU] 单个 UDP 数据报 = PacketHeader + 符号载荷，必须整体装进一个链路 MTU。
//   超了会在 IP 层被切片：组播下"丢一个分片 = 丢整包 = FEC 少一个符号"，
//   而且分片被路由器重组失败的概率远高于单包，等于把 FEC 的输入随机打散。
//   这是编译期主守卫 (确定性) ；运行期 IP_MTU_DISCOVER=DO 是第二道 (见 NetSender) 。
static_assert(sizeof(PacketHeader) + FECConfig::SYMBOL_SIZE <= UDP_PAYLOAD_MAX,
              "[MTU] sizeof(PacketHeader) + SYMBOL_SIZE 超出单个 UDP 数据报预算 "
              "(NIC_MTU_BYTES - 28 - 32)；请调小 SYMBOL_BYTES");
// ---------- flags 位定义 ----------
// bit 0:       isRedundant
// bit 1:       isFiller
// bit 2-5:     profileId (4 bit)
// bit 6-15:    reserved
static constexpr uint16_t FLAG_REDUNDANT      = 0x0001;
static constexpr uint16_t FLAG_FILLER         = 0x0002;
static constexpr uint16_t FLAG_PROFILE_SHIFT  = 2;

inline uint16_t packFlags(bool isRedundant, bool isFiller, uint8_t profileId) {
    return (isRedundant ? FLAG_REDUNDANT : 0)
         | (isFiller    ? FLAG_FILLER    : 0)
         | ((static_cast<uint16_t>(profileId) & 0xF) << FLAG_PROFILE_SHIFT);
}
inline bool     flagIsRedundant(uint16_t f) { return (f & FLAG_REDUNDANT) != 0; }
inline bool     flagIsFiller   (uint16_t f) { return (f & FLAG_FILLER)    != 0; }
inline uint8_t  flagProfileId  (uint16_t f) {
    return static_cast<uint8_t>((f >> FLAG_PROFILE_SHIFT) & 0xF);
}
// ---------- flushReason 取值 ----------
enum FlushReason : uint8_t {
    FLUSH_FULL    = 0,   // k == K 满块, 正常状态
    FLUSH_TIMEOUT = 1,   // 攒块超时
    FLUSH_EOF     = 2,   // 退出前强制发送
    FLUSH_GAP     = 3,   // [FIX-2] 块内 seq 不连续，主动切块 (DataFetcher 空洞) 
};
// [B-1] v3：包头换版 (len → lastFragLen，reserved → endMask，加 fragState) 。
//   仍与 profile 绑定 (旧逻辑是 1+profile，这里整体平移 1) ，
//   保证"旧端收到新包"一定在 version 校验处被拒，而不是被当成畸形包静默丢弃。
static constexpr uint8_t PROTOCOL_VERSION =
        static_cast<uint8_t>(2 + FEC_PROFILE_ID);
// ============================================================
// 2. 发送端 FEC 块
// ============================================================
class FECBlock {
public:
    uint16_t blockId;                              // 发送端内部计数器 (仅用于日志) 
                                                   // 接收端用 minSeq 作为块唯一标识
    uint8_t  k;                                    // 已收集的数据包数
    uint8_t  profileId;                            // 使用的方案 ID
    uint8_t  flushReason;                          // 块发送原因
    uint64_t dataSeqs[FECConfig::MAX_DATA_K];      // 数据包的 seq
    uint32_t dataLens[FECConfig::MAX_DATA_K];      // 数据包的长度
    uint8_t  fragStates[FECConfig::MAX_DATA_K];    // [B-2] 每片的分片状态 (与 dataSeqs 一一对应) 
    // 编码线程算出的校验符号直接写进 buffer 的冗余区，
    // 不另开缓冲, 省一次 memcpy, 对应 FECBlockEncoderLoop
    // [SIMD] 64 字节对齐，让 gf256_encode_accum_row 中的
    //   _mm_load_si128 / _mm_store_si128 走对齐路径 (性能更好) 
    alignas(64) uint8_t buffer[FECConfig::BLOCK_BUFFER_SIZE];
    // block 的创建时间, 用于判断是否超时
    std::chrono::steady_clock::time_point startTime;
    // 构造函数
    FECBlock(uint16_t id, 
             uint8_t pid = FECConfig::currentProfile)
        : blockId(id), 
          k(0), 
          profileId(pid),
          flushReason(FlushReason::FLUSH_FULL),
          startTime(std::chrono::steady_clock::now()) {
        // ============================================================
        // [Q1-DEL] 原 4 条 memset 已删 (buffer 10240B + dataSeqs 256B
        //          + dataLens 128B + fragStates 32B ≈ 10.6KB/块) 。
        //
        // 改动原委：500k msg/s → 15.6k 块/s，仅清零就产生 ~166MB/s 纯内存
        //   写流量 (~0.7µs/块，约 1% 单核) ，且每次踩新内存都在践踏缓存。
        //
        // 改动原理 (为什么敢删——逐读者审计结论) ：
        //   1) "符号尾部为零"这条代数不变式的真正执法点在 ring 层：
        //      writeAtSafe (发送) /writeAt (接收) 都对 [len, MAX_MSG_SIZE)
        //      尾部 memset 补零，解码器经 getPayloadPtr 读到的整符号尾部
        //      永远干净——与块缓冲区里这几个字节是什么值无关；
        //   2) 编码器 gf256_encode_accum_row 只累计 [0, len_j)：块缓冲尾部
        //      不参与 parity，是垃圾也无害；
        //   3) UDPSwiftTXLane 数据包 iov_len = dataLens[idx]：尾部从不上线；
        //   4) 冗余区 [DATA_K*SYMBOL, 末尾) 在 encoderLoop 每块开头
        //      memset(parity_acc, 0, ...) —— 构造函数清它纯属重复劳动；
        //   5) 元数据数组全代码只读下标 < k 的槽位：dataSeqs[k-1] 有
        //      k≥K_MIN 守卫；validCount 统计被 isFillerMask 挡住；UDPSwiftTXLane
        //      的 endMask/fragStates 循环以 k 为界。
        //
        // ⚠ 四条纪律 (本注释即契约，破任何一条必须恢复清零) ：
        //   a) 编码器保持按 len_j 截断，不得读满 256B；
        //   b) 数据包保持只发 len 字节；
        //   c) ring 层的尾部补零 (writeAtSafe/writeAt) 不得移除；
        //   d) 新增任何 buffer/元数据读者前，先确认该区域是否已写入。
        // ============================================================

        // std::memset(buffer, 0, sizeof(buffer));
        // std::memset(dataSeqs, 0, sizeof(dataSeqs));
        // std::memset(dataLens, 0, sizeof(dataLens));
        // std::memset(fragStates, 0, sizeof(fragStates));
    }
    // 读 block 最大荷载能力
    inline int maxK() const { return FECConfig::DATA_K; }
    // 判断是否满 block
    inline bool isFull() const { return k >= FECConfig::DATA_K; }
    // 判断 block 是否超时
    inline bool isTimeout() const {
        auto elapsed = 
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - startTime
            ).count();
        return elapsed > FECConfig::MAX_WAIT_US;
    }
    // 判断是否满足发送条件
    inline bool canSend() const {
        // block 已满|已超时且满足最小荷载
        return isFull() || (isTimeout() && k >= FECConfig::K_MIN);
    }
};

// ============================================================
// 3. 接收端 FEC 块状态
// ============================================================
class FECBlockState {
public:
    enum State : uint8_t {
        Accumulating = 0,   // [接收端]收集中, 包从UDP组播陆续到达
        READY        = 1,   // [接收端]已就绪, 可以开始解码
        DECODING     = 2,   // [接收端]已交给解码线程, RS 运算中
        COMPLETE     = 3,   // [接收端]解码完毕, 待提交
        RETRY        = 4,   // [接收端]缺口等不来, 向发送端求援中
        DEAD         = 5,   // [接收端]救不活了, 走善后
    };

    // [ADD] Step 4: 死信原因，便于诊断。
    enum DeadReason : uint32_t {
        DEAD_RETRY_EXHAUSTED  = 0x01,   // 重试次数耗尽
        DEAD_RETRY_TIMEOUT    = 0x02,   // 重试超时
        DEAD_LIFETIME_TIMEOUT = 0x03,   // 生命周期超时
        DEAD_BEYOND_WAL       = 0x04,   // 超出 WAL 窗口 (Step 3 新增) 
    };

    uint64_t blockId;                             // 现在等于本块的 minSeq
    uint8_t  profileId;
    uint8_t  expectedK;
    uint8_t  expectedM;
    uint8_t  expectedN;
    uint8_t  receivedDataCount;                   // block 内已经收到的数据包数量
    uint8_t  receivedRedundantCount;              // block 内已经收到的冗余包数量
    uint8_t  receivedMask[FECConfig::BATCH_SIZE]; // block 内第 i 个位置是否收到

    uint64_t minSeq;
    uint64_t maxSeq;
    uint32_t dataLens[FECConfig::MAX_DATA_K];
    uint8_t  fragStates[FECConfig::MAX_DATA_K];   // [B-2]
    // [RECOVER-FRAGSTATE] 块级分片元数据 (随首包头学得；全块包头同值) 
    uint32_t endMask = 0;      // 本块 32 个数据位哪些是消息末片 (与包头 endMask 同义) 
    uint16_t lastFragLen = 0;   // 末片有效长度 (0 = 满符号 SYMBOL_SIZE) 
    // firstSeen 保留原义 (首次观测时间，可能被重置) 
    // created_at 是块的出生时刻，永不重置
    //   - isTimeout()        基于 firstSeen
    //   - isLifetimeTimeout() 基于 created_at
    std::chrono::steady_clock::time_point firstSeen;  // 首次观测, 可能被重置
    std::chrono::steady_clock::time_point created_at; // 创建时刻, 永不重置

    State    state;
    uint8_t  retryCount;
    uint64_t lastRetryTimeUs;
    uint32_t deadReason;
    // [P1-3] DEAD 时刻：markDeadOnlyLocked 时设置，用于 grace 期计时
    //    (isLifetimeTimeout 基于 created_at，即块出生时间，不是 DEAD 时刻) 
    std::chrono::steady_clock::time_point dead_at;    // 进入 DEAD 的时刻

    // [SYN-1] 原尾注"第 i 个位置是否收到"是从 receivedMask 复制来的错注。
    // [Q2-R1] 后本字段的语义：第 i 位是否为"结构性 filler"——
    // 学到 minSeq/maxSeq 的那一刻按 [actualK(), expectedK) 一次性预置，
    // 与 filler 包到没到无关。丢失的 filler 也是结构零，不是擦除。
    bool isFillerMask[FECConfig::BATCH_SIZE];
    // [Q2-W0] "范围已学 + filler 掩码已预置"的显式标志。
    // 真值 ⟺ 本块的 minSeq/maxSeq 可信 (由 processBatchGroup 首个分组
    // 在分片锁内写入，之后只读) 。
    // 取代三处 (0,0) 哨兵猜测：getBlockSeqRange / getMissingDataSeqRanges /
    // checkTimeouts 的 seq_known (见 FECBlockManager.cxx [Q2-W2/W3/W4]) 。
    // 顺带修正一个边界：真实块 [0,0] (第一块恰好只有 1 条消息，且
    // K_MIN=1 时才可能出现) 过去会被哨兵误判为"未学到范围"——
    // 永远无法重传、直接等 DEAD。标志判断对它完全正确。
    bool filler_premarked;

    FECBlockState() : FECBlockState(0, FECConfig::currentProfile) {}

    FECBlockState(uint64_t id, uint8_t pid = FECConfig::currentProfile)
        : blockId(id), 
          profileId(pid),
          minSeq(0), 
          maxSeq(0),
          state(Accumulating),
          retryCount(0), 
          lastRetryTimeUs(0), 
          deadReason(0),
          filler_premarked(false) {
        expectedK = FECConfig::DATA_K;
        expectedM = FECConfig::REDUNDANT_M;
        expectedN = expectedK + expectedM;
        if (expectedN > FECConfig::ACTUAL_N) {
            LOG_ERROR("expectedN %d exceeds ACTUAL_N %d",
                      expectedN, FECConfig::ACTUAL_N);
            expectedN = FECConfig::ACTUAL_N;
        }
        receivedDataCount = 0;
        receivedRedundantCount = 0;
        std::memset(receivedMask, 0, sizeof(receivedMask));
        std::memset(dataLens, 0, sizeof(dataLens));
        std::memset(isFillerMask, 0, sizeof(isFillerMask));

        firstSeen = std::chrono::steady_clock::now();
        created_at = firstSeen;
        dead_at = firstSeen;   // [P1-3] 默认初始化 (未进 DEAD 时不用) 
    }

    // 基于 created_at 的"生命周期超时"
    inline bool isLifetimeTimeout(uint64_t timeoutUs) const {
        auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - created_at).count();
        return static_cast<uint64_t>(elapsed) > timeoutUs;
    }

    // ━━━ [Q2-R7a] 新增 ━━━
    // 块的真实数据条数：maxSeq - minSeq + 1。
    // 尾部块 (FLUSH_TIMEOUT / FLUSH_EOF / FLUSH_GAP 产生的块) 可以 < expectedK。
    // minSeq/maxSeq 在首个包到达时从包头学到——所以 filler 位置集合
    // [actualK(), expectedK) 在那一刻就已确定，这是本轮改革的基石：
    // filler 是"结构零"，按构造已知，与包到没到无关。
    inline int actualK() const { return (maxSeq >= minSeq) ? static_cast<int>(maxSeq - minSeq + 1) : 0; }

    // ━━━ [Q2-R7b] isComplete：循环版 → O(1) ━━━
    // 语义不变：全部真实数据 (非 filler) 位置已收到。
    // 前提是新簿记口径：receivedDataCount 只计真实数据包 ([Q2-R2]) 。
    // actualK()=1，判假；两调用方均在分片锁内先学范围，0/0 态外部不可观测
    // 与旧实现行为一致 (两个调用方 processBatchGroup/inject 都在分片锁内先学范围再判定，0/0 态外部不可观测) 。
    inline bool isComplete() const { return receivedDataCount == actualK(); }

    // bool isComplete() const {
    //     int real_received = 0;
    //     for (int i = 0; i < expectedK; ++i) {
    //         if (!isFillerMask[i] && receivedMask[i]) real_received++;
    //     }
    //     int actualK = (maxSeq >= minSeq)
    //                 ? static_cast<int>(maxSeq - minSeq + 1) : 0;
    //     return real_received == actualK;
    // }

    // ━━━ [Q2-R7c] isRecoverable：循环版 → O(1) + 语义修正 ━━━
    //
    // 旧实现的缺陷：totalMissing 数的是 "!isFillerMask[i] && !receivedMask[i]"，
    //   而 isFillerMask 只在 filler 包"到达"时置位——于是丢失的 filler 被当成
    //   数据擦除，挤占 M 预算。尾部块 actualK=5，丢 1 条数据 + 10 条 filler
    //   → totalMissing=11 > 8 → 误判不可恢复 → RETRY → 请求 filler seq
    //    (那是下一块的 seq 区间，WAL 多半是 hole) → 提前 DEAD，
    //   4 条 RS 明明救得回的消息陪葬。
    //
    // 代数事实：parity 从头到尾只按 j < actualK 累计——filler 位置是结构零，
    //   不是擦除，不需要恢复，不消耗 M 预算。真正的判据是：
    //     (actualK - receivedDataCount) + (expectedM - receivedRedundantCount)
    //         <= expectedM
    //   化简即下式。
    //
    // 与旧实现的行为差异：仅"尾部块 + filler 丢失"场景，新实现正确放行；
    //   整块 (actualK=expectedK，无 filler) 行为逐位一致。
    inline bool isRecoverable() const { return receivedDataCount + receivedRedundantCount >= actualK(); }

    // bool isRecoverable() const {
    //     int totalMissing = 0;
    //     for (int i = 0; i < expectedN; ++i) {
    //         if (!isFillerMask[i] && !receivedMask[i]) totalMissing++;
    //     }
    //     return totalMissing <= expectedM;
    // }

    // ━━━ [Q2-R7d] missingDataCount：一行修正 ━━━
    // 原：expectedK - receivedDataCount——旧口径下 filler 计入 receivedDataCount
    //   才"碰巧"可用，且丢失 filler 被算成缺失数据。新口径下必须跟 actualK 对齐。
    // 唯一调用点：decodeWorker 解码失败的 LOG_ERROR (诊断语义，顺势变准) 。
    inline int missingDataCount() const { return actualK() - receivedDataCount; }

    // inline int missingDataCount() const { return expectedK - receivedDataCount; }

    // ━━━ [Q2-R5] hasEnoughForDecode 整个删除 ━━━
    // 删除原委：
    //   1) 阈值 expectedK - expectedM (=24) 按整块设计。尾部块 actualK=5、
    //      收齐 5 数据 + 3 parity (缺 2 ≤ 8，可恢复) 时 totalReceived=8 < 24
    //      → 解码永远不被触发，块只能干等重传；
    //   2) 触发条件是 "hasEnough && isRecoverable"：整块下 isRecoverable
    //       (缺 ≤ 8) 严格紧于 hasEnough (缺 ≤ 16) ——后者永远不是有效闸门；
    //   3) 解码侧自有双保险：ShortRS::decode 在 avail_parity < 数据擦除数时
    //      返回 false；performDecode 亦复核 erasures > M || !isRecoverable()。
    // 三个调用点 (processBatchGroup / 两个 inject) 全部改为 isRecoverable()
    // 单独裁决，见 [Q2-R4]。
    // ⚠ 删除前先全工程 grep "hasEnoughForDecode"：本管理器内仅 3 处；若
    //   MainReceiver 诊断面板等处也引用，则改为保留方法体 + [DEPRECATED]
    //   注释，不要硬删。
    // inline bool hasEnoughForDecode() const { return totalReceived() >= expectedK - expectedM; }

    inline bool isTimeout(uint64_t timeoutUs) const {
        auto elapsed = 
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - firstSeen
            ).count();

        return static_cast<uint64_t>(elapsed) > timeoutUs;
    }

    // inline bool shouldBeDead() const {
    //     if (state == DEAD) return true;
    //     if (retryCount >= FECConfig::MAX_RETRY_COUNT) return true;
    //     if (isTimeout(FECConfig::DEAD_TIMEOUT_US)) return true;
    //     if (isTimeout(FECConfig::DEAD_TIMEOUT_US) && !isRecoverable()) return true;
    //     return false;
    // }

    // 返回 ShortRS 索引空间 [0, DATA_K) ∪ [DATA_K, DATA_K+M)
    std::vector<int> getErasures() const {
        std::vector<int> erasures;
        for (int i = 0; i < expectedK; ++i) {
            if (!isFillerMask[i] && !receivedMask[i]) {
                erasures.push_back(i);
            }
        }
        for (int j = 0; j < expectedM; ++j) {
            if (!receivedMask[expectedK + j]) {
                erasures.push_back(FECConfig::DATA_K + j);
            }
        }
        return erasures;
    }

    std::vector<int> getReceivedPositions() const {
        std::vector<int> positions;
        for (int i = 0; i < expectedN; ++i) {
            if (receivedMask[i]) positions.push_back(i);
        }
        return positions;
    }
    // ============================================================
    // [F2-1] 冗余符号私有缓冲
    //   原实现把 parity 写进 ring 的 minSeq+K .. minSeq+K+M-1 槽位，
    //   与下一块的数据槽完全重叠 (K=32 时首尾相接) 。改到块内。
    //
    //   用 unique_ptr 而非内联数组：checkTimeouts 每 1ms 遍历所有分片的
    //   所有块，内联 2KB 会让扫描工作集从 ~100KB 涨到 ~16MB 量级。
    //   指针化后只有解码路径触碰这块内存。
    // ============================================================
    std::unique_ptr<uint8_t[]> redundant_;

    inline void storeRedundant(int packetIndex, const void* data, uint32_t len) {
        const int j = packetIndex - static_cast<int>(expectedK);
        if (j < 0 || j >= static_cast<int>(expectedM)) return;
        if (!redundant_) {
            // [FEC-STATE-SIZE] 按当前 profile 的 M 分配 (8×256=2KB) ，不再按 profile 上限 (32×256=8KB) 。
            // 守卫已保证 j < expectedM = REDUNDANT_M，redundantSymbol(j) 同理；parity 包 len 恒为 SYMBOL_SIZE，
            // 读前已整段写满。每块省 6KB，[BLOCK-LEAK] 注释的"~2.5KB/块"由此变准确。
            redundant_.reset(new uint8_t[static_cast<size_t>(FECConfig::REDUNDANT_M) * FECConfig::SYMBOL_SIZE]);
        }
        const uint32_t n = (len > FECConfig::SYMBOL_SIZE)
                         ? static_cast<uint32_t>(FECConfig::SYMBOL_SIZE) : len;
        std::memcpy(redundant_.get() +
                        static_cast<size_t>(j) * FECConfig::SYMBOL_SIZE,
                    data, n);
    }

    inline uint8_t* redundantSymbol(int j) {
        if (!redundant_ || j < 0 || j >= static_cast<int>(expectedM)) return nullptr;
        return redundant_.get() + static_cast<size_t>(j) * FECConfig::SYMBOL_SIZE;
    }
};

// ============================================================
// DecodedBlockInfo —— decodeWorker → committer 的解码结果
//   - validCount 用于判空块、批次累积
//   - 结构体大小 32 字节，cache 友好
// ============================================================
struct DecodedBlockInfo {
    uint64_t blockId;      // 块 ID (= minSeq，仅日志用) 
    uint64_t minSeq;       // 块起点 seq
    uint64_t maxSeq;       // 块终点 seq
    int      validCount;   // 有效数据包数
    int      _padding;     // 对齐到 32 字节
};

static_assert(sizeof(DecodedBlockInfo) == 32, "DecodedBlockInfo must be 32 bytes");

// ============================================================
// [P0-A] 批量重传注入项
//
//   原委：原 retransmitSenderLoop 每收到一条 item 就调用一次
//   injectRetransmittedPacket，每次抢 shard.mutex。1MB 响应最多含 3900 条，
//   锁竞争 + 3900 次 shard.blocks.upper_bound 二分把响应处理时间
//   拉长到几十 ms，超过 FEC 块的生命线上限 (250ms) ，到达时块已 DEAD。
//
//   原理：把一批 item 作为注入单元，每次加锁处理一整批。调用方保证
//   同一批内 seq 升序 (按响应顺序自然升序) ，实现内用游标代替二分。
//
//   内存所有权：data 指向调用方 buffer，生命周期仅限本次调用
//    (injectRetransmittedPacketBatch 返回后调用方可复用) 。不做拷贝。
// ============================================================
struct RetransInjectItem {
    uint64_t       seq;
    const uint8_t* data;      // nullptr = 无 payload (len=0，hole 占位) 
    uint32_t       len;
    uint8_t        fragState;
};
// ============================================================
// 4. 批量传输缓冲区
// ============================================================
class UDPLaneBatch {
public:
    static constexpr size_t HEADER_SIZE = sizeof(PacketHeader);
    static constexpr size_t PAYLOAD_SIZE = FECConfig::SYMBOL_SIZE;
    // [P1-2a] 从 FECConfig::BATCH_SIZE 改为 FECConfig::UDP_RECV_BATCH_SIZE
    static constexpr size_t BATCH_SIZE = FECConfig::UDP_RECV_BATCH_SIZE;
    // 四个数组、不是 vector (存在内存分配问题)
    // 固定大小、零分配，放在对象里
    // 对象一次 new，之后每块只“重写内容”
    // 内存在声明时一次分配, 然后用 unique_ptr 钉住生命周期
    // 将性能优化做到极致
    // -----
    // 数组其实地址是缓存行(64B)的整倍数。
    // 效果：headers 里每个包头 32B，恰好两个一行，没有包头跨行
    // payloads 每个载荷 256B = 4 整行
    // 这样“一个包的内容”永远落在整行上
    // 不会出现半行写入引发邻居行反复失效
    // -----
    // 字节数组而不是 PacketHeader headers[]
    // 因为我们一会儿要把它当“一段内存”交给 iovec，字节数组最直白；
    // 要用字段名访问时 getHeader() 做一次 reinterpret_cast 把它看成 PacketHeader
    alignas(64) uint8_t headers[BATCH_SIZE * HEADER_SIZE];
    alignas(64) uint8_t payloads[BATCH_SIZE * PAYLOAD_SIZE];
    struct iovec   iovs[BATCH_SIZE * 2];
    struct mmsghdr msgs[BATCH_SIZE];

    int count;
    // 构造
    UDPLaneBatch() 
        : count(0) {
        // BatchBuffer()——每线程一次，稳态零开销。
        // ⚠ memset(msgs) 是承重的：msg_control / msg_controllen 全工程无人显式赋值，
        // 删它前先在 prepareIovec() 与 UDPSwiftTXLane 里显式置零那两个字段。
        // 其余三条是防御性的（所有读者之前都已被完整写入）。
        std::memset(headers, 0, sizeof(headers));
        std::memset(payloads, 0, sizeof(payloads));
        std::memset(iovs, 0, sizeof(iovs));
        std::memset(msgs, 0, sizeof(msgs));
    }
    // 仅将批 block 数量清零, 符合只删除索引特性
    // 发送端每块把包头每个字段都重写一遍，接收端包头由内核 recvmmsg 直接写入
    inline void reset() { count = 0; }

    void prepareIovec(int n) {
        count = n;
        for (int i = 0; i < n; ++i) {
            iovs[i * 2].iov_base = &headers[i * HEADER_SIZE];
            iovs[i * 2].iov_len = HEADER_SIZE;
            iovs[i * 2 + 1].iov_base = &payloads[i * PAYLOAD_SIZE];
            iovs[i * 2 + 1].iov_len = PAYLOAD_SIZE;
            msgs[i].msg_hdr.msg_iov = &iovs[i * 2];
            msgs[i].msg_hdr.msg_iovlen = 2;
            msgs[i].msg_hdr.msg_name = nullptr;
            msgs[i].msg_hdr.msg_namelen = 0;
            msgs[i].msg_hdr.msg_flags = 0;
            msgs[i].msg_len = 0;
        }
    }

    inline PacketHeader* getHeader(int i) {
        return reinterpret_cast<PacketHeader*>(&headers[i * HEADER_SIZE]);
    }
    inline const PacketHeader* getHeader(int i) const {
        return reinterpret_cast<const PacketHeader*>(&headers[i * HEADER_SIZE]);
    }

    inline uint8_t* getPayload(int i) {
        return &payloads[i * PAYLOAD_SIZE];
    }
    inline const uint8_t* getPayload(int i) const {
        return &payloads[i * PAYLOAD_SIZE];
    }
    // 旧路径遗留
    inline void fillPayloads(const uint8_t* src, size_t srcSize) {
        size_t copySize = std::min(srcSize, sizeof(payloads));
        std::memcpy(payloads, src, copySize);
    }

    bool isSameBlock() const {
        if (count <= 1) return true;
        uint64_t firstBlockId = getHeader(0)->minSeq;
        for (int i = 1; i < count; ++i) {
            if (getHeader(i)->minSeq != firstBlockId) return false;
        }
        return true;
    }

    bool isSameProfile() const {
        if (count <= 1) return true;
        uint8_t firstPid = flagProfileId(getHeader(0)->flags);
        for (int i = 1; i < count; ++i) {
            if (flagProfileId(getHeader(i)->flags) != firstPid) return false;
        }
        return true;
    }
};
// ============================================================
// 5. FEC 统计信息
// ============================================================
struct FECStatistics {
    std::atomic<uint64_t> blocksEncoded{0};
    std::atomic<uint64_t> blocksRecovered{0};
    std::atomic<uint64_t> blocksFailed{0};
    std::atomic<uint64_t> blocksDead{0};
    std::atomic<uint64_t> blocksRetried{0};
    std::atomic<uint64_t> packetsSent{0};
    std::atomic<uint64_t> dataPacketsSent{0};
    std::atomic<uint64_t> redundantPacketsSent{0};
    std::atomic<uint64_t> packetsReceived{0};
    std::atomic<uint64_t> packetsRecovered{0};
    std::atomic<uint64_t> batchesSent{0};
    std::atomic<uint64_t> batchesReceived{0};
    std::atomic<uint64_t> batchesContinuous{0};
    std::atomic<uint64_t> batchesDiscontinuous{0};

    void reset() {
        blocksEncoded = 0; blocksRecovered = 0; blocksFailed = 0;
        blocksDead = 0; blocksRetried = 0;
        packetsSent = 0; dataPacketsSent = 0; redundantPacketsSent = 0;
        packetsReceived = 0; packetsRecovered = 0;
        batchesSent = 0; batchesReceived = 0;
        batchesContinuous = 0; batchesDiscontinuous = 0;
    }
};
// ============================================================
// 6. FEC 块管理器回调
// ============================================================
struct FECCallbacks {
    std::function<void(uint64_t startSeq, const uint8_t* data, int count)> onBlockComplete;
    std::function<void(uint64_t blockId, uint64_t startSeq, uint64_t endSeq)> onBlockRetry;
    std::function<void(uint64_t blockId, uint64_t startSeq, uint32_t reason)> onBlockDead;
};
// ============================================================
// 7. 批量接收分组结构
// ============================================================
struct BlockBatchGroup {
    uint64_t blockId;
    uint8_t  profileId;
    int      packetCount;
    uint8_t  packetIndices[FECConfig::UDP_RECV_BATCH_SIZE];
    uint16_t packetIndexes[FECConfig::UDP_RECV_BATCH_SIZE];
    bool     isRedundant[FECConfig::UDP_RECV_BATCH_SIZE];
    bool     isFiller[FECConfig::UDP_RECV_BATCH_SIZE];
    uint32_t lens[FECConfig::UDP_RECV_BATCH_SIZE];
    uint64_t seqs[FECConfig::UDP_RECV_BATCH_SIZE];
    uint8_t  fragStates[FECConfig::UDP_RECV_BATCH_SIZE];
};
// // [防御] 数组上限 64 必须 >= UDP_RECV_BATCH_SIZE
// //   原委：onBatchReceived 里 group.packetIndices[idx] 无越界检查，
// //   依赖"batch 内同块包数 <= 64"。当前 UDP_RECV_BATCH_SIZE=64 刚好够，
// //   但改为 128 会写越界栈。此断言把隐式契约变成编译期约束。
// static_assert(64 >= FECConfig::UDP_RECV_BATCH_SIZE,
//               "BlockBatchGroup 数组上限 64 必须 >= UDP_RECV_BATCH_SIZE；"
//               "调整 UDP_RECV_BATCH_SIZE 时同步扩大数组");

// ============================================================
// 8. CommitInstruction —— Committer → PhysicalExecutor
// ============================================================
struct CommitInstruction {
    uint64_t watermark;    // 要推进到的水位
    uint64_t minSeq;       // 本批最小 seq
    uint64_t maxSeq;       // 本批最大 seq
    int      count;        // 数据包数 (≤ MAX_DATA_K) 
    int      _padding;     // 对齐到 32 字节
};
static_assert(sizeof(CommitInstruction) == 32, "CommitInstruction must be 32 bytes");