// MultiTierRingBuffer.h
#pragma once

#include <atomic>
#include <cstring>
#include <cstdint>
#include "Logger.h"
#include "GlobalConfig.h"      // MAX_MSG_SIZE, TierPolicy
#include "Probe.h"

// 为什么 seq 放在 Slot 里而不是单独外部数组
// 让 seq 和 payload 在同一个 cache line (或相邻 cache line) 里，
// 访问者一次 cache miss 就能同时拿到序号和有效荷载
struct Slot {
    uint64_t seq;                   // 物理槽位的逻辑序号
    uint32_t len;                   // 物理槽位的有效荷载长度
    // [FRAG-A] 分片层状态 (本阶段的用途：随符号一路带到 WAL/重传；阶段B起用于拼包)
    //   取值见 GlobalConfig.h 的 FragStateEnum；此处用 uint8_t 而非枚举，避免头文件依赖反转。
    //   放在 payload 前：8+4+1，编译器补 3 字节对齐到 16，sizeof(Slot) 仍是 272 (对齐免费) 。
    uint8_t  fragState;             // 分片状态[身份证]
    uint8_t  payload[MAX_MSG_SIZE]; // MAX_MSG_SIZE 决定物理槽位荷载[规模/尺度]
};

// ============================================================
// [RC-1] 读游标服务类型定义
//
// 原委：ring 的"槽位章校验 / 空洞 / 整圈覆盖 / 已放弃区间"决策，
// 此前在 DataFetcher::run ([F3-2]) 与 AdaptiveSubscriber::consumeOne
//  ([F3-1] + [FIX-DELIVER]) 各手抄一份，且已经漂移——DataFetcher
// 的注释仍在讲"publishChain 不回填 ring"的上一代故事，而
// broker.cxx enqueue_hole 早已回填 ([DC-3b] 下游快路径不变式
// 恰恰依赖回填) 。一份语义、两处实现，注释漂移不是风险是既成事实。
//
// 原理：决策收编进 ring 本尊，调用方只处理副作用 (计数/镜像/日志/
// 重采样水位) 。语义差异用 mode 显式选择，不搞布尔组合：
// FORWARD_HOLES (DataFetcher 用)：len==0 的回填空洞
// 也作为 DATA 交付——发送端据此触发 [HOLE-HEAL]（从 WAL 取回原文）；
// WAL 未命中才跳过，由 [B-3] 切块、接收端缺口事件补。
//   SKIP_HOLES (AdaptiveSubscriber 用) ：len==0 不算数据；且启用
//     "已放弃区间"判断——提交水位 (committedWatermark，由
//     commitBatch 唯一驱动) 越过 cursor ⇒ 上游已明确放弃这段数据
//      (SKIP-WAL/markEmpty、死块占位 F7-1、orphan 兜底提交的槽位
//     形态都是 slot.seq==cursor 且 len==0，只有水位能区分"已放弃"
//     还是"还没写") 。消费者同步越过，绝不原地等待——[FIX-DELIVER]
//     P0 那次 delivered 冻结在 200 万条的事故不会重演。
// ============================================================
enum class RingReadMode : uint8_t {
    FORWARD_HOLES,   // 空洞作为数据交付 (发送端：向下游传播 len=0 片) 
    SKIP_HOLES       // 空洞跳过 + 已放弃区间判断 (接收端消费者) 
};

enum class RingReadStatus : uint8_t {
    DATA,            // view 有效，cursor 已 +1
    JUMP_WRAPPED,    // 整圈覆盖：跳到新一圈起点，调用方必须重采样水位
    JUMP_ABANDONED,  // 已放弃区间：跳到提交水位 (仅 SKIP_HOLES 可达) 
    SKIP             // 空洞：丢 1 条，cursor 已 +1
};

struct RingSlotView {
    uint64_t    seq;        // 本条 seq (即推进前的 cursor) 
    const uint8_t* payload; // 指向 ring 槽位内部——零拷贝视图
    uint32_t    len;
    uint8_t     fragState;
};

// ============================================================
// MultiTierRingBuffer —— 多级环形缓冲区 (变速箱模型) 
//   职责：只负责物理存储和写入，不感知任何外部组件
//
//   核心设计：
//     1. 正常数据 (UDP 首达) → writeAtSafe + commitBatch
//     2. 重传数据 (TCP 补包) → writeAt (不推进水位) 
//     3. write_seq_ 严格单调递增，由 commitBatch 唯一驱动
// ============================================================
class MultiTierRingBuffer {
private:
    Slot* slots_;
    // 1.为什么是两个变量：合成一个，就等于“抢到号立即公开”——其他线程会在数据还没落槽时读那个位置，读到撕裂的半成品。两阶段 (抢号 → 落座 → 拉幕) 让“写一半”的数据天然对消费者不可见。
    // 2.为什么各自 alignas(64)：防伪共享 (false sharing) 。两个都是每秒百万次级别的热点原子，若挤在同一条缓存线，A 核每次写都会把 B 核手里这条线打脏，B 被迫反复重新拉取。各占一条线，互不践踏。
    // 3.一条隐藏不变式：alloc_seq_ ≥ write_seq_ 恒成立——幕布只能推到“已发票且已落座”的位置。下一节背压公式里的无符号减法安全，全靠它。
    alignas(64) std::atomic<uint64_t> write_seq_;   // 提交水位 (消费者可见)
    alignas(64) std::atomic<uint64_t> alloc_seq_;   // 分配指针 (消费者不可见)
    // private 区，alloc_seq_ 之后：
    // [BP-3] alignas(64) 防伪共享 (每秒百万次级热点，与
    // write_seq_/alloc_seq_ 各占一线，理由同 [P1-2a]) 
    alignas(64) std::atomic<uint64_t> read_progress_{0};

public:
    // ---------- 构造 / 析构 ----------
    MultiTierRingBuffer() 
        : slots_(new Slot[MAX_CAP]), 
          write_seq_(0) {
        std::memset(slots_, 0, sizeof(Slot) * MAX_CAP);
    }

    ~MultiTierRingBuffer() {
        delete[] slots_;
    }
    // 不可拷贝/赋值
    MultiTierRingBuffer(const MultiTierRingBuffer&) = delete;
    MultiTierRingBuffer& operator=(const MultiTierRingBuffer&) = delete;

    // ---------- 层级信息 ----------
    static constexpr size_t COUNT = TierPolicy::COUNT;
    static constexpr size_t MAX_CAP = TierPolicy::max_capacity();
    static_assert((MAX_CAP & (MAX_CAP - 1)) == 0, "MAX_CAP must be power of 2");
    // [PARAM] ring 内存 = MAX_CAP × sizeof(Slot)。把 SYMBOL_BYTES 调大而不同步调小
    //         MAX_CAP，内存会线性膨胀 (1M 槽 × 272B = 266MB；符号翻倍即 1.04GB/进程) 。
    //         4 层策略 272MB / 6 层策略 1.14GB (L5 终极档 4M 槽) ，故预算按层数分档。
    //         改大符号前先在这里撞一次墙，比线上 OOM 便宜。
#ifndef RING_BUDGET_MB
  #ifdef ENABLE_6_TIER
    #define RING_BUDGET_MB 1280
  #else
    #define RING_BUDGET_MB 320
  #endif
#endif
    static_assert(sizeof(Slot) * MAX_CAP <= (static_cast<size_t>(RING_BUDGET_MB) << 20),
                  "[PARAM] ring 内存超预算：SYMBOL_BYTES 与 MAX_CAP 必须一并调整");

    static constexpr size_t tierCapacity(size_t idx) {
        return TierPolicy::tier_capacity(idx);
    }

    static inline size_t selectTier(uint64_t lag) {
        return TierPolicy::select_tier(lag);
    }
    // ---------- 生产者接口 ----------
    // // 能用, 但实现逻辑和 reserveSeqN 相同, 以简短语义替代
    // // ---------- 多生产者序号预留(分配)接口 ----------
    // // CAS原子操作预留序号 (带背压检查，防止覆盖未消费数据) 
    // inline uint64_t reserveSeq() {
    //     // 持续地自旋等待序号分配存在饥饿风险
    //     while (true) {
    //         // 已分配
    //         uint64_t cur_alloc = alloc_seq_.load(std::memory_order_acquire);
    //         // 已提交
    //         uint64_t cur_write = write_seq_.load(std::memory_order_acquire);

    //         // 已分配但未提交的数据超过整个缓冲区 → 背压
    //         if (cur_alloc - cur_write >= MAX_CAP) {
    //             CPU_PAUSE();
    //             continue;
    //         }
    //         // 经典 CAS: compare and switch 操作:
    //         // 对同一 atomic 变量，同时发生多个 CAS 操作请求
    //         // 有且只有一个 CAS 操作请求最终操作(抢占)成功[返回true]并修改该变量
    //         // 其余 CAS 操作失败[返回false]并读到修改后的值
    //         if (alloc_seq_.compare_exchange_weak(
    //                 cur_alloc, cur_alloc + 1,
    //                 std::memory_order_acq_rel)) {
    //             return cur_alloc;
    //         }
    //     }
    // }
    inline uint64_t reserveSeq() { return reserveSeqN(1); }
    // [FRAG-A] 一次 CAS 预留 n 个连续 seq。
    //   为什么必须有它：分片的正确性前提是"seq 连续 ⇒ 同一条消息"。
    //   若逐个 reserveSeq()，4 个 Publisher 的片会交错，这条不变式立刻破产
    //    (接收端拼包器会把别人的片拼进来) 。把 n 个序号一次性抢占，
    //   这一段就成了一条不可分割的区间。
    inline uint64_t reserveSeqN(uint32_t n) {
        if (n == 0) n = 1;
        // [GUARD] n 由"单条消息的分片数"决定，物理上远小于 MAX_CAP
        // 无上界时 n > MAX_CAP 会让背压条件恒真 → while(true) 永久自旋 (活锁)
        // 调用方无从恢复。响亮失败优于静默挂死：返回 0 = 失败信号
        // 调用方必须检查 (与 publish 侧的检查配套，两件套修复)
        if (n > MAX_CAP) {
            LOG_ERROR("[RING] reserveSeqN: n=%u 超出容量 %llu，拒绝 (调用方 bug) ",
                    n, (unsigned long long)MAX_CAP);
            return 0;
        }
        while (true) {
            // 已分配
            uint64_t cur_alloc = alloc_seq_.load(std::memory_order_acquire);
            // 已提交
            uint64_t cur_write = write_seq_.load(std::memory_order_acquire);
            // 已分配 + 本次要的 n 片 超过整个缓冲区 → 背压 (必须整段放得下) 
            if (cur_alloc - cur_write + n > MAX_CAP) {
                CPU_PAUSE();
                continue;
            }
            // 经典 CAS: compare and switch 操作:
            // 对同一 atomic 变量，同时发生多个 CAS 操作请求
            // 有且只有一个 CAS 操作请求最终操作(抢占)成功[返回true]并修改该变量
            // 其余 CAS 操作失败[返回false]并读到修改后的值
            if (alloc_seq_.compare_exchange_weak(
                    cur_alloc, 
                    cur_alloc + n,
                    std::memory_order_acq_rel)) {
                return cur_alloc;
            }
        }
    }
    // 写入指定 seq 的槽位 (不推进水位) 
    inline bool writeAtSafe(uint64_t seq, 
                            const void* data, 
                            uint32_t len,
                            uint8_t fragState = 0) {
        Slot& s = slots_[seq & (MAX_CAP - 1)];
        // [FRAG-A] 定长化 + 尾部补零：
        // 符号恒满 MAX_MSG_SIZE 是阶段 B (FEC 按整符号编码) 的前提 —— 编码器只能
        // 保护"它当时看到的字节"，尾部若留着上一块的残留，恢复出来的就是垃圾。
        // 本阶段 len 仍写真实长度 n (下游语义与现在完全一致) ，补零只是把
        // "多余的那 256-n 字节"提前确定下来。
        const uint32_t n = (len < MAX_MSG_SIZE) ? len : MAX_MSG_SIZE;
        if (n > 0) {
            std::memcpy(s.payload, data, n);
        }
        if (n < MAX_MSG_SIZE) {
            std::memset(s.payload + n, 0, MAX_MSG_SIZE - n);
        }
        s.len       = n;
        s.fragState = fragState;
        // 最后写 seq 作为"数据已就绪"的标志
        s.seq = seq;
        // 写序是 payload → len → seq
        // 这里没有任何原子操作或内存屏障
        // 它敢这么写，是因为真正的"发布屏障"在后面的 commitBatch:
        // 消费者先 acquire 读 writeSeq(), 再读槽位；
        // commitBatch 的 release-CAS 把之前所有槽位写入"带"过屏障.
        // 槽位里的 s.seq 是第二道保险:
        // 消费者校验 slot.seq == my_rseq
        // 不等说明槽位已被下一圈覆盖
        return true;
    }
    // ============================================================
    // ★ FIX: markEmpty —— FEC committer 跳过某段 seq 时调用
    //
    //   场景：committer 判断 [expected, floor) 超出 WAL 窗口，
    //   一次性跳过。为了让消费者能读到 slot.seq == rseq (正常推进) ，
    //   必须把这段 seq 的 ring slot 也标记为"就绪但空数据"。
    //
    //   与 writeAtSafe 相同的写序：先 len，后 seq (seq 最后写作为
    //   "数据就绪"的标志) 。len = 0 表示空数据。
    // ============================================================
    inline void markEmpty(uint64_t seq) {
        Slot& s = slots_[seq & (MAX_CAP - 1)];
        s.len = 0;
        // [FRAG-A] 空洞不携带任何分片语义：不清零会让上一圈残留的 LAST/FIRST
        //   把这格误认成"某条消息的结尾/开头"，拼包器因此凭空造出一条消息。
        s.fragState = FRAG_UNKNOWN;
        s.seq = seq;   // 最后写 seq 作为就绪标志
    }
    // ============================================================
    // [MARKEMPTY-LAP] 只清"空置"槽位——带圈检查的 markEmpty
    // 原委：markEmpty 无条件写 len=0/seq=seq。接收端 committer 停滞 ≥ 容量/速率
    // 后环已整圈覆盖，被标区间的槽位装的是最新一圈的真数据 (发送端无背压、
    // 接收端 writeAt 无条件覆盖) 。F5-2 触发 ⇔ 头部领先 ≥2 圈，每次必然命中；
    // F5-4/死块 finalize/onHoleSeq 同理。损失 ≈ 跳过宽度 (上界 1M 条) 。
    // 原理：消费者游标 ≤ floor；槽位 seq < floor 的内容要么从未写、要么是早已
    // 消费的上一圈残骸——只有这些可以清。slot.seq ≥ floor 的槽装着游标可达的
    // 真数据 (本 seq / 跳过区间内其它圈 / 更新的圈) ，一律保留，消费者按既有
    // SKIP_HOLES 语义自行裁决 (len==0 → JUMP_ABANDONED 精确落点) 。
    // 返回 true=已清；false=保留。与 writeAt 的 µs 级竞争窗口仅在环已打圈、
    // 同索引碰撞时存在，与 onHoleSeq 原注释承认的窗口同级。
    // ============================================================
    inline bool markEmptyIfVacant(uint64_t seq, uint64_t floor) {
        Slot& s = slots_[seq & (MAX_CAP - 1)];
        if (s.seq >= floor) return false;
        s.len = 0;
        s.fragState = FRAG_UNKNOWN;
        s.seq = seq;
        return true;
    }
    // ---------- 消费者接口 ----------
    // 不使用返回 const, 返回的是数值, 外部调用者拿不到引用, 无法修改
    inline uint64_t writeSeq() const { return write_seq_.load(std::memory_order_acquire); }
    // 函数返回 const 管调用方不能通过引用改内部状态
    // 函数尾置 const 管函数体内给成员赋值、调用非 const 成员直接报错
    // [只读] 获取指定 seq 的槽位 (零拷贝访问)
    inline const Slot& slotAt(uint64_t seq) const {
        return slots_[seq & (MAX_CAP - 1)];
    }
    // [P1] 回填空洞专用 (Broker::publishChain 的 enqueue_hole 使用)
    // 写序与 writeAtSafe 一致：先 len/fragState，最后写 seq 作为就绪标志。
    // 之所以不直接用 writeAtSafe, 是因为它会把 payload 也 memcpy 一遍
    // 而 enqueue_hole 只想标记空洞, 不需要 payload
    // [读写] 这个接口仅在 Broker::publishChain 的 enqueue_hole 使用, 其他地方请勿调用
    inline Slot& slotAtMut(uint64_t seq) {
        return slots_[seq & (MAX_CAP - 1)];
    }
    // ============================================================
    // commitBatch —— CAS 循环推进水位
    //   返回值：
    //     true  = 本次调用成功推进了 write_seq_
    //     false = 目标 watermark 已被其他线程推进过
    // ============================================================
    inline bool commitBatch(uint64_t commit_write_seq) {
        // acquire 保证拿到的是最新的 write_seq_
        // 避免同步问题, 防止拿到旧值后覆盖最新[写]后的槽位
        uint64_t latest_write_seq = write_seq_.load(std::memory_order_acquire);
        // 待提交水位为 reservedSeqN() / reservedSeqN() 申请到的 seq
        // 该 seq 已过期, 应重新申请 seq 后提交
        if (commit_write_seq <= latest_write_seq) {
            // 按照程序设计逻辑, 不应该到达这里
            // 但为了防御性编程, 这里记录日志并返回 false, 说明发生了提交竞争
            PROBE_RECORD(PROBE_WATERMARK_ROLLBACK, latest_write_seq, commit_write_seq);
            return false;
        }
        // CAS 持续尝试推进水位
        while (true) {
            if (write_seq_.compare_exchange_weak(
                    latest_write_seq,
                    commit_write_seq,
                    std::memory_order_release,
                    std::memory_order_acquire
                )) {
                // 推进水位成功
                return true;
            }
            
            if (commit_write_seq <= latest_write_seq) {
                PROBE_RECORD(PROBE_WATERMARK_ROLLBACK, latest_write_seq, commit_write_seq);
                return false;
            }
        }
    }
    // ---------- FEC 专用接口 ----------
    // 单次写入 (不推进水位) ，用于 FEC 收包阶段
    // [B-2] 与 writeAtSafe 对齐：收 fragState、尾部补零。
    // 为什么补零：FEC 恢复出来的片，尾部若留着上一圈的字节，
    // 拼包器拼出来的消息在 CRC 层面是"合法"的 (每片 CRC 各自通过) ，
    // 内容却是错的 —— 这是最难查的一类错误。
    inline void writeAt(uint64_t seq, 
                        const void* data, 
                        uint32_t len,
                        uint8_t fragState = FRAG_UNKNOWN) {
        Slot& s = slots_[seq & (MAX_CAP - 1)];
        const uint32_t n = (len < MAX_MSG_SIZE) ? len : MAX_MSG_SIZE;
        if (n > 0) std::memcpy(s.payload, data, n);
        if (n < MAX_MSG_SIZE) std::memset(s.payload + n, 0, MAX_MSG_SIZE - n);
        s.len = n;
        s.fragState = fragState;
        // seq 赋值代表数据就绪, 理应放在最后
        s.seq = seq;
    }
    // 直接获取 payload 指针 (零拷贝访问) 
    inline uint8_t* getPayloadPtr(uint64_t seq) { return slots_[seq & (MAX_CAP - 1)].payload; }

    inline const uint8_t* getPayloadPtr(uint64_t seq) const { return slots_[seq & (MAX_CAP - 1)].payload; }
    // 当前提交水位 (committer 已推 next_expected_seq_ 之后的位置) 。
    // [FIX-DELIVER] 供订阅者越过已提交空洞用。
    inline uint64_t committedWatermark() const { return write_seq_.load(std::memory_order_acquire); }
    // ============================================================
    // [RC-1] 读游标服务——单步决策 (hot path，header 内联) 
    //
    // 契约 (调用方必读) ：
    //  * 入参 cursor 是"下一条该读的 seq"；返回时已被服务推进：
    //    DATA/SKIP 为 +1，JUMP_* 为跳跃目标。调用方不得再自行 +1。
    //  * DATA 时 view 有效，view.seq 即消费的 seq。view.payload 指向
    //    ring 槽位内部：零拷贝视图，调用方必须"读完即用"——槽位
    //    稳定性由 CONSUME_LAG_LIMIT 背压保证 (与手抄版完全一致，
    //    未引入新约束；发送端另有 I-WAL 余量，见 broker.h [DC-2]) 。
    //  * lost：本次决策对应的丢失条数 (DATA=0，SKIP=1，JUMP=跨度) ，
    //    调用方自行入账。
    //  * JUMP 后调用方必须重新采样 writeSeq——旧水位已过期。这是
    //    原 [F3-2] 就有的纪律，原样保留。
    //
    // [B-9] 结构化保留：slot.seq 只读一次 (slot_seq) ，全函数用同一
    // 瞬间快照决策——手抄版"if 读一次、slotSeq 再读一次，两次之间
    // 写者若把槽改成 seq+MAX_CAP，会走整圈覆盖跳 1M 而不是 1 条"
    // 的竞态，在这里从"纪律"变成"结构"。
    // ============================================================
    inline RingReadStatus readStep(uint64_t& cursor, 
                                   RingReadMode mode, 
                                   RingSlotView& view, 
                                   uint64_t& lost) const {
        const uint64_t rseq = cursor;
        const Slot& slot = slotAt(rseq);
        // [B-9] 槽位章只读一次
        const uint64_t slot_seq = slot.seq;

        // ---- 快路径：章对得上 ----
        if (slot_seq == rseq) {
            if (mode == RingReadMode::FORWARD_HOLES || slot.len > 0) {
                view.seq = rseq;
                view.payload = slot.payload;
                view.len = slot.len;
                view.fragState = slot.fragState;
                lost = 0;
                cursor = rseq + 1;
                return RingReadStatus::DATA;
            }
            // SKIP_HOLES 且 len==0：已回填的空洞。区分"上游已放弃"
            // 还是"还没写"只能靠提交水位——这是本服务存在的核心理由
            // 之一：槽位形态相同，判断依据必须在 ring 这一侧。
            const uint64_t wm = committedWatermark();
            if (wm > rseq) {
                // [FIX-CONS2] 精确落点：跳到第一个有效数据槽，而非 wm
                const uint64_t resume = findResumePoint(rseq, wm);
                lost = resume - rseq;
                cursor = resume;
                return RingReadStatus::JUMP_ABANDONED;
            }
            lost = 1;
            cursor = rseq + 1;
            return RingReadStatus::SKIP;
        }

        // ---- 慢路径：章对不上 (从未写过 / 整圈覆盖 / 上一圈残骸)  ----
        if (mode == RingReadMode::SKIP_HOLES) {
            // [FIX-DELIVER] 已放弃区间 (与快路径 len==0 分支同源同序：
            // 水位判断先于覆盖判断，与旧 consumeOne 的分支次序一致) 
            const uint64_t wm = committedWatermark();
            if (wm > rseq) {
                // [FIX-CONS2] 慢路径同款精确落点
                const uint64_t resume = findResumePoint(rseq, wm);
                lost = resume - rseq;
                cursor = resume;
                return RingReadStatus::JUMP_ABANDONED;
            }
        }
        const uint64_t cap = static_cast<uint64_t>(MAX_CAP);
        if (slot_seq > rseq && (slot_seq - rseq) <= cap) {
            // 整圈覆盖：槽位下标 = seq & (MAX_CAP-1)，章差必为 MAX_CAP
            // 的整数倍——差 ≤ cap 即新一圈的起点
            lost = slot_seq - rseq;
            cursor = slot_seq;
            return RingReadStatus::JUMP_WRAPPED;
        }
        // 从未写过的空洞：只丢这一条，后续 seq 仍然有效
        lost = 1;
        cursor = rseq + 1;
        return RingReadStatus::SKIP;
    }
    // ============================================================
    // [FIX-CONS2] 已放弃区间的精确落点 —— [BUG-CONS] 销账修复
    // 原委：JUMP_ABANDONED 此前一律落到提交水位 wm。但 wm 与 expected
    // 之间可能横着大段"已解码、已提交的有效数据" (500k 实测：committer
    // 跳过指令单次仅 ~百条，消费者却一步跳到 wm，累计 178 万条有效数据
    // 被当作"已放弃"跳掉——delivered 与 consumed 差额的全部来源；
    // 300k 时代同款表现为"跳 1 条洞、丢 33 万条数据") 。
    // 水位语义只承诺"cursor 处这条被放弃了"，从未承诺"到 wm 为止
    // 全部被放弃"。
    // 原理：从 from 向前扫描第一个"章对得上且有数据"的槽位
    //  (s.seq == probe && s.len > 0) ——那里就是有效数据的恢复点。
    // 扫描上界取 wm 快照：wm 以下槽位已被 commitBatch 发布、不可变，
    // 读安全 (两阶段契约不变) ；扫到 wm 仍无数据 ⇒ [from, wm) 全部
    // 放弃，落回 wm，行为与旧版完全一致。
    // 成本：扫描宽度 = 真实放弃宽度。committer 的 markEmpty/SKIP-WAL
    // 本来就是 O(区间) 逐槽写的，消费者对称 O(区间) 扫一次不引入新的
    // 数量级；每次 JUMP 只扫一次，均摊到被跳过的条数上。
    // 注：len==0 但 slot_seq==probe 的槽 (markEmpty/回填空洞) 跳过；
    // slot_seq != probe 的槽 (从未写/上一圈残骸) 也跳过——它们同属
    // 被放弃段，形态不同而已。
    // ============================================================
    inline uint64_t findResumePoint(uint64_t from, uint64_t wm) const {
        uint64_t probe = from;
        while (probe < wm) {
            const Slot& s = slotAt(probe);
            if (s.seq == probe && s.len > 0) break;
            ++probe;
        }
        return probe;   // == wm 表示 [from, wm) 全部放弃
    }
    // public 消费者接口区：
    // [BP-3] 读水位上报 (写侧唯一：DataFetcher::run) 
    inline void reportRead(uint64_t seq) {
        read_progress_.store(seq, std::memory_order_release);
    }
    // [BP-3] 读水位查询 (读侧：Broker::publish 背压判定) 
    inline uint64_t readProgress() const {
        return read_progress_.load(std::memory_order_acquire);
    }
};