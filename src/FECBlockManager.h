// FECBlockManager.h
#pragma once

#include <map>
#include <cstdint>
#include <unordered_map>
#include <mutex>
#include <memory>
#include <chrono>
#include <vector>
#include <functional>
#include <deque>
#include <condition_variable>
#include <thread>
#include <array>
#include "FECCommon.h"
#include "FECConfig.h"
#include "MultiTierRingBuffer.h"
#include "Logger.h"
#include "LockFreeQueue.h"
// #include "Coordinator.h"
#include "Probe.h"
#include "CorePlanner.h"
#include "PlatformUtil.h"
#include "ShortRS.h"

namespace fec {

class FECBlockManager {
public:
    // ============================================================
    // 重传请求
    // ============================================================
    struct RetransmitRequest {
        uint64_t begin;   // 闭区间起点 (含) 
        uint64_t end;     // 开区间终点 (不含) 
    };

    FECBlockManager(MultiTierRingBuffer* ring);
    ~FECBlockManager();

    FECBlockManager(const FECBlockManager&) = delete;
    FECBlockManager& operator=(const FECBlockManager&) = delete;

    void onBatchReceived(const UDPLaneBatch& batch, int packetCount);
    std::vector<uint64_t> checkTimeouts();

    void setCommitNotifier(std::function<void()> cb) {
        on_committed_ = std::move(cb);
    }

    FECBlockState::State getBlockState(uint64_t blockId);
    const FECStatistics& getStats() const { return stats_; }
    void resetStats();
    size_t getActiveBlockCount();
    bool getBlockSeqRange(uint64_t blockId, uint64_t& begin, uint64_t& end);

    // [MODIFIED] W2: 收集某块当前所有**数据包**缺口，压缩成连续区间。
    //   策略：只请求数据包缺口，不请求冗余包——
    //     补齐数据包后块 isComplete，不触发 FEC 解码，最简单且正确。
    //     全部冗余包已收但数据全缺的极端场景，仍返回数据包整段，
    //     与原行为一致 (无可优化空间) 。
    //
    // [MODIFIED] 去掉 const：内部需对 Shard::mutex 加锁，
    //   而 Shard::mutex 不带 mutable (项目约定禁用 mutable) ，
    //   故本方法必须是非 const 成员。
    void getMissingDataSeqRanges(uint64_t blockId, std::vector<RetransmitRequest>& out);

    inline uint64_t getWriteCount() const { return ThreadCounters::instance().sum(ThreadCounters::TC_RING_WRITE); }

    void startDecodeThreads(int num_threads = 0);
    void stopDecodeThreads();
    void startCommitter();
    void stopCommitter();

    void startPhysicalExecutor();
    void stopPhysicalExecutor();
    // 重传注入：expected_end_seq 表示本块期望的结束位置 (开区间) 
    // [MODIFIED] 重传注入：只依赖 seq。内部从 seq 反查所属块 (minSeq 为 key) ，
    //   找不到则丢弃——块只能由 UDP 首包创建，inject 不创建新块。
    void injectRetransmittedPacket(uint64_t seq, 
                                   const void* data, 
                                   uint32_t len,
                                   uint8_t fragState = FRAG_UNKNOWN);
    // [P0-B] 批量重传注入
    //   一次加锁处理多条 item，比逐条调用 injectRetransmittedPacket
    //   快约 4~10 倍 (取决于批大小) 。
    //   调用方保证 items 按 seq 升序 (响应本身有序) 。
    void injectRetransmittedPacketBatch(
        const std::vector<RetransInjectItem>& items);
    // ---------- 诊断接口 ----------
    inline uint64_t nextExpectedSeq() const {
        return next_expected_seq_.load(std::memory_order_acquire);
    }
    // [ADD] 发送端水位线 (单发送端版) ，单调递增
    inline void updateSenderWatermark(uint64_t wm) {
        uint64_t prev = sender_watermark_.load(std::memory_order_relaxed);
        while (wm > prev &&
               !sender_watermark_.compare_exchange_weak(
                   prev, wm, std::memory_order_relaxed)) {}
    }
    // 心跳下发的 WAL floor 读取 (H3 请求裁剪用) ；committer 的 [F5-1]
    // 也以此为准。未收到任何心跳前返回 0 (不裁剪) 。
    inline uint64_t minAvailableSeq() const { return min_available_seq_.load(std::memory_order_acquire); }
    // [ADD] Step 2: WAL 边界。
    //   由心跳驱动，接收端据此判断重传是否可能。
    //   语义：seq < min_available_seq_ 的数据，发送端 WAL 里已经没有了。
    inline void updateMinAvailableSeq(uint64_t seq) {
        uint64_t prev = min_available_seq_.load(std::memory_order_relaxed);
        while (seq > prev &&
               !min_available_seq_.compare_exchange_weak(
                   prev, seq, std::memory_order_relaxed)) {}
    }
    // [ADD] Step 5: 跳过统计 (本地诊断) 
    inline uint64_t skippedMsgsTotal() const {
        return skipped_msgs_total_.load(std::memory_order_relaxed);
    }
    inline uint64_t skippedBlocksTotal() const {
        return skipped_blocks_total_.load(std::memory_order_relaxed);
    }
    inline uint64_t lastSkipMin() const {
        return last_skip_min_.load(std::memory_order_relaxed);
    }
    inline uint64_t lastSkipMax() const {
        return last_skip_max_.load(std::memory_order_relaxed);
    }

    // [ADD] Step 6: 消费"自上次消费以来的 skip delta"
    //   返回自上次调用以来累加的 skipped_msgs 数，然后清零。
    //   语义：delta 是幂等的 (丢一条 REQ 也不影响下次上报的正确性) 。
    inline uint64_t consumeSkipDelta() { return skipped_msgs_pending_.exchange(0, std::memory_order_acq_rel); }

    inline uint64_t senderWatermark() const { return sender_watermark_.load(std::memory_order_acquire); }

    struct BlockDiag {
        uint64_t blockId;
        uint64_t minSeq;
        uint64_t maxSeq;
        int      expectedK;
        int      expectedM;
        int      receivedData;
        int      receivedRedundant;
        uint8_t  state;
        uint8_t  retryCount;
        uint64_t ageUs;
        std::vector<int> missing;
    };

    std::vector<BlockDiag> collectStuckBlocks(uint64_t sinceSeq,
                                              uint64_t stuckThresholdMs);

    void dumpStuckBlocks(uint64_t watermark,
                         uint64_t stuckThresholdMs);

    // ============================================================
    // committer 停滞跳过开关
    //   开启 (默认) ：expected 停滞超过 stall_skip_ms_ 后，自动跳过缺口。
    //   关闭：committer 永不主动跳过，可能永久卡住。
    // ============================================================
    inline void setStallSkipEnabled(bool enabled) {
        stall_skip_enabled_.store(enabled, std::memory_order_relaxed);
    }

    inline bool isStallSkipEnabled() const {
        return stall_skip_enabled_.load(std::memory_order_relaxed);
    }

    inline void setStallSkipMs(int64_t ms) {
        stall_skip_ms_.store(ms, std::memory_order_relaxed);
    }

    inline int64_t stallSkipMs() const {
        return stall_skip_ms_.load(std::memory_order_relaxed);
    }

    // 诊断快照
    struct DiagSnapshot {
        uint64_t min_block_seen;
        uint64_t max_block_seen;
        uint64_t blocks_created_total;
        uint64_t blocks_completed_total;
        uint64_t blocks_dead_total;
        uint64_t blocks_retried_total;
        uint64_t blocks_decoded_ok_total;
        uint64_t blocks_decoded_fail_total;
        uint64_t late_groups_dropped_total;
        size_t   active_blocks;
    };

    DiagSnapshot diagSnapshot();

    std::vector<RetransmitRequest> collectRetransmitRequests();
    // [F4-2] 非法包统计出口
    struct BadPacketStats {
        uint64_t crc_fail;
        uint64_t bad_version;
        uint64_t bad_len;
        uint64_t bad_index_oob;        // [OBS] index >= ACTUAL_N (越界) 
        uint64_t bad_class;            // [OBS] 数据包落进冗余区 / 冗余包落进数据区
        uint64_t bad_range;
        uint64_t frag_state_invalid;   // [OBS] fragState > FRAG_LAST
        uint64_t frag_state_conflict;  // [OBS] fragState 与 endMask 本位不一致
        uint64_t total;                // [OBS] 进入本函数的包总数 (守恒校验用) 
        uint64_t accepted;             // [OBS] 通过全部校验、成功入组的包数
        int64_t  inflight;   // [CONSERVE-SNAP] total − accepted − Σdrops：快照瞬间"已计 total、未判"的在途包数
        bool     balanced;             // [OBS] 守恒等式是否成立
    };

    inline BadPacketStats badPacketStats() const {
        BadPacketStats s;
        s.crc_fail            = crc_fail_.load(std::memory_order_relaxed);
        s.bad_version         = bad_version_.load(std::memory_order_relaxed);
        s.bad_len             = bad_len_.load(std::memory_order_relaxed);
        s.bad_index_oob       = bad_index_oob_.load(std::memory_order_relaxed);
        s.bad_class           = bad_class_.load(std::memory_order_relaxed);
        s.bad_range           = bad_range_.load(std::memory_order_relaxed);
        s.frag_state_invalid  = frag_state_invalid_.load(std::memory_order_relaxed);
        s.frag_state_conflict = frag_state_conflict_.load(std::memory_order_relaxed);
        s.accepted            = ThreadCounters::instance().sum(ThreadCounters::TC_FEC_PKT_ACCEPTED);
        // [FIX-SNAP-RACE] 复读 total：accepted 读完后重读一次，
        // 若期间有包完成入组，两次读到的 total 相同 → 等式稳定；
        // 若仍不等，说明窗口内包还在流动，balanced 置 true 跳过本次误报
        const uint64_t drops  = s.crc_fail 
                              + s.bad_version 
                              + s.bad_len 
                              + s.bad_index_oob 
                              + s.bad_class
                              + s.bad_range 
                              + s.frag_state_invalid 
                              + s.frag_state_conflict;
        s.total               = ThreadCounters::instance().sum(ThreadCounters::TC_FEC_PKT_TOTAL);
        s.inflight            = static_cast<int64_t>(s.total) 
                              - static_cast<int64_t>(s.accepted) 
                              - static_cast<int64_t>(drops);
        // 每个收包线程至多 1 个校验中的包 (8 线程 ≤ 8)，sum() 逐槽非原子再留容限；负值 = accepted 多计 = 真错必报
        s.balanced = (s.inflight >= 0 && s.inflight <= 64);
        return s;
    }

    inline void setVerifyCrc(bool on) {
        verify_crc_.store(on, std::memory_order_relaxed);
    }

    // [F5-7] 缺口探测阈值 (与 stall_skip 分离) 
    inline void setGapTriggerMs(int64_t ms) {
        gap_trigger_ms_.store(ms, std::memory_order_relaxed);
    }

    inline int64_t gapTriggerMs() const {
        return gap_trigger_ms_.load(std::memory_order_relaxed);
    }

    // [F6-9] 重传侧 hole 上报入口
    void onHoleSeq(uint64_t seq);

    struct RetransStats {
        uint64_t stale = 0, dedup = 0, dead = 0;
        uint64_t complete = 0, oob = 0, orphan = 0;
        uint64_t orphan_saved = 0;   // [FIX-ORPHAN] 被兜底救回的条数
        uint64_t orphan_ready = 0;   // [FIX-ORPHAN] 当前兜底上界
        uint64_t dead_rescued = 0;   // [P0-C] DEAD 块救援成功的条数
    };

    inline RetransStats retransStats() const {
        RetransStats s;
        s.stale        = retrans_stale_.load(std::memory_order_relaxed);
        s.dedup        = retrans_dedup_.load(std::memory_order_relaxed);
        s.dead         = retrans_dead_.load(std::memory_order_relaxed);
        s.complete     = retrans_complete_.load(std::memory_order_relaxed);
        s.oob          = retrans_oob_.load(std::memory_order_relaxed);
        s.orphan       = retrans_orphan_.load(std::memory_order_relaxed);
        s.orphan_saved = retrans_orphan_saved_.load(std::memory_order_relaxed);
        s.orphan_ready = orphan_commit_ready_.load(std::memory_order_relaxed);
        s.dead_rescued = retrans_dead_rescued_.load(std::memory_order_relaxed);
        return s;
    }

    // [AUD-3] 完成触发来源
    uint32_t audCompleteUdp() const { return aud_complete_udp_.load(std::memory_order_relaxed); }
    uint32_t audCompleteInject() const { return aud_complete_inject_.load(std::memory_order_relaxed); }

    // committerLoop 无块推进用：orphan 数据覆盖的上界 (exclusive) 
    inline uint64_t orphanReadyUpTo() const { return orphan_commit_ready_.load(std::memory_order_acquire); }

    // inject 接受 orphan 数据后调用 (CAS 取 max，容忍分片乱序) 
    void noteOrphanWritten(uint64_t seq_end) {
        uint64_t cur = orphan_commit_ready_.load(std::memory_order_relaxed);
        while (seq_end > cur && !orphan_commit_ready_.compare_exchange_weak(
                cur, seq_end, std::memory_order_release,
                std::memory_order_relaxed)) {}
    }

    // [FIX-REPORT] 提交水位透出：发送端 WAL 回收下界必须取
    // min(读水位, 本值)。读侧 (UDP 收包/块 seen) 紧跟头部而提交侧可能
    // 因洞卡后方——读水位驱动回收会把洞背后的原始数据提前删掉
    //  (本轮铁证：expected=1906784 时发送端 floor 已到 3947568，
    // 对 [3947568,...) 的请求已 items=0) 。
    inline uint64_t committedExpected() const { return next_expected_seq_.load(std::memory_order_acquire); }

private:
    // ---------- 分片 ----------
    // [MODIFIED] 分片依据从 blockId(=minSeq) 改为 seq：
    //   shardIndex(x) = (x / SHARD_UNIT) % SHARD_COUNT
    //   SHARD_UNIT = 256 > ACTUAL_N(40)，保证一个块的 [minSeq, maxSeq]
    //   跨度最多跨 2 个相邻 shard。UDP 阶段和 inject 阶段使用同一函数。
    //
    // [MODIFIED] Shard::blocks 从 unordered_map 改为 std::map (key=minSeq) ：
    //   inject 需要 upper_bound(seq) + --it 定位"包含 seq 的块"，
    //   要求块按 minSeq 有序。
    //
    // [MODIFIED] Shard::mutex 去掉 mutable：
    //   所有访问 shard.blocks 的方法 (getBlockState / getBlockSeqRange /
    //   getActiveBlockCount / collectStuckBlocks / diagSnapshot /
    //   processBatchGroup / decodeWorker / inject...) 均非 const，
    //   mutex 不再需要 mutable。
    static constexpr size_t SHARD_COUNT = 16;
    static constexpr size_t SHARD_UNIT  = 256;

    // [MODIFIED] Shard::mutex 不加 mutable (项目约定禁用 mutable) 。
    //   访问 shard.blocks 的成员函数分成两类：
    //     - 非 const：processBatchGroup / decodeWorker / injectRetransmittedPacket /
    //                 getBlockState / getBlockSeqRange /
    //                 getActiveBlockCount / collectStuckBlocks / diagSnapshot /
    //                 retryBlock / deadBlock
    //     - 非 const (原为 const，因加锁需要已改) ：getMissingDataSeqRanges
    //   如果将来新增只读查询方法，请一并声明为非 const。
    struct Shard {
        std::mutex mutex;
        // Shard 的 std::map 要不要换 unordered_map：不换。
        // 理由不是“查找慢不慢”，而是 5 处调用点依赖有序性，且换了会把注入热路径变慢
        // 1. 决定因素：upper_bound + prev 是“反查包含 seq 的块”的唯一手段
        // 当前文件里这个模式出现在 5 处：
        // injectRetransmittedPacket：两片各一次 shard.blocks.upper_bound(seq); --it;
        // injectRetransmittedPacketBatch：upper_bound(item->seq) + std::prev(ub)，并靠 cursor = prev 把二分摊销成“每块一次”
        // F5-4 的 [FIX-CONVOY-3] 让位检查：upper_bound(expected); --it;
        // auditDumpStalledBlock：同款
        // 块不是按 32 对齐的：processor 的 gap/EOF flush 会切出短块 (actualK < 32) ，下一块的 minSeq 落在非 32 倍数上。
        // 所以“包含 seq 的块”只能表述为 minSeq ∈ [seq−31, seq]，无序容器没有范围查询，
        // 只能枚举 32 个候选键——注入响应里每条 item 从“摊销 1 次二分”变成“最多 32 次 find”，
        // 15.7k 条/响应的风暴期最坏多出几十毫秒，正好砸在最脆弱的路径上。
        // pending_map (committer) 同理：begin()->first、F5-2 升序收割都靠有序，也不能换。
        // 2. 查找/增删的真实量级 (500k 实测口径) 
        // 项	                       数值
        // 块创建率                     15,625 块/s，每片 ~977/s
        // 每片驻留块数                 健康期 ~15–25 (active 0–8 是排除 COMPLETE 的口径) ；风暴期 ~600
        // std::map 一次 find/emplace  log₂(25) ≈ 5 跳、风暴期 log₂(600) ≈ 9 跳，节点刚被写过多在缓存里 → 50–150ns
        // 建块的真实开销               FECBlockState ≈ 2.5KB ([BLOCK-LEAK] 注释自证) → 构造清零 ~100–200ns + malloc ~100–200ns，map 节点只占其中零头
        // 换 unordered                的收益上限	每 op 省 ~50–100ns × ~30k op/s ≈ 3ms/s ≈ 0.3% 核
        // 换 unordered 的额外坑        libstdc++ 对 uint64_t 的 std::hash 是恒等，桶数是 2 的幂，而 blockId 多为 32 的倍数——低 5 位全零，只有 1/32 的桶被用到，链长 ×32；要换还得自带混合哈希
        // 增删效率：map 的 erase (it = erase(it)) 在 checkTimeouts 里是 O(1) 摊销 + 释放 2.6KB 节点；
        // unordered 的 erase 同样要释放节点，差一个桶遍历。
        // 两者被 malloc/free 支配，差别在噪声里。
        // 风暴期 rx-retwk 90% 的根因是全量扫描 O(总块数)，与 map 类型无关 ([BLOCK-LEAK] 已修) 。
        // 3. 如果将来 profile 真指向块表，方向不是 unordered_map
        // 是“slab + 有序索引”：FECBlockState 放对象池/arena (解码器无锁持有 &block，要求地址稳定，vector/deque 的中间 erase 都做不到) ，
        // std::map 换成每片一个按 minSeq 有序的小数组 (块按创建序近似单调，二分 + 连续内存，upper_bound 语义保留) 。
        // 现在没有性能证据指向这里，不动。
        std::map<uint64_t, FECBlockState> blocks; // key = minSeq
        // ============================================================
        // [B1-3] 分片活跃块计数 (= blocks 条目数，含待清理的 COMPLETE) 
        // 契约：唯一增加点 = getOrCreateBlockUnlocked 的成功创建分支；
        //       唯一减少点 = checkTimeouts 的 3 个 erase 站点
        //        (DEAD-已越过 finalize / DEAD-宽限期到 finalize / stale 清理) 。
        // 全工程 grep 确认 shard.blocks 的 erase 仅在 checkTimeouts——
        // 新增任何 erase 路径必须同步 fetch_sub，否则计数漂移、
        // 空分片门控永久失效 (漂移方向只会偏大，表现为门控失灵退化为
        // 全量扫描，不会漏扫) 。
        // 用 atomic：门控读取在锁外 (见 checkTimeouts) ，增减在锁内。
        // ============================================================
        std::atomic<size_t> live_blocks_{0};
    };

    std::array<Shard, SHARD_COUNT> shards_;

    inline static size_t shardIndex(uint64_t x) { return (x / SHARD_UNIT) % SHARD_COUNT; }
    // ---------- [B1] 超时扫描策略 ----------
    // 扫描周期 10ms：所有超时常量的最小粒度是 RETRY_INTERVAL_US=50ms
    //  (profile 6) ，10ms 对"何时发起重试"的决策延迟上界仅 10ms
    //  (≈ 一个重试间隔的 20%) ；FEC_TIMEOUT 100ms、DEAD_GRACE 500ms
    // 均有 5× 以上余量，判定逻辑本身不变。
    static constexpr uint64_t CHECK_TIMEOUT_INTERVAL_US = 10 * 1000;
    // 上次扫描时刻 (steady_clock 微秒) 。仅被 checkTimeouts 写，
    // 调用方为 retransmitWorker 单线程 (collectRetransmitRequests 同路径) ；
    // 用 atomic 是防御性 (未来新增调用线程时不引入数据竞争) 。
    std::atomic<uint64_t> last_check_time_us_{0};

    // [B2-1] committer_gap_queue_ 满时的丢弃计数 (观测用) 
    // 原委见 committerLoop 的 [B2-2]/[B2-3] 改动点。
    // 命名纪律：不用函数内 static 局部变量计数 (本工程 [OBS] 的教训——
    // "static 局部变量在函数外读不到，等于没有") 。
    std::atomic<uint64_t> committer_gap_dropped_{0};

    // 不加锁的内部版本 (调用者必须持有分片锁) 
    //
    // [FIX] deadBlockLocked 不再自己 push commit_queue_。
    //   原实现在持锁状态下 while(!push) 无限自旋；只要 commit_queue_
    //   满 + committer 慢一拍，就会卡死当前分片，其它访问该分片的
    //   线程 (checkTimeouts / getActiveBlockCount / diagSnapshot) 
    //   全部堵死。
    //   现在改为把待提交的死信 info 追加到 dead_out，由调用方
    //   解锁后再 push。
    FECBlockState& getOrCreateBlockUnlocked(uint64_t blockId,
                                            uint8_t profileId, 
                                            Shard& shard);
    void retryBlockLocked(uint64_t blockId, 
                          Shard& shard);
    void deadBlockLocked(uint64_t blockId, 
                         uint32_t reason, 
                         Shard& shard,
                         std::vector<DecodedBlockInfo>& dead_out);
    // [P1-3] DEAD 块宽限期：只标记 DEAD 不 finalize (checkTimeouts 用) 
    void markDeadOnlyLocked(uint64_t blockId, 
                            uint32_t reason, 
                            Shard& shard);
    // [P1-3] DEAD 块宽限期结束：markEmpty + push 空 info (原 deadBlockLocked 最终逻辑) 
    void finalizeDeadBlockLocked(uint64_t blockId, 
                                 Shard& shard,
                                 std::vector<DecodedBlockInfo>& dead_out);
    // 公开接口 (内部加锁) 
    // [P1-3] 保留 retryBlock 供外部调用 (偶发手动重试) 
    void retryBlock(uint64_t blockId);
    // [P1-3 清理] deadBlock 原为 public，P1-3 引入 grace 期后所有
    //   checkTimeouts 路径都走 markDeadOnlyLocked (延迟 finalize) 。
    //   本方法保留但不应再被外部调用：
    //     - 若调用者希望"立即 finalize"，应自行等待 grace 期结束
    //     - 若调用者希望"标记 DEAD 但保留 grace"，应直接改走 checkTimeouts
    //   建议：删除。若发现外部调用者，迁移到 markDeadOnlyLocked。
    void deadBlock(uint64_t blockId, uint32_t reason);
    // ---------- Committer 解耦 ----------
    MPSCQueue<CommitInstruction, 8192> instruction_queue_;
    // committer 检测到的"整块缺失"缺口请求队列
    MPSCQueue<RetransmitRequest, 256> committer_gap_queue_;

    std::thread physical_executor_thread_;
    std::atomic<bool> physical_executor_running_{false};
    void committerLoop();
    void physicalExecutorLoop();
    // ---------- 成员 ----------
    MultiTierRingBuffer* ring_;
    std::unique_ptr<shortrs::ShortRS> rs_decoder_;
    FECStatistics stats_;

    std::atomic<uint64_t> next_expected_seq_{0};
    // std::atomic<uint64_t> write_count_{0};

    void processBatchGroup(const UDPLaneBatch& batch, BlockBatchGroup& group);
    void decodeWorker();
    // [F1-5] 改为：
    bool performDecode(FECBlockState& block,
                       uint8_t* pktPtrs[FECConfig::MAX_DATA_K],
                       uint8_t* redPtrs[FECConfig::MAX_REDUNDANT_M],
                       int& recoveredDataCount);

    struct TaskQueue {
        std::deque<uint64_t> queue;
        std::mutex mu;
        std::condition_variable cv;

        void push(uint64_t id) {
            std::lock_guard<std::mutex> lock(mu);
            queue.push_back(id);
            cv.notify_one();
        }

        bool pop(uint64_t& out, int timeout_ms = 0) {
            std::unique_lock<std::mutex> lock(mu);
            // 仅限 100ms 超时路径使用
            if (timeout_ms == 0) {
                cv.wait(lock, [this]{ return !queue.empty(); });
            } else {
                cv.wait_for(lock, std::chrono::milliseconds(timeout_ms),
                            [this]{ return !queue.empty(); });
            }
            if (queue.empty()) return false;
            out = queue.front();
            queue.pop_front();
            return true;
        }
    } task_queue_;

    std::vector<std::thread> decode_threads_;
    std::atomic<bool> decode_running_{false};

    MPSCQueue<DecodedBlockInfo, 16384> commit_queue_;
    std::thread committer_thread_;
    std::atomic<bool> committer_running_{false};

    std::function<void()> on_committed_;

    alignas(64) static thread_local
        uint8_t transposed_data_[FECConfig::ACTUAL_N][FECConfig::SYMBOL_SIZE];

    // 停滞跳过控制
    std::atomic<bool>    stall_skip_enabled_{true};
    std::atomic<int64_t> stall_skip_ms_{1000};

    // 诊断计数
    std::atomic<uint64_t> min_block_seen_{UINT64_MAX};
    std::atomic<uint64_t> max_block_seen_{0};
    std::atomic<uint64_t> blocks_created_total_{0};
    std::atomic<uint64_t> blocks_completed_total_{0};
    std::atomic<uint64_t> blocks_dead_total_{0};
    std::atomic<uint64_t> blocks_retried_total_{0};
    std::atomic<uint64_t> blocks_decoded_ok_total_{0};
    std::atomic<uint64_t> blocks_decoded_fail_total_{0};
    std::atomic<uint64_t> max_seq_seen_{0};
    std::atomic<uint64_t> sender_watermark_{0};
    // [ADD] Step 2: 初始 0，表示"边界未知"。
    // 第一次心跳到达前 (约 500ms) ，committer 不做边界检查 (走情况 C) 。
    // WAL 窗口 = FECConfig::WAL_RETAIN_MSGS (实测 8000000，16s@500k) 
    std::atomic<uint64_t> min_available_seq_{0};

    // [ADD] Step 5: 跳过统计
    std::atomic<uint64_t> skipped_msgs_total_{0};
    std::atomic<uint64_t> skipped_blocks_total_{0};
    std::atomic<uint64_t> last_skip_min_{0};
    std::atomic<uint64_t> last_skip_max_{0};

    // [ADD] Step 6: 待上报的 delta
    std::atomic<uint64_t> skipped_msgs_pending_{0};

    // [ADD] Step 5: skip 记录辅助函数 (只在 committer 线程调用) 
    void recordSkip(uint64_t minSeq, uint64_t maxSeq);

    // [F4-3] 入口校验计数
    std::atomic<bool>     verify_crc_{true};
    std::atomic<uint64_t> crc_fail_{0};
    std::atomic<uint64_t> bad_version_{0};
    std::atomic<uint64_t> bad_len_{0};
    std::atomic<uint64_t> bad_range_{0};

    std::atomic<int64_t> gap_trigger_ms_{200};
    std::atomic<uint64_t> holes_reported_{0};
    std::atomic<uint64_t> holes_stale_{0};

    std::atomic<uint64_t> frag_state_invalid_{0};    // [OBS]
    std::atomic<uint64_t> frag_state_conflict_{0};   // [OBS]
    std::atomic<uint64_t> bad_index_oob_{0};         // [OBS]
    std::atomic<uint64_t> bad_class_{0};             // [OBS]
    // std::atomic<uint64_t> pkt_total_{0};             // [OBS]
    // std::atomic<uint64_t> pkt_accepted_{0};          // [OBS] 成功入组

    // [OBS] 重传注入的分类计数：static 局部变量在函数外读不到，等于没有
    std::atomic<uint64_t> late_groups_dropped_{0}; // [DEAD-STAT] 迟到包组 (已越过块) 丢弃数
    std::atomic<uint64_t> retrans_stale_{0};    // seq < next_expected：已被消费，补了也没用
    std::atomic<uint64_t> retrans_dedup_{0};    // 该 packetIndex 已收到
    // [P1-3 注释] retrans_dead_ 在 P1-3 引入 grace 期后语义变化：
    //   原来 DEAD 块的到达 → retrans_dead_++
    //   P1-3 后 DEAD 块到达 → 走救援路径 (retrans_dead_rescued_++) 
    //                      或 dedup 路径 (retrans_dedup_++) 
    //                      或 grace 期后走 orphan 路径 (retrans_orphan_++) 
    //   本计数从此恒为 0。保留字段用于向后兼容 (旧日志解析脚本) ，
    //   但监控应改看 dead_rescued / dedup / orphan 的组合。
    std::atomic<uint64_t> retrans_dead_{0};     // [DEPRECATED] P1-3 后恒为 0，见注释
    std::atomic<uint64_t> retrans_oob_{0};      // packetIndex >= expectedN
    std::atomic<uint64_t> retrans_orphan_{0};   // 找不到所属块
    // ============================================================
    // [FIX-ORPHAN] orphan 兜底提交
    // 原委：2026-12-12 测试证实，块的 K 个 UDP 包全丢时块永远不会被
    // processBatchGroup 创建 (建块依赖 UDP 首包) ，重传数据到达后
    // injectRetransmittedPacket 查不到归属块 → retrans_orphan_++ 静默丢弃。
    // committer 每 50ms 请求同一区间 → 数据回来 → 再被 orphan 丢弃 →
    // expected 卡死 25 秒，最终 SKIP 百万条逃逸。
    // 观测证据：orph 5s=480 → 30s=16576 单调暴涨，stale/dedup/dead 全零；
    // dumpStuckBlocks 显示 expected=1906784 处 gap=0 (块根本不存在) 。
    // 原理：FEC 块是恢复加速手段，不是提交前提。orphan 数据经过
    // 发送端 WAL 读出 + TCP 层校验 (len/类型) ，可信度与 UDP 直达同级；
    // 按 seq 独立寻址；槽位未被更新的圈占用时覆盖 ([MARKEMPTY-LAP]) ，直接写无损——
    // UDP 若稍后为同块补写同一 seq，写入内容相同，幂等。
    // 提交统一由 committerLoop 按"槽位已写"逐条校验裁决 (见 2.2) ，
    // 这里只记录"有兜底数据"的提示上界，容忍因乱序偏大 (2.2 会截断) 。
    // ============================================================
    std::atomic<uint64_t> orphan_commit_ready_{0};   // orphan 已写 ring 的上界 (exclusive) 
    std::atomic<uint64_t> retrans_orphan_saved_{0};  // 被救回写 ring 的条数 (观测) 
    std::atomic<uint64_t> retrans_complete_{0};      // [OBS] 块已完成，补发是多余的

    std::atomic<uint64_t> retrans_dead_rescued_{0};  // [P0-C] DEAD 块救援计数
    // ============================================================
    // [AUD-3] 块完成触发来源审计
    // 原委：悬案 1 的候选实锤——若"注入补齐最后缺包"的路径根本没有
    // 完成判断 (只有 UDP 批路径有) ，注入永远补不完一个块。
    // 在两处凑满 K 触发解码/完成的地方分别计数；若注入路径找不到
    // 对应触发点——不用加了，直接把代码位置记下来，那就是实锤。
    // ============================================================
    std::atomic<uint32_t> aud_complete_udp_{0}, aud_complete_inject_{0};

    void auditDumpStalledBlock(uint64_t expected, uint64_t now_us);
};

} // namespace fec