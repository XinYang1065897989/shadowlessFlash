// FECBlockManager.cxx
#include "FECBlockManager.h"
#include "Logger.h"
#include <unordered_map>
#include <cstring>
#include <chrono>
#include <thread>

// [RX-PERF ①] 热路径计数器走 thread_local 聚合 (见 Probe.h) 
#define TC_ADD(id, n) ::ThreadCounters::instance().add((id), (n))

namespace {

// ============================================================
// [DECODE-PERF] 启动自检 + 回退开关
// 自检：随机数据 → ShortRS::encode 出 parity → 随机擦除 e∈{1, M/2, M} (数据/parity 位都有) 
//      → 参考实现 decode() 逐列 与 新路径 decode_block() 整块，逐字节比对，且数据位须等于原文。
// 任一不符 → g_use_decode_block=false，performDecode 回退逐列 decode() (功能不降级、只降速) 。
// 成本：K=32/M=8 一次性 ~几 ms，在 FECBlockManager 构造里 (线程启动前) 执行。
// ============================================================
std::atomic<bool> g_use_decode_block{false};

bool shortRsSelfTest(const shortrs::ShortRS& rs) {
    const int K = FECConfig::DATA_K, M = FECConfig::REDUNDANT_M, N = K + M;
    const size_t S = FECConfig::SYMBOL_SIZE;
    std::vector<uint8_t> data(static_cast<size_t>(K) * S);
    std::vector<uint8_t> parity(static_cast<size_t>(M) * S);
    uint8_t seed = 1;
    for (auto& v : data) { seed = static_cast<uint8_t>(seed * 31 + 7); v = seed; }
    std::vector<uint8_t> col(K), p(M);
    for (size_t b = 0; b < S; ++b) {
        for (int i = 0; i < K; ++i) col[i] = data[i * S + b];
        rs.encode(col.data(), p.data());
        for (int j = 0; j < M; ++j) parity[j * S + b] = p[j];
    }
    for (int e : {1, M / 2, M}) {
        std::vector<int> er;
        for (int i = 0; i < e; ++i) er.push_back((i * 7) % N);   // 7 与 N 互质 → 位置互异，覆盖数据/parity
        // 参考：逐列 decode()
        std::vector<uint8_t> ref(static_cast<size_t>(N) * S);
        std::memcpy(ref.data(), data.data(), data.size());
        std::memcpy(ref.data() + data.size(), parity.data(), parity.size());
        std::vector<uint8_t> cw(N);
        for (size_t b = 0; b < S; ++b) {
            for (int i = 0; i < N; ++i) cw[i] = ref[i * S + b];
            for (int x : er) cw[x] = 0;                               // 擦除位按调用方约定置零
            if (!rs.decode(cw.data(), er)) return false;
            for (int i = 0; i < N; ++i) ref[i * S + b] = cw[i];
        }
        // 新路径：整块 decode_block()
        std::vector<uint8_t> blk(static_cast<size_t>(N) * S);
        std::memcpy(blk.data(), data.data(), data.size());
        std::memcpy(blk.data() + data.size(), parity.data(), parity.size());
        for (int x : er) std::memset(&blk[static_cast<size_t>(x) * S], 0, S);
        if (!rs.decode_block(blk.data(), S, er)) return false;
        if (std::memcmp(blk.data(), ref.data(), blk.size()) != 0) return false;   // 两路径逐字节一致
        if (std::memcmp(blk.data(), data.data(), data.size()) != 0) return false; // 数据位等于原文
    }
    return true;
}

}

namespace fec {

alignas(64) thread_local
uint8_t FECBlockManager::transposed_data_[FECConfig::ACTUAL_N][FECConfig::SYMBOL_SIZE];

// ============================================================
// 构造 / 析构
// ============================================================
FECBlockManager::FECBlockManager(MultiTierRingBuffer* ring)
    : ring_(ring),
      /* rs_decoder_ 独占所有权；K=32/M=8 在编译期定死，ShortRS 内部矩阵只依赖这两个常量 */
      rs_decoder_(new shortrs::ShortRS(FECConfig::DATA_K, 
                                       FECConfig::REDUNDANT_M)) {
    // [OPT] 预热 gf_mul [GF 乘法表], 避免首次 decode 时 200us 构造抖动
    (void)shortrs::gf_mul_table();
    // [DECODE-PERF] 启动自检 decode_block；失败回退逐列 decode()
    {
        const bool ok = shortRsSelfTest(*rs_decoder_);
        g_use_decode_block.store(ok, std::memory_order_relaxed);
        if (ok) {
            LOG_INFO("[DECODE-PERF] decode_block 自检通过 (K=%d M=%d)", FECConfig::DATA_K, FECConfig::REDUNDANT_M);
        } else {
            LOG_ERROR("[DECODE-PERF] decode_block 自检失败，回退逐列 decode()");
        }
    }

    startDecodeThreads(std::min(4, std::max(1, static_cast<int>(std::thread::hardware_concurrency()) - 2)));
    // ★ 修复：不再在构造函数里启动 committer / physicalExecutor。
    // 原因：physicalExecutorLoop 读 on_committed_，而外部 setCommitNotifier
    // 可能在构造返回后才调用。如果线程先跑，on_committed_ 会被
    // "一边读一边写"，std::function 内部指针撕裂 → segfault。
    // 现在改由 NetReceiver::start() 显式调用 startCommitter +
    // startPhysicalExecutor。调用时序保证：setCommitNotifier 一定在
    // NetReceiver::start 之前由 main 完成。
    // // startCommitter();
    // // startPhysicalExecutor();
}

FECBlockManager::~FECBlockManager() {
    stopPhysicalExecutor();
    stopCommitter();
    stopDecodeThreads();
}

void FECBlockManager::startDecodeThreads(int num_threads) {
    if (decode_running_.load(std::memory_order_relaxed)) return;
    if (num_threads <= 0) {
        auto pool = CorePlanner::instance().acquirePool(
            CoreRole::DECODE_POOL, "fec-decode");
        num_threads = pool.empty() ? 4 : (int)pool.size();
        if (num_threads > 16) num_threads = 16;
        if (num_threads < 1) num_threads = 1;
    }
    decode_running_.store(true, std::memory_order_relaxed);
    decode_threads_.reserve(num_threads);
    for (int i = 0; i < num_threads; ++i) {
        decode_threads_.emplace_back(&FECBlockManager::decodeWorker, this);
        set_thread_name(decode_threads_.back().native_handle(), "fec-dec%d", i);
    }
}

void FECBlockManager::stopDecodeThreads() {
    bool expected = true;
    if (!decode_running_.compare_exchange_strong(expected, false)) return;
    task_queue_.cv.notify_all();
    for (auto& th : decode_threads_) {
        if (th.joinable()) th.join();
    }
    decode_threads_.clear();
}

void FECBlockManager::startCommitter() {
    if (committer_running_.exchange(true)) return;
    committer_thread_ = std::thread(&FECBlockManager::committerLoop, this);
    set_thread_name(committer_thread_.native_handle(), "fec-commit");
    LOG_INFO("Committer 线程启动");
}

void FECBlockManager::stopCommitter() {
    if (!committer_running_.exchange(false)) return;
    if (committer_thread_.joinable()) committer_thread_.join();
    LOG_INFO("Committer 线程停止");
}

void FECBlockManager::startPhysicalExecutor() {
    LOG_INFO("PhysicalExecutor startPhysicalExecutor called");
    if (physical_executor_running_.exchange(true)) {
        LOG_DEBUG("PhysicalExecutor already running, return");
        return;
    }
    LOG_INFO("PhysicalExecutor creating thread");
    physical_executor_thread_ = std::thread(&FECBlockManager::physicalExecutorLoop, this);
    set_thread_name(physical_executor_thread_.native_handle(), "fec-phys");
}

void FECBlockManager::stopPhysicalExecutor() {
    if (!physical_executor_running_.exchange(false)) return;
    if (physical_executor_thread_.joinable()) {
        physical_executor_thread_.join();
    }
    LOG_INFO("PhysicalExecutor 线程停止");
}

FECBlockState& FECBlockManager::getOrCreateBlockUnlocked(
    uint64_t blockId, 
    uint8_t profileId, 
    Shard& shard) {
    auto it = shard.blocks.find(blockId);
    if (it != shard.blocks.end()) return it->second;
    FECBlockState newBlock(blockId, profileId);
    auto result = shard.blocks.emplace(blockId, std::move(newBlock));
    blocks_created_total_.fetch_add(1, std::memory_order_relaxed);
    // [B1-3] 活跃计数唯一增加点 (契约见 Shard::live_blocks_ 注释) 
    shard.live_blocks_.fetch_add(1, std::memory_order_relaxed);
    return result.first->second;
}

void FECBlockManager::retryBlockLocked(uint64_t blockId, Shard& shard) {
    auto it = shard.blocks.find(blockId);
    if (it == shard.blocks.end()) return;
    auto& block = it->second;

    // [MODIFIED] W1: 保留已接收状态。原实现 memset 清空 receivedMask / dataLens /
    // receivedDataCount / receivedRedundantCount 是错的——重试只请求缺失部分，已收到
    // 的包必须保留；否则补齐后 receivedDataCount < expectedK，块永远到不了 isComplete，
    // 重试耗尽后 DEAD，大范围丢块。inject 路径有 receivedMask 去重，保留 mask 不会
    // 重复计入；dataLens 保留无害，重传到达会覆盖。isFillerMask 本就未清空。

    block.retryCount++;
    block.lastRetryTimeUs = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();

    block.state = FECBlockState::RETRY;
    stats_.blocksRetried.fetch_add(1);
    blocks_retried_total_.fetch_add(1, std::memory_order_relaxed);

    LOG_DEBUG(5000, "retryBlock: blockId=%llu, minSeq=%llu, maxSeq=%llu, retryCount=%d",
              (unsigned long long)blockId,
              (unsigned long long)block.minSeq,
              (unsigned long long)block.maxSeq,
              block.retryCount);
}

void FECBlockManager::deadBlockLocked(uint64_t blockId, uint32_t reason,
                                       Shard& shard,
                                       std::vector<DecodedBlockInfo>& dead_out) {
    auto it = shard.blocks.find(blockId);
    if (it == shard.blocks.end()) return;
    auto& block = it->second;
    block.state = FECBlockState::DEAD;
    block.deadReason = reason;

    blocks_dead_total_.fetch_add(1, std::memory_order_relaxed);

    LOG_DEBUG(1000, "[DEAD] block=%llu minSeq=%llu maxSeq=%llu reason=%u retryCount=%d",
              (unsigned long long)blockId,
              (unsigned long long)block.minSeq,
              (unsigned long long)block.maxSeq,
              reason,
              block.retryCount);

    const uint64_t floor = next_expected_seq_.load(std::memory_order_acquire);
    // ============================================================
    // [F7-1] 死块必须给缺失位置占空位
    //
    //   原实现只推一条 validCount=0 的空 info，committer 随后
    //   expected = maxSeq + 1，于是 ring 上这些 seq 的槽位保持上一圈的
    //   残值：消费者读到 slot.seq != rseq → 走"物理覆盖"分支 → 跳到写水位，
    //   把这块里"已经收到并写好的有效消息"以及期间提交的后续块全部丢掉。
    //
    //   同一个概念在 COMMITTER-SKIP-WAL 路径里已经用 markEmpty 处理过
    //    (见 committerLoop) ，这里补齐，保持一致。
    //
    // 只占"确实没有内容"的位置：
    // - receivedMask[i] == 1 的已收到数据必须原样保留；
    // - isFillerMask[i] 的 filler 直接跳过：这些位置全部落在 maxSeq 之外
    //    ([actualK(), expectedK)，[Q2-R1] 学到范围时预置) ，不属于本块的
    //   ring 职责——下一块的数据会去写那些槽位，本块的水位也永远推不到
    //   那里。旧表述"filler 在收包时已写 len=0"随 [Q2-R3] 作废
    //    (filler 收包时不再写 ring) 。
    // - 其余 (真缺失) 才 markEmpty。
    //
    // 顺序安全 (按 [P0-C] 救援语义更新) ：块已置 DEAD，此后到达的重传包
    // 不再被直接丢弃，而是走 injectRetransmittedPacket(Batch) 的 DEAD
    // 救援分支——对缺失位置 writeAt 覆盖刚占的空位并置 receivedMask；
    // 本函数与 finalize 的占位循环都会跳过 receivedMask[i]==1 的位置，
    // 两者不冲突。救援不触发 decode/重新提交 (本函数的空 info 已把水位
    // 推过整块) ，被救回的数据能否被读到取决于消费者是否已越过该区间
    // ——与 P0-C 原始语义一致。
    // ============================================================
    uint64_t hole_count = 0;
    for (int i = 0; i < block.expectedK; ++i) {
        if (block.receivedMask[i] || block.isFillerMask[i]) continue;
        hole_count += ring_->markEmptyIfVacant(block.minSeq + static_cast<uint64_t>(i), floor) ? 1 : 0;
    }

    if (hole_count > 0) {
        LOG_DEBUG(1000, "[DEAD] block=%llu 占空位 %llu 条 (消费者可正常前进) ",
                  (unsigned long long)block.minSeq,
                  (unsigned long long)hole_count);
    }

    DecodedBlockInfo info{};
    info.blockId = block.blockId;
    info.minSeq = block.minSeq;
    info.maxSeq = block.maxSeq;
    info.validCount = 0;
    dead_out.push_back(std::move(info));

    PROBE_RECORD(PROBE_COMMIT_SKIP, block.minSeq, block.maxSeq);
    LOG_DEBUG(5000, "发送死信空块: blockId=%llu, minSeq=%llu, maxSeq=%llu",
              (unsigned long long)block.blockId,
              (unsigned long long)block.minSeq,
              (unsigned long long)block.maxSeq);
}

// ============================================================
// [P1-3] markDeadOnlyLocked —— 只标记 DEAD 状态，不 finalize
//   用于 checkTimeouts 路径：DEAD 块进入宽限期，允许重传救援
// ============================================================
void FECBlockManager::markDeadOnlyLocked(uint64_t blockId, uint32_t reason,
                                           Shard& shard) {
    auto it = shard.blocks.find(blockId);
    if (it == shard.blocks.end()) return;
    auto& block = it->second;
    if (block.state == FECBlockState::DEAD) return;   // 幂等
    block.state = FECBlockState::DEAD;
    block.deadReason = reason;
    block.dead_at = std::chrono::steady_clock::now();

    blocks_dead_total_.fetch_add(1, std::memory_order_relaxed);

    LOG_DEBUG(1000, "[DEAD-MARK] block=%llu minSeq=%llu maxSeq=%llu "
              "reason=%u retryCount=%d (进入宽限期 %d ms) ",
              (unsigned long long)blockId,
              (unsigned long long)block.minSeq,
              (unsigned long long)block.maxSeq,
              reason, block.retryCount,
              FECConfig::DEAD_GRACE_US / 1000);
}

// ============================================================
// [P1-3] finalizeDeadBlockLocked —— DEAD 块宽限期结束
//   原 deadBlockLocked 的最终逻辑 (markEmpty + push 空 info) ，
//   从 deadBlockLocked 分离出来
// ============================================================
void FECBlockManager::finalizeDeadBlockLocked(
        uint64_t blockId, Shard& shard,
        std::vector<DecodedBlockInfo>& dead_out) {
    auto it = shard.blocks.find(blockId);
    if (it == shard.blocks.end()) return;
    auto& block = it->second;
    const uint64_t floor = next_expected_seq_.load(std::memory_order_acquire);
    uint64_t hole_count = 0;
    // 占位逻辑与 deadBlockLocked 的 [F7-1] 完全一致 (宽限期到期后的
    // 最终占位) ；filler 跳过的理由见那边的注释 ([SYN-2]) 。
    for (int i = 0; i < block.expectedK; ++i) {
        if (block.receivedMask[i] || block.isFillerMask[i]) continue;
        hole_count += ring_->markEmptyIfVacant(block.minSeq + static_cast<uint64_t>(i), floor) ? 1 : 0;
    }

    if (hole_count > 0) {
        LOG_DEBUG(1000, "[DEAD-FINAL] block=%llu 占空位 %llu 条 (消费者可正常前进) ",
                  (unsigned long long)block.minSeq,
                  (unsigned long long)hole_count);
    }

    DecodedBlockInfo info{};
    info.blockId = block.blockId;
    info.minSeq = block.minSeq;
    info.maxSeq = block.maxSeq;
    info.validCount = 0;
    dead_out.push_back(std::move(info));

    PROBE_RECORD(PROBE_COMMIT_SKIP, block.minSeq, block.maxSeq);
    LOG_DEBUG(5000, "发送死信空块: blockId=%llu, minSeq=%llu, maxSeq=%llu",
              (unsigned long long)block.blockId,
              (unsigned long long)block.minSeq,
              (unsigned long long)block.maxSeq);
}

void FECBlockManager::retryBlock(uint64_t blockId) {
    size_t idx = shardIndex(blockId);
    auto& shard = shards_[idx];
    std::lock_guard<std::mutex> lock(shard.mutex);
    retryBlockLocked(blockId, shard);
}

void FECBlockManager::deadBlock(uint64_t blockId, uint32_t reason) {
    size_t idx = shardIndex(blockId);
    auto& shard = shards_[idx];

    // [FIX] 收集 → 解锁 → 再 push。
    std::vector<DecodedBlockInfo> dead_infos;
    {
        std::lock_guard<std::mutex> lock(shard.mutex);
        deadBlockLocked(blockId, reason, shard, dead_infos);
    }
    for (auto& info : dead_infos) {
        while (!commit_queue_.push(std::move(info))) {
            CPU_PAUSE();
        }
    }
}

FECBlockState::State FECBlockManager::getBlockState(uint64_t blockId) {
    size_t idx = shardIndex(blockId);
    auto& shard = shards_[idx];
    std::lock_guard<std::mutex> lock(shard.mutex);
    auto it = shard.blocks.find(blockId);
    if (it == shard.blocks.end()) return FECBlockState::DEAD;
    return it->second.state;
}

bool FECBlockManager::getBlockSeqRange(uint64_t blockId,
                                        uint64_t& begin, uint64_t& end) {
    size_t idx = shardIndex(blockId);
    auto& shard = shards_[idx];
    std::lock_guard<std::mutex> lock(shard.mutex);
    auto it = shard.blocks.find(blockId);
    if (it == shard.blocks.end()) return false;
    const auto& block = it->second;
    // [Q2-W2] 哨兵 → 显式标志。旧哨兵对真实块 [0,0] 误判 false，
    // 调用方 (缺口探测等) 拿不到它的范围；标志判断两者都正确。
    //  (正常情况下块创建即学范围，本判断是防御性保留。) 
    if (!block.filler_premarked) return false;
    begin = block.minSeq;
    end = block.maxSeq + 1;
    return true;

}

// ============================================================
// getMissingDataSeqRanges —— 收集数据包缺口并压缩成连续区间
// ============================================================
void FECBlockManager::getMissingDataSeqRanges(uint64_t blockId, std::vector<RetransmitRequest>& out) {

    size_t idx = shardIndex(blockId);
    auto& shard = shards_[idx];
    std::lock_guard<std::mutex> lock(shard.mutex);

    auto it = shard.blocks.find(blockId);
    if (it == shard.blocks.end()) return;
    const auto& block = it->second;

    // [Q2-W3] 哨兵 → 显式标志 (理由同 getBlockSeqRange [Q2-W2]) 。
    // 顺带修正：真实块 [0,0] 缺失时过去在这里直接早退、从不请求重传，
    // 只能干等到 DEAD；现在能正常给出 [0,1) 的缺口请求。
    if (!block.filler_premarked) return;
    if (block.expectedK == 0) return;

    // 遍历 [0, expectedK) 数据包位置，扫描缺口并压缩区间。
    //   missing 定义：不是 filler 且未收到。
    //   seq 映射：seq = block.minSeq + i。
    bool in_gap = false;
    uint64_t gap_begin = 0;

    for (int i = 0; i < block.expectedK; ++i) {
        bool missing = !block.isFillerMask[i] && !block.receivedMask[i];
        uint64_t seq = block.minSeq + static_cast<uint64_t>(i);

        if (missing) {
            if (!in_gap) {
                gap_begin = seq;
                in_gap = true;
            }
        } else if (in_gap) {
            out.push_back({gap_begin, seq});
            in_gap = false;
        }
    }
    if (in_gap) {
        out.push_back({gap_begin,
                       block.minSeq + static_cast<uint64_t>(block.expectedK)});
    }
}

size_t FECBlockManager::getActiveBlockCount() {
    size_t count = 0;
    for (auto& shard : shards_) {
        std::lock_guard<std::mutex> lock(shard.mutex);
        for (const auto& kv : shard.blocks) {
            if (kv.second.state != FECBlockState::DEAD &&
                kv.second.state != FECBlockState::COMPLETE) {
                count++;
            }
        }
    }
    return count;
}

void FECBlockManager::onBatchReceived(const UDPLaneBatch& batch, int packetCount) {
    if (packetCount <= 0) return;

    std::unordered_map<uint64_t, BlockBatchGroup> groups;
    groups.reserve(16);

    for (int i = 0; i < packetCount; ++i) {
        TC_ADD(ThreadCounters::TC_FEC_PKT_TOTAL, 1);   // [OBS] 守恒基数
        // [F4-1b] 报文短于协议头：拒收。下方长度自校验对 actual==0 豁免，零长度报文会
        // 以缓冲区上一轮残留的合法头被当作包处理 (掩码去重能兜底，但不应依赖) 。
        if (batch.msgs[i].msg_len < static_cast<uint32_t>(sizeof(PacketHeader))) {
            bad_len_.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        const PacketHeader* hdr = batch.getHeader(i);
        const uint16_t packetIndex = hdr->packetIndex;
        const bool isRedundant = flagIsRedundant(hdr->flags);
        const bool isFiller = flagIsFiller(hdr->flags);
        // ============================================================
        // [F4-1] UDP 入口校验
        //
        //   背景：发送端在 NetSender::UDPSwiftTXLane 里认真算了
        //     hdr->crc = crc32_calc(payload, packetLen)
        //     hdr->version = FECConfig::PROTOCOL_VERSION
        //   但接收端从未校验 (NetReceiver 的 crc_fail_ 计数器一次都没
        //   fetch_add 过) 。后果分三层：
        //
        //   1) 静默脏数据：链路误码/payload 位翻转会被当成正常消息投递，
        //      FEC 只能发现"少了一列"，发现不了"某一列内容是错的"。
        //   2) 内存破坏：packetIndex 是 uint16_t，下游直接索引
        //      receivedMask[ACTUAL_N=40] / dataLens[MAX_DATA_K]，
        //      一个 packetIndex=100 的畸形包就会写出数组边界。
        //   3) 块跨度伪造：maxSeq 来自首包，伪造成超大值会把 expectedK
        //      撑出数组范围。
        //
        //   校验放在这里而不是 UDPSwiftRXLane：这是所有 UDP 包进入 FEC 的
        //   唯一闸口 (含单播回退分支) ，一次覆盖全部路径；且 packetIndices
        //   是 batch 内下标，压包 (compaction) 会打乱它，这里直接 continue
        //   最安全。
        //
        //   分层策略：
        //     - version/len/index/跨度：无条件校验 (内存安全) 
        //     - crc：默认校验，可信内网可用 setVerifyCrc(false) 关掉
        // ============================================================
        if (hdr->version != PROTOCOL_VERSION) {
            bad_version_.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        if (hdr->packetIndex >= static_cast<uint16_t>(FECConfig::ACTUAL_N)) {
            bad_index_oob_.fetch_add(1, std::memory_order_relaxed);   // [OBS]
            continue;
        }
        // [B-2] 交叉校验：数据包的 index 必须落在 [0, DATA_K)，
        //       冗余包的 index 必须落在 [DATA_K, K+M)。
        //       只判 < ACTUAL_N 会放过"数据包 index=35"这种畸形组合，
        //       它会被写到 minSeq+35 —— 正好是下一块的数据槽，
        //       等于把 F2 修掉的冲突重新引回来。
        if (isRedundant
                ? (hdr->packetIndex < FECConfig::DATA_K ||
                   hdr->packetIndex - FECConfig::DATA_K >= FECConfig::REDUNDANT_M)
                : (hdr->packetIndex >= FECConfig::DATA_K)) {
            bad_class_.fetch_add(1, std::memory_order_relaxed);       // [OBS]
            continue;
        }
        // [B-1] 有效长度推导：只算一次，供"线长自校验 / CRC / group.lens"三处复用。
        //   冗余包显式按 SYMBOL 处理 —— 否则会依赖 lastFragLen=0 的巧合
        //    (冗余包的 packetIndex & 31 恰好落在数据位上) 。
        const bool isLastFrag = ((hdr->endMask >> (packetIndex & 31u)) & 1u) != 0;
        const uint32_t effLen =
              isFiller    ? 0u
            : isRedundant ? static_cast<uint32_t>(FECConfig::SYMBOL_SIZE)
            : isLastFrag  ? (hdr->lastFragLen ? hdr->lastFragLen
                                              : static_cast<uint32_t>(FECConfig::SYMBOL_SIZE))
                          : static_cast<uint32_t>(FECConfig::SYMBOL_SIZE);
        const uint32_t actual = batch.msgs[i].msg_len;
        if (actual > 0 &&
            actual != static_cast<uint32_t>(sizeof(PacketHeader)) + effLen) {
            bad_len_.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        if (hdr->maxSeq < hdr->minSeq ||
            (hdr->maxSeq - hdr->minSeq + 1) >
                static_cast<uint64_t>(FECConfig::DATA_K)) {
            bad_range_.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        if (effLen > 0 && verify_crc_.load(std::memory_order_relaxed)) {
            const uint32_t c = crc32_calc(batch.getPayload(i), effLen);
            if (c != hdr->crc) {
                crc_fail_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
        }

        // [B-2] 与 endMask 交叉校验：fragState 说"我是末片"，endMask 本位却说"不是"，
        //   或反过来 —— 两者必须一致。冲突时以丢片处理：宁可少一条消息，
        //   也不能拼出一条长度对、内容错的消息 (那种错误在业务侧完全看不出来) 。
        if (!isRedundant && !isFiller) {
            // [B-2] 分片状态合法性：只有 0~3 有定义；0xFF 是"不可信"，不应该出现在网络上
            //    (它是接收端本地给恢复片打的标) ，收到就说明对端版本/内存有问题。 
            if (hdr->fragState > FRAG_LAST) { 
                frag_state_invalid_.fetch_add(1, std::memory_order_relaxed);
                continue; 
            }
            const bool endBit  = ((hdr->endMask >> (packetIndex & 31u)) & 1u) != 0;
            const bool stateIs = (hdr->fragState == FRAG_LAST ||
                                  hdr->fragState == FRAG_SINGLE);
            if (endBit != stateIs) { 
                frag_state_conflict_.fetch_add(1, std::memory_order_relaxed);
                continue; 
            }
        }

        const uint64_t blockId = hdr->minSeq;

        auto it = groups.find(blockId);
        if (it == groups.end()) {
            BlockBatchGroup g;
            g.blockId = blockId;
            g.profileId = flagProfileId(hdr->flags);
            g.packetCount = 0;
            groups.emplace(blockId, std::move(g));   // 原来是 g
            it = groups.find(blockId);
        }

        BlockBatchGroup& group = it->second;

        // [防御] packetCount 越界检查
        //   原委：同一 batch 内可能因重复包/畸形包导致同块包数超上限，
        //   packetIndices[64] 会被越界写。正常网络不会触发，但开源代码应防御。
        if (group.packetCount >= static_cast<int>(FECConfig::UDP_RECV_BATCH_SIZE)) {
            bad_class_.fetch_add(1, std::memory_order_relaxed);
            LOG_WARN(1000, "[FEC-IN] blockId=%llu packetCount 已达上限 %d，丢弃多余包",
                    (unsigned long long)group.blockId,
                    static_cast<int>(FECConfig::UDP_RECV_BATCH_SIZE));
            continue;
        }
        
        const int idx = group.packetCount;
        group.packetIndices[idx] = i;
        group.isRedundant[idx] = isRedundant;
        group.isFiller[idx] = isFiller;
        group.lens[idx] = static_cast<uint16_t>(effLen);
        group.seqs[idx] = hdr->minSeq + packetIndex;
        group.packetIndexes[idx] = packetIndex;
        group.fragStates[idx] = hdr->fragState;
        TC_ADD(ThreadCounters::TC_FEC_PKT_ACCEPTED, 1);   // [OBS] 通过全部校验、成功入组
        group.packetCount++;
    }

    for (auto& kv : groups) {
        const uint64_t bid = kv.first;

        uint64_t prev = min_block_seen_.load(std::memory_order_relaxed);
        while (bid < prev &&
               !min_block_seen_.compare_exchange_weak(
                   prev, bid, std::memory_order_relaxed)) {}

        uint64_t prev2 = max_block_seen_.load(std::memory_order_relaxed);
        while (bid > prev2 &&
               !max_block_seen_.compare_exchange_weak(
                   prev2, bid, std::memory_order_relaxed)) {}

        processBatchGroup(batch, kv.second);
    }
}

void FECBlockManager::processBatchGroup(const UDPLaneBatch& batch,
                                         BlockBatchGroup& group) {
    size_t idx = shardIndex(group.blockId);
    auto& shard = shards_[idx];

    std::unique_lock<std::mutex> lock(shard.mutex);
    // ============================================================
    // [DEAD-STAT] 迟到包不得复活已回收的块
    // 原委：块的 32 个数据包落在同一收包批 → 当批评码完成 → committer
    // 越过 → [BLOCK-LEAK] 回收；其 parity (idx 32..39) 若跨到下一批
    // (批界落在 parity 区的概率 8/256) ，~3.3ms 后到达时块已不在表里，
    // getOrCreate 会"复活"一个只带 parity 的幻影块——数据位永远填不满，
    // 必成陈旧 → stale cleanup 计为 dead。500k 实测 dead=7032 =
    // created − 发送块数，而 delivered=30M−896：一条数据没丢。
    // 后果：dead/created 口径被污染，active 含幻影，每 10ms 多扫废块。
    // 原理：committer 已越过本块 (next_exp > maxSeq) ⇒ 数据已交付或已
    // 放弃，迟到包没有可填补的块——不建块、不处理。仅对"块不存在"生效，
    // 已有块 (含 Accumulating 中) 照旧。竞态：next_exp 读到陈旧值
    // (committer 正要越过) → 块被建、变陈旧、走 [BLOCK-LEAK]/stale
    // 清理，与改前一致，无损。
    // ============================================================
    const PacketHeader* firstHdr = batch.getHeader(group.packetIndices[0]);
    if (shard.blocks.find(group.blockId) == shard.blocks.end() &&
        next_expected_seq_.load(std::memory_order_acquire) > firstHdr->maxSeq) {
        const uint64_t c = late_groups_dropped_.fetch_add(1, std::memory_order_relaxed);
        if (c < 5 || c % 10000 == 0) {
            LOG_DEBUG("[DEAD-STAT] 迟到包组 block=%llu (committer 已越过) 不建块 (count=%llu)",
                (unsigned long long)group.blockId, (unsigned long long)(c + 1));
        }
        return;
    }
    FECBlockState* block = &getOrCreateBlockUnlocked(group.blockId, group.profileId, shard);

    if (block->state == FECBlockState::COMPLETE ||
        block->state == FECBlockState::DEAD) {
        return;
    }

    const uint64_t minSeq = firstHdr->minSeq;
    const uint64_t maxSeq = firstHdr->maxSeq;

    // [Q2-W1] 门控从 (0,0) 哨兵改为显式标志 filler_premarked。
    // 原哨兵的缺陷：真实块 [0,0] (第一块恰好单条消息) 的 minSeq/maxSeq
    // 恰好都是 0，哨兵把它误判为"未学到范围"——本分支每次都重入
    //  (幂等但糊涂) ，且三处读者 (见 [Q2-W2/W3/W4]) 对它全部误判。
    // 显式标志让"范围已学"成为唯一真相源。
    if (!block->filler_premarked) {
        block->minSeq = minSeq;
        block->maxSeq = maxSeq;
        // [RECOVER-FRAGSTATE] 学范围的同时记下块级分片元数据：恢复位的 fragState/len
        // 住在包头、不在 RS 保护范围内，只能从块级字段推导 (见 performDecode 回写处) 。
        block->endMask = firstHdr->endMask;
        block->lastFragLen = firstHdr->lastFragLen;
        // ========================================================
        // [Q2-R1] 预置 filler 掩码： filler 位置 [actualK(), expectedK)
        // 在学到 minSeq/maxSeq 的此刻就按构造确定，无需等包到达。
        //
        // 改动原委：旧 isFillerMask 语义 = "该 filler 包已到达"，引发三个
        // 连锁缺陷——a) 丢失 filler 被当成数据擦除吃掉 M 预算 (见头部
        // [Q2-R7c]) ；b) filler seq 混进重传请求，而那区间属于下一块，
        // 多为 WAL hole，白白消耗 TCP 带宽与 token；c) decodeWorker/
        // performDecode 会把丢失 filler "恢复"成全零符号、按
        // len=SYMBOL_SIZE 写进下一块地盘的槽位 (见 [Q2-R3]) 。
        //
        // 改动原理：掩码预置后，所有以 isFillerMask 为滤网的既有路径——
        // getErasures / getMissingDataSeqRanges / collectStuckBlocks 的
        // missing 列表 / deadBlock 与 finalize 的 markEmpty 循环 /
        // performDecode 的转置清零与回写跳过——全部自动正确，零改动。
        // 例如 [F7-1] 的 markEmpty 循环从此天然钳在真实区间内，
        // 不再扫进 maxSeq 之后的下一块地盘。
        //
        // 安全性：onBatchReceived 的 bad_range 校验保证 1 ≤ actualK ≤
        //   expectedK，循环界合法；本段由 filler_premarked 门控，
        //   每个块只执行一次。
        // ========================================================
        const int ak = block->actualK();
        for (int i = ak; i < block->expectedK; ++i) {
            block->isFillerMask[i] = true;
        }

        uint64_t cur_max = max_seq_seen_.load(std::memory_order_relaxed);
        while (block->maxSeq > cur_max && !max_seq_seen_.compare_exchange_weak(
                    cur_max, block->maxSeq, std::memory_order_relaxed)) {}

        // [Q2-W1] 标志最后置位：为真时，范围与掩码保证都已就绪。
        block->filler_premarked = true;
    } else if (block->minSeq != minSeq || block->maxSeq != maxSeq) {
        static std::atomic<uint64_t> mismatch_counter{0};
        uint64_t cnt = mismatch_counter.fetch_add(1);
        if (cnt < 1 || cnt % 100 == 0) {
            LOG_WARN(1000, "块 %llu 内 min/max 不一致 (count=%llu)",
                     (unsigned long long)group.blockId,
                     (unsigned long long)cnt);
        }
    }

    struct WriteInfo {
        uint64_t seq;
        const void* data;
        uint32_t len;
        uint8_t  fragState;      // [B-2]
    };
    WriteInfo writes[FECConfig::UDP_RECV_BATCH_SIZE];
    int write_count = 0;

    for (int i = 0; i < group.packetCount; ++i) {
        const uint16_t packetIndex = group.packetIndexes[i];
        const uint64_t realSeq = block->minSeq + packetIndex;
        const bool isRedundant = group.isRedundant[i];
        const bool isFiller    = group.isFiller[i];

        // 同一包可能既从 UDP、又从重传到达，掩码去重
        if (block->receivedMask[packetIndex]) continue;

        if (!isRedundant) {
            block->receivedMask[packetIndex] = 1;   // 保留：到达语义 + 去重依据
            if (isFiller) {
                // ====================================================
                // [Q2-R2] receivedDataCount 只计真实数据包。
                //   原实现 filler 也 ++，计数器成了"数据 + 已到 filler"的
                //   混合体，isComplete/isRecoverable 无法从计数器导出，
                //   只能靠 O(N) 掩码循环。
                //
                // [Q2-R3] 不再把 {realSeq, len=0} 写进 ring。
                //   原注释的理由是"空洞位也要占住 seq，消费者才能正常前进"
                //   ——对 [minSeq, maxSeq] 区间内的真空洞成立 (那是 markEmpty
                //   的职责) ，但 filler 位置的 realSeq = minSeq + packetIndex
                //   严格大于 maxSeq，落在下一块的数据槽区间：
                //     a) 水位闸门：commitBatch 只推进到本块 maxSeq+1，
                //        消费者永远读不到 maxSeq 之后的槽位，"占位"没有读者；
                //     b) 覆盖竞争：filler 与下一块数据经 blockId%4 路由走
                //        不同 socket，跨 socket 到达无序——filler 后到时
                //        writeAt 会用 len=0 空槽覆盖下一块的真数据，且
                //        slot.seq 写的是合法值，静默丢消息、缺口检测不可见；
                //     c) 旧路径下丢失 filler 经 performDecode 回写还会以
                //        len=SYMBOL_SIZE 落一个全零"消息"进下一块地盘。
                //   改后这些槽位完全归下一块的数据所有。
                // ====================================================
            } else {
                // [Q2-R2] 计数移入真数据分支
                block->receivedDataCount++;
                block->dataLens[packetIndex] = group.lens[i];
                block->fragStates[packetIndex] = group.fragStates[i];
                writes[write_count++] = {
                    realSeq,
                    batch.getPayload(group.packetIndices[i]),
                    group.lens[i],
                    group.fragStates[i]
                };
            }
        } else {
            // ========================================================
            // [F2-2] 冗余符号不再写 ring
            //
            //   原来这里也往 writes[] 里塞一条 {realSeq=minSeq+packetIndex, ...}，
            //   解锁后执行 ring_->writeAt。K=32/M=8 时 realSeq 落在
            //   [minSeq+32, minSeq+40)，正好是下一块的前 8 个数据槽，导致：
            //     a) 下一块的真实数据被 parity 覆盖 (解码失败) ；
            //     b) parity 被下一块的数据覆盖 (本块解码失败) ；
            //     c) 若消费者先读到，256B 的校验符号被当成业务消息投出。
            //   现在 parity 只进块内私有缓冲，ring 里只有"要投递的数据"。
            // ========================================================
            block->receivedMask[packetIndex] = 1;
            block->receivedRedundantCount++;
            block->storeRedundant(packetIndex,
                                  batch.getPayload(group.packetIndices[i]),
                                  group.lens[i]);
        }
    }

    bool trigger_decode = false;
    // [Q2-R4] 触发条件：isComplete() || (hasEnough && isRecoverable)
    //              → isRecoverable() 单独裁决。
    //   a) hasEnoughForDecode 退役 ([Q2-R5]，尾部块过闸问题见头部注释) ；
    //   b) isComplete ⟹ isRecoverable (receivedRedundantCount ≥ 0) ，
    //      完整块仍照旧进任务队列——performDecode 首行 isComplete()
    //      早退 true，路径与原先完全一致；
    //   c) 仅 Accumulating 态转移的守卫保留：RETRY 态块两条入口 (UDP 迟到补齐 / inject) 都可转 DECODING，对称。
    if (block->isRecoverable()) {
        if (block->state == FECBlockState::Accumulating || block->state == FECBlockState::RETRY) {
            block->state = FECBlockState::DECODING;
            trigger_decode = true;

            aud_complete_udp_.fetch_add(1, std::memory_order_relaxed);   // [AUD-3]
        }
    }

    lock.unlock();

    // 只有数据包/filler 需要落地；parity 已在上面写入块内缓冲
    for (int i = 0; i < write_count; ++i) {
        ring_->writeAt(writes[i].seq, writes[i].data, writes[i].len, writes[i].fragState);
        TC_ADD(ThreadCounters::TC_RING_WRITE, 1);
    }

    if (trigger_decode) {
        PROBE_RECORD(PROBE_FEC_GROUP, minSeq,
                     group.blockId | (group.packetCount << 16));
        LOG_DEBUG(5000, "[FEC] block=%llu trigger decode",
                  (unsigned long long)group.blockId);
        task_queue_.push(group.blockId);
    }
}

void FECBlockManager::decodeWorker() {
    static std::atomic<int> dec_idx{0};
    int my_idx = dec_idx.fetch_add(1, std::memory_order_relaxed);

    auto pool = CorePlanner::instance().acquirePool(
        CoreRole::DECODE_POOL, "fec-decode");
    if (!pool.empty()) {
        int core = pool[my_idx % pool.size()];
        pin_thread_to_core(core);
    }

    while (decode_running_.load(std::memory_order_relaxed)) {
        uint64_t blockId;
        if (!task_queue_.pop(blockId, 100)) continue;

        LOG_DEBUG(5000, "decodeWorker got blockId=%llu", (unsigned long long)blockId);

        size_t idx = shardIndex(blockId);
        auto& shard = shards_[idx];
        FECBlockState* block = nullptr;
        {
            std::lock_guard<std::mutex> lock(shard.mutex);
            auto it = shard.blocks.find(blockId);
            if (it == shard.blocks.end()) continue;
            if (it->second.state != FECBlockState::DECODING) continue;
            block = &it->second;
        }

        uint8_t* pktPtrs[FECConfig::MAX_DATA_K] = {nullptr};
        uint8_t* redPtrs[FECConfig::MAX_REDUNDANT_M] = {nullptr};

        for (int i = 0; i < block->expectedK; ++i) {
            if (!block->isFillerMask[i] && block->receivedMask[i]) {
                const uint64_t s = block->minSeq + static_cast<uint64_t>(i);
                // ============================================================
                // [DECODER-SLOT-CHECK] 以槽位发布序为准，不只看掩码
                // 原委：processBatchGroup 锁内置掩码、解锁后才 writeAt；解码器无锁
                // 读掩码时，迟到包可能"账已记、槽未写"——按掩码把未落槽的列当已知列，
                // RS 擦除解码没有检错能力，会用错误已知列算出错误的恢复列 (静默脏数据) 。
                // 原理：槽位 seq 由 writeAt 最后写入，是"数据已落槽"的唯一可信标志；
                // 未落槽 → 指针留空，按擦除处理、由 parity 算回；迟到的 writeAt 稍后
                // 覆盖为相同内容，幂等。parity 存块内缓冲且在锁内完成，无此竞态。
                // ============================================================
                if (ring_->slotAt(s).seq == s) {
                    pktPtrs[i] = ring_->getPayloadPtr(s);
                }
            }
        }

        for (int j = 0; j < block->expectedM; ++j) {
            // ========================================================
            // [F2-3] 校验符号来源从 ring 改为块内私有缓冲
            //
            //   原实现 redPtrs[j] = ring_->getPayloadPtr(minSeq + expectedK + j)，
            //   而 processBatchGroup 也把那 M 个符号写进了同一个 ring 槽位。
            //   K=32/M=8 时，minSeq+32 .. minSeq+39 正是下一块的前 8 个数据槽：
            //     - 下一块的真实数据先到 → 被 parity 覆盖，下一块解码失败；
            //     - parity 先到 → 覆盖下一块真实数据；
            //     - 两者都把 slot.seq 置成本 seq，消费者可能把 parity 当业务消息投出。
            //   改为块内私有缓冲后，ring 只承载"要投递的数据"，语义唯一。
            // ========================================================
            const int idx2 = block->expectedK + j;
            if (block->receivedMask[idx2]) {
                redPtrs[j] = block->redundantSymbol(j);
            }
        }

        auto start = std::chrono::steady_clock::now();
        PROBE_RECORD(PROBE_DECODE_START, block->minSeq, blockId);

        // [F1-3] 接收恢复包数量
        int recovered = 0;
        bool success = performDecode(*block, pktPtrs, redPtrs, recovered);

        auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - start).count();
        if (elapsed > 10000) {
            LOG_DEBUG(5000, "decodeWorker: block %llu decode took %lld us",
                      (unsigned long long)blockId, (long long)elapsed);
        }

        if (success) {
            blocks_decoded_ok_total_.fetch_add(1, std::memory_order_relaxed);

            DecodedBlockInfo info{};
            info.blockId = blockId;
            info.minSeq = block->minSeq;
            info.maxSeq = block->maxSeq;
            info.validCount = 0;
            for (int i = 0; i < block->expectedK; ++i) {
                if (!block->isFillerMask[i] && block->dataLens[i] > 0) {
                    info.validCount++;
                }
            }

            PROBE_RECORD(PROBE_DECODE_DONE, block->minSeq, info.validCount);
            LOG_DEBUG(5000, "[FEC] decode success: block=%llu, validCount=%d, recovered=%d",
                      (unsigned long long)blockId, info.validCount, recovered);

            // [F1-4] 恢复数直接由解码路径回报，不再用"跨度 - 有效数"反推
            //    (那个差值里混着 filler 和空洞，语义不准) 
            if (recovered > 0) {
                stats_.packetsRecovered.fetch_add(
                    static_cast<uint64_t>(recovered), std::memory_order_relaxed);
            }

            if (info.validCount == 0) {
                LOG_WARN(1000, "块 %llu 解码成功但无有效数据", (unsigned long long)blockId);
                // [VALID0-PUSH] 空 info 也必须入账：COMPLETE 可见却无 info，
                // [FIX-CONVOY-3] 的让位检查会让 committer 永久让位 → 永久停滞
                bool pushed0 = false;
                while (!pushed0) { pushed0 = commit_queue_.push(std::move(info)); if (!pushed0) std::this_thread::yield(); }
                std::lock_guard<std::mutex> lock(shard.mutex);
                auto it = shard.blocks.find(blockId);
                if (it != shard.blocks.end()) {
                    it->second.state = FECBlockState::COMPLETE;
                    blocks_completed_total_.fetch_add(1, std::memory_order_relaxed);
                }
                continue;
            }

            bool pushed = false;
            while (!pushed) {
                pushed = commit_queue_.push(std::move(info));
                if (!pushed) {
                    std::this_thread::yield();
                }
            }

            LOG_DEBUG(5000, "decodeWorker: block=%llu pushed to commit_queue success",
                      (unsigned long long)blockId);

            {
                std::lock_guard<std::mutex> lock(shard.mutex);
                auto it = shard.blocks.find(blockId);
                if (it != shard.blocks.end()) {
                    it->second.state = FECBlockState::COMPLETE;
                    blocks_completed_total_.fetch_add(1, std::memory_order_relaxed);
                }
            }
        } else {
            // [B-8] 不再重复计 stats_.blocksFailed：performDecode 内部两个失败分支
            //    (erasures > M / 逐字节解码失败) 已经计过，这里再计会让失败率翻倍。
            blocks_decoded_fail_total_.fetch_add(1, std::memory_order_relaxed);

            PROBE_RECORD(PROBE_DECODE_DONE, block->minSeq, 0xFFFFFFFF);
            LOG_ERROR(1000, "[FEC] decode failed: block=%llu, missing=%d",
                      (unsigned long long)blockId, block->missingDataCount());
            {
                std::lock_guard<std::mutex> lock(shard.mutex);
                auto it = shard.blocks.find(blockId);
                if (it != shard.blocks.end()) {
                    it->second.state = FECBlockState::Accumulating;
                }
            }
        }
    }
}

// [F1-1] 签名增加 recoveredDataCount 出参
bool FECBlockManager::performDecode(
        FECBlockState& block,
        uint8_t* pktPtrs[FECConfig::MAX_DATA_K],
        uint8_t* redPtrs[FECConfig::MAX_REDUNDANT_M],
        int& recoveredDataCount) {

    recoveredDataCount = 0;

    // [PARAM] (原 [B-10] 定长断言，语义化改写，审计线索保留) 
    // 回写长度的依据已从"消息恰好 256B"升级为"符号恒满 SYMBOL_SIZE"：
    //   len 退出协议后，每个符号都是 SYMBOL_SIZE 字节 —— 尾片在写入 ring 前补零、
    //   编码器对整符号做 parity，因此恢复片的长度不是"猜"出来的，它就等于 SYMBOL_SIZE。
    //   该不变式由 Broker::publish (拆片补零) 与 NetSender (整符号编码) 共同保证；
    //   这里断言的不再是"等于 256"，而是"长度这件事已由符号大小决定"。
    static_assert(FECConfig::SYMBOL_SIZE > 0,
                  "performDecode 依赖 SYMBOL_SIZE 作为恢复片长度");

    if (block.isComplete()) {
        // [DECODER-SLOT-CHECK] 完整块免解码的前提：每个数据列都已落槽 (pktPtrs 非空 ⇔ 掩码已记
        // 且槽位 seq 已发布) 。掩码齐、槽未落 → 不早退，走下面的擦除路径用 parity 算回
        // (迟到的 writeAt 稍后覆盖为相同内容，幂等) 。I6 在早退路径上同样成立。
        bool all_landed = true;
        for (int i = 0; i < block.expectedK; ++i) {
            if (block.isFillerMask[i]) continue;
            if (!pktPtrs[i]) { all_landed = false; break; }
        }
        if (all_landed) return true;
    }
    // [DECODER-SLOT-CHECK] 擦除集从"实际可用的列指针"推导：掩码说收到但槽位未落
    // (见 decodeWorker) 、或 parity 未到 → 都是擦除；filler 是结构零不计。
    // 恢复性判据 = 擦除数 ≤ M (MDS：K+M 列中任意 K 列可解) ；掩码口径的
    // isRecoverable 只会更宽松，不再作依据。索引空间与 codeword 一致：parity 位 = DATA_K + j。
    std::vector<int> erasures;
    for (int i = 0; i < block.expectedK; ++i) {
        if (!block.isFillerMask[i] && !pktPtrs[i]) erasures.push_back(i);
    }
    for (int j = 0; j < block.expectedM; ++j) {
        if (!redPtrs[j]) erasures.push_back(FECConfig::DATA_K + j);
    }
    if (erasures.empty()) {
        return true;
    }
    if ((int)erasures.size() > block.expectedM) {
        LOG_DEBUG(5000, "performDecode: block=%llu FAILED: erasures=%llu > M=%d", (unsigned long long)block.blockId, (unsigned long long)erasures.size(), block.expectedM);
        stats_.blocksFailed.fetch_add(1);
        return false;
    }

    const int K = FECConfig::DATA_K;
    const int M = FECConfig::REDUNDANT_M;
    const int expectedK = block.expectedK;
    const int expectedM = block.expectedM;
    // 1. 把已收到的符号搬进转置缓冲；缺失位置清零 (RS 解码只要位置正确，
    //    缺失列的内容由校验列算出，清零值不参与线性组合的已知项) 。
    for (int i = 0; i < expectedK; ++i) {
        if (!block.isFillerMask[i] && pktPtrs[i]) {
            std::memcpy(transposed_data_[i], pktPtrs[i], FECConfig::SYMBOL_SIZE);
        } else {
            std::memset(transposed_data_[i], 0, FECConfig::SYMBOL_SIZE);
        }
    }
    for (int j = 0; j < expectedM; ++j) {
        const int idx = K + j;
        if (redPtrs[j]) {
            std::memcpy(transposed_data_[idx], redPtrs[j], FECConfig::SYMBOL_SIZE);
        } else {
            std::memset(transposed_data_[idx], 0, FECConfig::SYMBOL_SIZE);
        }
    }
    // 未用满的 K/M 位置补零，保证参与 GF 运算的矩阵维度一致
    for (int i = expectedK; i < K; ++i) {
        std::memset(transposed_data_[i], 0, FECConfig::SYMBOL_SIZE);
    }
    for (int j = expectedM; j < M; ++j) {
        std::memset(transposed_data_[K + j], 0, FECConfig::SYMBOL_SIZE);
    }
    // [DECODE-PERF] 逐列 decode() → 按块 decode_block()：建系/求逆每块一次、256 列零分配
    // (原委与原理见 ShortRS.h 同名注释) 。transposed_data_ 是 [ACTUAL_N][SYMBOL_SIZE] 连续
    // 行主序，正是 decode_block 要求的布局；[expectedK, K) 尾部补零列作"已知零"参与，
    // 与发送端 len_j<=0 跳过严格对偶。自检失败时回退参考实现 (逐列，保留逐字节失败日志) 。
    bool decode_success = false;
    if (g_use_decode_block.load(std::memory_order_relaxed)) {
        decode_success = rs_decoder_->decode_block(&transposed_data_[0][0], FECConfig::SYMBOL_SIZE, erasures);
        if (!decode_success) {
            LOG_DEBUG(5000, "performDecode: block=%llu decode_block failed", (unsigned long long)block.blockId);
        }
    } else {
        thread_local std::vector<uint8_t> codeword(K + M);
        decode_success = true;
        for (size_t b = 0; b < FECConfig::SYMBOL_SIZE; ++b) {
            for (int i = 0; i < K; ++i) codeword[i] = transposed_data_[i][b];
            for (int j = 0; j < M; ++j) codeword[K + j] = transposed_data_[K + j][b];
            if (!rs_decoder_->decode(codeword.data(), erasures)) {
                decode_success = false;
                LOG_DEBUG(5000, "performDecode: block=%llu decode failed at byte %llu",
                          (unsigned long long)block.blockId, (unsigned long long)b);
                break;
            }
            for (int i = 0; i < K; ++i) transposed_data_[i][b] = codeword[i];
        }
    }

    if (!decode_success) {
        stats_.blocksFailed.fetch_add(1);
        return false;
    }
    // ============================================================
    // [F1-2] 核心修复：恢复出的数据符号必须写回 ring
    //
    //   原实现：
    //     for (i < expectedK)
    //         if (!isFiller && pktPtrs[i]) memcpy(pktPtrs[i], ...);
    //
    //   缺失位置 pktPtrs[i] == nullptr，恢复结果只能"原地丢弃"。
    //   块照样 COMPLETE、水位照样推过 maxSeq+1，
    //   但这些 seq 的槽位从未被写过 → 消费者读到上一圈内容 →
    //   slot.seq != rseq → 跳水位 → 整段丢。
    //
    //   现在：缺失位置用 writeAt 落盘。用 writeAt 而非 commitBatch，
    //   是因为水位推进权必须唯一属于 committer (它按 expected 顺序推进) ，
    //   解码线程只能填内容，不能发布。
    //
    //   长度取 SYMBOL_SIZE：本工程 Publisher 恒发 256B 定长消息，
    //   与 MAX_MSG_SIZE 相等，所以恢复包长度可确定。
    // ============================================================
    for (int i = 0; i < expectedK; ++i) {
        if (block.isFillerMask[i]) {
            // [SYN-3] filler 是结构零 ([Q2-R1] 预置掩码) ，位置全在
            // maxSeq 之外，不属于回写范围；下一块的数据负责那些槽位。
            // 旧表述"已在收包时写 len=0"随 [Q2-R3] 作废。
            continue;
        }

        if (pktPtrs[i]) {
            std::memcpy(pktPtrs[i], transposed_data_[i], FECConfig::SYMBOL_SIZE);
        } else {
            // ============================================================
            // [RECOVER-FRAGSTATE] 恢复位补回分片身份证
            // 原委：fragState/末片长度在 PacketHeader，不受 RS 保护；旧回写用
            // writeAt 默认值 FRAG_UNKNOWN、长度恒 SYMBOL_SIZE——256B 定长下无感
            // (恢复位本就是满符号) ，ENABLE_MSG_FRAGMENTATION=1 时短末片被恢复成
            // 256B + UNKNOWN，拼包器无法归位。
            // 原理：endMask 是块级字段 (range learning 处学得) ：
            //   isLast = 第 i 位；isFirst = i==0 或第 i-1 位；
            //   isLast&&isFirst → SINGLE；isLast → LAST；isFirst → FIRST；否则 MIDDLE。
            // 长度：非末片恒 SYMBOL_SIZE；末片取 lastFragLen (0 = 满符号) 。
            // 约束：lastFragLen 取首包头值，同块若有 ≥2 个非满长度末片只能对其一精确——
            // 本工程 Publisher 256B 定长不出现；引入变长消息时需包头逐包携带长度。
            // ============================================================
            const uint32_t em = block.endMask;
            const bool isLast = ((em >> (i & 31)) & 1u) != 0;
            const bool isFirst = (i == 0) || (((em >> ((i - 1) & 31)) & 1u) != 0);
            const uint8_t frag = isLast ? (isFirst ? FRAG_SINGLE : FRAG_LAST)
                                        : (isFirst ? FRAG_FIRST : FRAG_MIDDLE);
            const uint32_t recLen = (isLast && block.lastFragLen)
                ? static_cast<uint32_t>(block.lastFragLen)
                : static_cast<uint32_t>(FECConfig::SYMBOL_SIZE);
            // [MARKEMPTY-LAP] 恢复列写槽同样受圈检查 (理由见批量注入同名注释) ：
            // 放弃写槽时掩码/计数照常，块完成、水位推进，消费者按 JUMP 语义记丢失。
            if (ring_->slotAt(block.minSeq + static_cast<uint64_t>(i)).seq <= block.minSeq + static_cast<uint64_t>(i)) {
                ring_->writeAt(block.minSeq + static_cast<uint64_t>(i), transposed_data_[i], recLen, frag);
            }
            block.dataLens[i] = recLen;
            block.fragStates[i] = frag;
            ++recoveredDataCount;
        }
    }

    stats_.blocksRecovered.fetch_add(1);
    LOG_DEBUG(5000, "块 %llu FEC 解码成功: 候选 %llu 个包, 实回写 %d 个",
              (unsigned long long)block.blockId,
              (unsigned long long)erasures.size(),
              recoveredDataCount);
    return true;
}

// ★ Step 5: skip 记录。
//   只在 committer 线程调用 (单线程) ，不需要加锁。
//   同时更新：
//     - total 计数 (本地诊断，只增不减) 
//     - pending delta (Step 6 上报用，被 consumeSkipDelta 清零) 
//     - last_skip 区间 (Step 6 上报最近一次) 
void FECBlockManager::recordSkip(uint64_t minSeq, uint64_t maxSeq) {
    if (maxSeq < minSeq) return;
    uint64_t count = maxSeq - minSeq + 1;

    skipped_blocks_total_.fetch_add(1, std::memory_order_relaxed);
    skipped_msgs_total_.fetch_add(count, std::memory_order_relaxed);
    skipped_msgs_pending_.fetch_add(count, std::memory_order_relaxed);

    last_skip_min_.store(minSeq, std::memory_order_relaxed);
    last_skip_max_.store(maxSeq, std::memory_order_relaxed);
}

void FECBlockManager::committerLoop() {
    int core = CorePlanner::instance().acquireExclusive(
        CoreRole::COMMITTER, "fec-committer");
    if (core >= 0) pin_thread_to_core(core);

    LOG_INFO("Committer 线程开始运行");

    std::map<uint64_t, DecodedBlockInfo> pending_map;
    std::vector<DecodedBlockInfo> batch;
    batch.reserve(128);

    CommitInstruction pending_inst;
    bool has_pending = false;
    auto pending_start = std::chrono::steady_clock::now();
    uint64_t pending_watermark = 0;

    uint64_t last_expected_for_stall = 0;
    auto last_progress_time = std::chrono::steady_clock::now();
    bool stall_skip_logged = false;

    uint64_t last_gap_request_us = 0;
    // [FIX-LOG3] 刷屏治理：逐次 WARN 改为本周期累计，随 1s 汇总行输出
    uint64_t stat_orphan_rounds = 0;
    uint64_t stat_orphan_msgs = 0;
    uint64_t stat_orphan_first = 0;
    uint64_t stat_orphan_last = 0;
    uint64_t stat_req_count = 0;
    uint64_t stat_req_msgs = 0;
    uint64_t stat_last_req_start = 0;
    uint64_t stat_last_req_end = 0;
    uint64_t stat_skip_count = 0;
    uint64_t stat_skip_msgs = 0;

    bool skip_first_logged = false;        // SKIP 首告专用
    // [F5-5] 兜底请求节流：500ms (原 200ms；[FIX-CONVOY-4] 后闸门前移，仅兜底路径使用) 
    const uint64_t GAP_RETRY_INTERVAL_US = 500 * 1000ULL;
    // [F5-6] WAL 边界跳的单轮步长：64K 条
    //   800 万条一次性 markEmpty 会产生几十毫秒的停顿；
    //   分轮推进可把单次工作量压到 ~1ms 量级。
    constexpr uint64_t SKIP_CHUNK_MSGS = 1u << 16;

    uint64_t last_tail_probe_us = 0;
    uint32_t idle_rounds = 0;   // [TAIL-LOOP] 空转回退计数
    constexpr uint64_t TAIL_PROBE_INTERVAL_US = 500000;

    uint64_t expected = next_expected_seq_.load(std::memory_order_acquire);

    auto flush_pending = [&]() {
        if (!has_pending) return;
        if (pending_watermark < expected) {
            // ★ P0-2: 加 10000ms 窗口
            LOG_DEBUG(10000, "[FLUSH] pending_watermark=%llu < expected=%llu，补齐",
                      (unsigned long long)pending_watermark,
                      (unsigned long long)expected);
            pending_watermark = expected;
        }
        // ★ P0-2: 加 10000ms 窗口
        LOG_DEBUG(10000, "[FLUSH] watermark=%llu count=%d pending_map=%llu",
                  (unsigned long long)pending_watermark,
                  pending_inst.count,
                  (unsigned long long)pending_map.size());
        pending_inst.watermark = pending_watermark;
        const int flushed_count = pending_inst.count;   // [E6] move 之前取值，后面不再读 move 后对象
        while (!instruction_queue_.push(std::move(pending_inst))) {
            CPU_PAUSE();
        }
        PROBE_RECORD(PROBE_COMMIT_FLUSH, pending_watermark, flushed_count);
        probe_lat(LAT_COMMIT_BATCH_US).add(
            (uint64_t)std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - pending_start).count());

        // ★ P0-2: 加 5000ms 窗口
        LOG_DEBUG(5000, "提交指令: watermark=%llu, count=%d",
                  (unsigned long long)pending_watermark, flushed_count);
        next_expected_seq_.store(pending_watermark, std::memory_order_release);
        has_pending = false;
        pending_inst.count = 0;
        pending_watermark = 0;
    };

    auto drain_pending = [&](uint64_t& expected) {
        // ============================================================
        // [FIX-CONVOY-1] 键 < expected 的陈旧占位清理 —— [COMMITTER-CONVOY] 根因修复
        // 原委：F5-4 硬跳过先插 pending_map[expected]=空块占位、等下一轮
        // drain 记账推进。但同一轮随后的 commit_queue 排水可能直接把
        // expected 推过占位键——启动竞态实锤 (本轮 500k 日志) ：
        //   跳过 [0,256) 在 key=0 插入占位 → 同轮 pop 到真块 [0,31] →
        //   expected=32 → 占位 key=0 永远滞留。
        // 滞留的 key=0 毒化 pending_map.begin()->first 的全部三个消费者：
        //   ① F5-4 硬跳过：skip_to=0 永不 > expected → 跳过失灵；
        //   ② [FIX-ORPHAN] 兜底推进：limit=0 → orphan 数据永远用不上；
        //   ③ F5-3 兜底请求：gap_end=0 → 永不发出 (WARN 却每轮刷屏) 。
        // 三路同灭 = committer 冻结在真实洞口 (实测 expected 冻结 26s、
        // pm=5471、消费侧同步冻结) 。日志铁证：[COMMITTER-GAP] 行
        // pending_map_min=0 而 pm=5471——非空却 begin=0，即滞留实锤。
        // 原理：expected 已越过的键，其区间要么已被真块提交 (数据已交付，
        // 占位无需记账——删掉恰好修正"跳过统计"口径) ，要么仍是真实空洞——
        // 后续 F5-4 会在新洞口重新 markEmpty+记账 (自愈，与
        // [FIX-CONVOY-3] 的让位检查配合) 。前缀清理 O(1) 摊销。
        // ============================================================
        while (!pending_map.empty() && pending_map.begin()->first < expected) {
            pending_map.erase(pending_map.begin());
        }
        while (true) {
            auto it = pending_map.find(expected);
            if (it == pending_map.end()) break;
            uint64_t next_expected = it->second.maxSeq + 1;
            // [B-7] 空块 (死块 / 深跳占位) 不参与提交批次，但必须走唯一记账点：
            // 它在这里把水位推过一段确定丢失的 seq，就在同一处记一次。
            // F5-4 深跳把空块塞进 pending_map 后，记账由这里完成；
            // onHoleSeq 只 markEmpty 不记账 —— 同一条 seq 只会被计一次。
            if (it->second.validCount == 0) {
                recordSkip(it->second.minSeq, it->second.maxSeq);
            } else {
                batch.push_back(std::move(it->second));
            }
            expected = next_expected;
            pending_map.erase(it);
        }
    };

    while (committer_running_.load(std::memory_order_relaxed)) {
        size_t queue_size = commit_queue_.size();
        size_t max_batch_blocks = (queue_size > 512) ? 128
                                : (queue_size > 128 ? 64 : 32);
        size_t blocks_taken = 0;
        bool has_item = false;
        expected = next_expected_seq_.load(std::memory_order_acquire);
        // ============================================================
        // [STARTUP-SKIP-2] 预热门：停滞时钟从"首数据到达"起算
        // 原委：committer 线程先于 sender 启动 ~1.3s，静默期全部计入
        // 停滞时钟；首批数据落地瞬间 pending_map 非空 (begin=544) 
        // 且 stalled_ms 已 >1s，F5-4 立即触发 [COMMITTER-SKIP][0,544)
        // ——544 条纯启动税，接收端先启动的常态下每次必发 (500k 实锤) 。
        // FIX-CONVOY-3 让位检查救不了：seq 0 无归属块 (repair 还在路上) 。
        // 原理：max_seq_seen==0 时每轮刷新停滞基准——时钟只在数据流
        // 建立后才开始计。首个包一到守卫自动失效，1s 停滞判定全额保留。
        // ★ 位置必须在 while 内 (每轮执行) ；放循环外只执行一次 = 无效。
        // 成本：每轮一次 relaxed 原子 load，可忽略。
        // ============================================================
        if (max_seq_seen_.load(std::memory_order_relaxed) == 0) {
            last_progress_time = std::chrono::steady_clock::now();
        }

        static auto last_report = std::chrono::steady_clock::now();
        {
            auto now = std::chrono::steady_clock::now();
            if (std::chrono::duration_cast<std::chrono::milliseconds>(
                    now - last_report).count() >= 1000) {
                if (stat_orphan_rounds != 0 || stat_req_count != 0 ||
                    stat_skip_count != 0) {
                    LOG_WARN("[COMMITTER-STAT] 1s: orphan %llu轮/%llu条 [%llu,%llu) | "
                             "req %llu次/%llu条 | skip %llu次/%llu条 | "
                             "expected=%llu pm=%llu cq=%llu iq=%llu",
                             (unsigned long long)stat_orphan_rounds,
                             (unsigned long long)stat_orphan_msgs,
                             (unsigned long long)stat_orphan_first,
                             (unsigned long long)stat_orphan_last,
                             (unsigned long long)stat_req_count,
                             (unsigned long long)stat_req_msgs,
                             (unsigned long long)stat_skip_count,
                             (unsigned long long)stat_skip_msgs,
                             (unsigned long long)expected,
                             (unsigned long long)pending_map.size(),
                             (unsigned long long)commit_queue_.size(),
                             (unsigned long long)instruction_queue_.size());
                }
                stat_orphan_rounds = 0;
                stat_orphan_msgs = 0;
                stat_req_count = 0;
                stat_req_msgs = 0;
                stat_skip_count = 0;
                stat_skip_msgs = 0;
                last_report = now;
            }
        }

        // ============================================================
        // [FIX-CONVOY-2] 本轮工作标记：驱动尾部睡眠判定
        // 原委：尾部睡眠条件只看 pending_map.empty()——积压期 (pm=5471) 
        // 永假，committer 在冻结期 100% 空转 (fec-commit 97% 的出处；
        // 300k 时代同样常驻 95%+) 。空转不破坏正确性 (独占核) ，
        // 但冻结时与收包/处理线程抢 SMT 兄弟核，且掩盖真负载。
        // 原理：本轮"推进过 expected / 弹过队列 / 刷过指令 / 跳过段"
        // 之一即视为有工作，不睡；全无则睡 250µs (与原空闲节奏一致) 。
        // 新块到达的拾取延迟上界 250µs，远小于 1ms 刷新兜底。
        // ============================================================
        bool did_work = false;
        {
            const uint64_t expected_before_drain = expected;
            drain_pending(expected);
            if (expected != expected_before_drain) did_work = true;
        }

        // ============================================================
        // [FIX-ORPHAN] 无块区间的兜底推进
        // 原委：expected 处可能根本不存在块 (K 个 UDP 包全丢) 。
        // commit_queue 与 F5-3 都依赖"块存在"，此时两条路径全部失效，
        // 系统死锁——只能等 SKIP-WAL 丢掉整段。
        // 原理：
        //  1) 推进目标 = min(orphan_ready 上界, pending_map 首块 minSeq)：
        //     不越过已知待提交块，提交权归属不变，避免双重提交；
        //  2) 逐槽校验 slotAt(seq).seq == seq 才推进——槽位校验是唯一
        //     真相源，ready 上界因乱序偏大时在此截断，绝不越过真实空洞；
        //  3) 提交走 instruction_queue_ (count=0 指令，与尾空指令同一
        //     形态) ，水位推进权仍唯一归 physicalExecutor 的 commitBatch，
        //     消费口径不变；
        //  4) 幂等：若该区间对应的块此后被 UDP 建齐并提交，其 info 的
        //     minSeq < expected，走"丢弃旧块"分支，无副作用。
        // ============================================================
        {
            const uint64_t ready = orphanReadyUpTo();
            if (ready > expected) {
                uint64_t limit = ready;
                if (!pending_map.empty() && pending_map.begin()->first < limit) {
                    limit = pending_map.begin()->first;
                }
                if (limit > expected) {
                    uint64_t advance = expected;
                    while (advance < limit && ring_->slotAt(advance).seq == advance) {
                        ++advance;
                    }
                    if (advance > expected) {
                        // [FIX-LOG3] 原委：[FIX-LOG2] 改为每轮一条后，有缺口时仍
                        // 50ms/条刷屏。改为累计，随 1s [COMMITTER-STAT] 输出。
                        if (stat_orphan_msgs == 0) {
                            stat_orphan_first = expected;
                        }
                        stat_orphan_last = advance;
                        stat_orphan_msgs += advance - expected;
                        ++stat_orphan_rounds;
                        CommitInstruction inst{};
                        inst.watermark = advance;
                        inst.minSeq = expected;
                        inst.maxSeq = advance - 1;
                        inst.count = 0;
                        while (!instruction_queue_.push(std::move(inst))) {
                            CPU_PAUSE();
                        }
                        next_expected_seq_.store(advance, std::memory_order_release);
                        expected = advance;
                        if (has_pending && pending_watermark < expected) {
                            pending_watermark = expected;
                        }
                        did_work = true;   // [FIX-CONVOY-2] orphan 推进计为本轮工作
                    }
                }
            }
        }

        if (expected != last_expected_for_stall) {
            last_expected_for_stall = expected;
            last_progress_time = std::chrono::steady_clock::now();
            stall_skip_logged = false;
            skip_first_logged = false;         // 新停滞周期，重新允许首告
            last_gap_request_us = 0;
        } else {
            const auto now = std::chrono::steady_clock::now();
            const auto stalled_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                now - last_progress_time).count();

            // ========================================================
            // [F5-1] 缺口探测阈值与硬跳过阈值解耦
            //
            //   原来只有一条 `stalled_ms > stallSkipMs()` (默认 1000ms) 
            //   同时管"要不要重传"和"要不要硬跳"，而 ring 容量
            //   1,048,576 槽 @1M msg/s 只有 1.05s —— 等到这一刻，
            //   缓冲已经被写穿，恢复必然晚于覆盖。
            //
            //   现在：
            //     gap_trigger_ms_  = 200ms (= 2×FEC_TIMEOUT) → 开始要重传
            //     stall_skip_ms_   = 1000ms                  → 兜底硬跳
            //   两者独立可调，物理含义不再混用。
            // ========================================================
            if (stalled_ms > gapTriggerMs()) {
                const uint64_t now_us = std::chrono::duration_cast<std::chrono::microseconds>(
                    now.time_since_epoch()).count();
                const uint64_t floor = min_available_seq_.load(std::memory_order_acquire);

                if (!stall_skip_logged) {
                    const uint64_t max_seen = max_block_seen_.load(std::memory_order_relaxed);
                    const uint64_t max_seq_seen = max_seq_seen_.load(std::memory_order_relaxed);
                    const uint64_t pm_min = pending_map.empty() ? 0 : pending_map.begin()->first;

                    LOG_WARN(5000, "[COMMITTER-GAP] expected=%llu maxBlockSeen=%llu "
                             "maxSeqSeen=%llu pending_map_min=%llu pm=%llu cq=%llu "
                             "iq=%llu has_pending=%d stall_skip=%d floor=%llu",
                             (unsigned long long)expected,
                             (unsigned long long)max_seen,
                             (unsigned long long)max_seq_seen,
                             (unsigned long long)pm_min,
                             (unsigned long long)pending_map.size(),
                             (unsigned long long)commit_queue_.size(),
                             (unsigned long long)instruction_queue_.size(),
                             has_pending ? 1 : 0,
                             isStallSkipEnabled() ? 1 : 0,
                             (unsigned long long)floor);
                    stall_skip_logged = true;
                }

                if (floor > 0 && expected < floor) {
                    // ====================================================
                    // [F5-2] WAL 边界跳：分段推进
                    //
                    //   原实现一次性跳过 [expected, floor)，最坏 8,000,000 次
                    //   markEmpty + 逐条 recordSkip。8M × 数十 ns 会是几十到
                    //   上百毫秒的 stop-the-world 尖峰，恰好落在系统最脆弱的
                    //   时刻；而且 pending_map 的一次性 purge 也在这个尖峰里。
                    //
                    //   改为每轮最多跳 SKIP_CHUNK_MSGS 条：单次工作量恒定，
                    //   expected 单调前进，下一轮自然接着跳，日志与
                    //   recordSkip 的 delta 也更贴近真实进度。
                    // ====================================================
                    const uint64_t target = std::min<uint64_t>(
                        floor, expected + SKIP_CHUNK_MSGS);

                    // [FIX-LOG] 原委：每段一条 ERROR，雪崩时 200+ 条淹没日志。
                    // floor 单调递增，"floor 值未变"说明仍是同一次越界，只打首段。
                    // [F5-2] 的分段推进与 [B-1] 的 last_expected_for_stall 同步
                    // 设计正确 (避免 STW) ，保留不动，只节流日志。
                    static uint64_t last_skip_log_floor = 0;
                    if (floor != last_skip_log_floor) {
                        LOG_ERROR("[COMMITTER-SKIP-WAL] expected=%llu floor=%llu "
                                  "开始分段跳 (本轮至 %llu，共 %llu 条待跳) ",
                                  (unsigned long long)expected, (unsigned long long)floor,
                                  (unsigned long long)target,
                                  (unsigned long long)(floor - expected));
                        last_skip_log_floor = floor;
                    }
                    // ====================================================
                    // [F5-2-HARVEST] WAL 边界跳前收割已解码真数据
                    // 原委：原实现整段 markEmpty + 清野 pending，区间内
                    // validCount>0 的乱序完成块被连槽位带条目一起抹掉。
                    // 原理：pending_map 在 [expected,target) 内升序不重叠，
                    // 按游标 new_expected 分段：
                    //   validCount>0 的块 → 收割进 batch (本迭代末的 batch
                    //     循环按既有节奏 flush，水位推进权仍唯一归
                    //     physicalExecutor) ，其槽位不 markEmpty；
                    //   游标与收割块之间/之后的空隙 → markEmpty + 按隙
                    //     recordSkip (口径精确到条) ；
                    //   validCount==0 条目 (死块/前次占位) → 直接删，
                    //     其区间被游标空隙覆盖计账 (markEmpty 对空槽幂等) ；
                    //   收割块跨越 target 时 new_expected 越过 target，
                    //     本轮提前结束，余下区间下一轮按 floor 重判。
                    // ====================================================
                    uint64_t new_expected = expected;
                    {
                        auto it = pending_map.begin();
                        while (it != pending_map.end() && it->first < target) {
                            if (it->second.validCount > 0) {
                                const uint64_t bmin = it->second.minSeq;
                                const uint64_t bmax = it->second.maxSeq;
                                if (bmin > new_expected) {
                                    recordSkip(new_expected, bmin - 1);
                                    for (uint64_t s = new_expected; s < bmin; ++s) {
                                        ring_->markEmptyIfVacant(s, expected);
                                    }
                                }
                                batch.push_back(std::move(it->second));
                                new_expected = bmax + 1;
                            }
                            it = pending_map.erase(it);
                            if (new_expected > target) break;
                        }
                    }
                    if (new_expected < target) {
                        recordSkip(new_expected, target - 1);
                        for (uint64_t s = new_expected; s < target; ++s) {
                            ring_->markEmptyIfVacant(s, expected);
                        }
                        new_expected = target;
                    }
                    expected = new_expected;
                    // [B-1] 分段跳不是"数据进展"：把 last_expected_for_stall 同步跟上，
                    // 让下一轮仍走 else (停滞) 分支继续跳下一段。
                    // 绝不能重置 last_progress_time —— 否则每段都要重新等
                    // gapTriggerMs(200ms)，8M 要跳 24 秒，期间 ring 必然绕圈。
                    last_expected_for_stall = expected;
                    last_gap_request_us = now_us;
                    did_work = true;   // [FIX-CONVOY-2] 分段跳计为本轮工作
                    drain_pending(expected);
                } else if (!pending_map.empty()) {
                    // [GAP-TRACKER] F5-3 降级为兜底路径。原委：
                    //   常规缺口请求已由 detectGapsInBatch→gapPump 承担 (<1ms 检测) ，
                    //   本路径仅在 tracker 失效 (事件全丢/未装配) 时兜底。
                    //   gapTriggerMs 建议由 200 放宽至 500：正常情况下不应触发，
                    //   若频繁触发说明收包侧事件链路出了问题，WARN 提示排查。
                    if (now_us - last_gap_request_us > GAP_RETRY_INTERVAL_US) {
                        // ====================================================
                        // [FIX-CONVOY-4] 节流闸门前移
                        // 原委：原实现只在"实际发出请求"时更新 last_gap_request_us；
                        // 而 gap_end 可能因 pending_map 毒化取到 0，发送条件
                        // 永不满足 → 闸门永不推进 → 本 WARN 每轮刷屏
                        //  (500k 实测 F5-3 兜底行每 ~170ms 一条) 。
                        // [FIX-CONVOY-1] 已保证 begin()->first > expected，
                        // 此处为防御纵深：将来任何路径让 gap_end 失效，
                        // 节流依旧生效。
                        // ====================================================
                        last_gap_request_us = now_us;
                        LOG_WARN(1000, "[GAP-TRACKER] F5-3 兜底触发——正常不应出现，"
                            "请检查 gap_event_queue_ / gap_evt_dropped_");
                        uint64_t gap_end = pending_map.begin()->first;
                        const uint64_t observed_end = max_seq_seen_.load(std::memory_order_relaxed) + 1;
                        if (gap_end > observed_end) gap_end = observed_end;
                        if (gap_end > expected) {
                            constexpr uint64_t GAP_REQ_CAP = 8192;
                            uint64_t req_end = gap_end;
                            if (req_end - expected > GAP_REQ_CAP) {
                                req_end = expected + GAP_REQ_CAP;
                            }
                            if (expected != stat_last_req_start || req_end != stat_last_req_end) {
                                LOG_DEBUG("[COMMITTER-RETRANSMIT] 新区间 [%llu, %llu) "
                                    "(gap_end=%llu)",
                                    (unsigned long long)expected,
                                    (unsigned long long)req_end,
                                    (unsigned long long)gap_end);
                                stat_last_req_start = expected;
                                stat_last_req_end = req_end;
                            }
                            ++stat_req_count;
                            stat_req_msgs += req_end - expected;
                            // [B2-2] 请求入队：自旋 → 非阻塞 (满则丢 + 计数) 
                            RetransmitRequest rq{expected, req_end};
                            if (!committer_gap_queue_.push(std::move(rq))) {
                                const uint64_t c = committer_gap_dropped_.fetch_add(
                                    1, std::memory_order_relaxed);
                                if (c < 5 || c % 1000 == 0) {
                                    LOG_DEBUG("[COMMITTER-GAP-DROP] 请求队列满，丢弃 "
                                        "[%llu,%llu) (count=%llu)",
                                        (unsigned long long)expected,
                                        (unsigned long long)req_end,
                                        (unsigned long long)(c + 1));
                                }
                            }
                            // [FIX-CONVOY-4] last_gap_request_us 已在块首更新，此处不再重复
                        }
                    }
                } else {
                    // // [GAP-TRACKER] F5-7 整段删除。原委：
                    // //   ① INV-E1 违例：守卫 `cur_max+1 > expected` 在零数据时 1>0 恒成立，
                    // //      启动期误判 [0,1) 空洞 → connect refused 风暴 (日志已确认) ；
                    // //   ② INV-E3 错位：缺口在收包瞬间即可判定 (NetReceiver::detectGapsInBatch
                    // //      已接管) ，消费者侧等 200ms 停滞再盲探 [expected, +2048) 纯属冗余；
                    // //   ③ 其职责 (无参照时的死角探测) 由 GapTracker 的真实事件完全覆盖——
                    // //      GapTracker 的请求永远有 E1 证据，F5-7 永远没有。
                    const uint64_t cur_max = max_seq_seen_.load(std::memory_order_relaxed);
                    const bool at_tail = (expected > 0) && (expected == cur_max + 1);
                    // if (!at_tail && cur_max + 1 > expected &&
                    //     now_us - last_gap_request_us > GAP_RETRY_INTERVAL_US) {
                    //     constexpr uint64_t GAP_REQ_CAP = 2048;
                    //     uint64_t req_end = std::min<uint64_t>(
                    //         expected + GAP_REQ_CAP, cur_max + 1);
                    //     if (expected != stat_last_req_start || req_end != stat_last_req_end) {
                    //         LOG_WARN("[COMMITTER-ORPHAN-GAP] 中流无块空洞，请求 [%llu, %llu) "
                    //                 "(maxSeqSeen=%llu)", (unsigned long long)expected,
                    //                 (unsigned long long)req_end, (unsigned long long)cur_max);
                    //         stat_last_req_start = expected;
                    //         stat_last_req_end = req_end;
                    //     }
                    //     ++stat_req_count;
                    //     stat_req_msgs += req_end - expected;
                    //     RetransmitRequest rq{expected, req_end};
                    //     while (!committer_gap_queue_.push(std::move(rq))) { CPU_PAUSE(); }
                    //     last_gap_request_us = now_us;
                    // }

                    static std::atomic<uint64_t> tail_gap_count{0};
                    const uint64_t c = tail_gap_count.fetch_add(1, std::memory_order_relaxed);
                    if (c < 3 || c % 1000 == 0) {
                        LOG_WARN(5000, "[COMMITTER-TAIL] expected=%llu maxSeqSeen=%llu "
                                 "no pending block to delimit gap (count=%llu)",
                                 (unsigned long long)expected,
                                 (unsigned long long)max_seq_seen_.load(std::memory_order_relaxed),
                                 (unsigned long long)c);
                    }

                    const uint64_t sender_wm = sender_watermark_.load(std::memory_order_acquire);
                    const bool tail_confirmed = pending_map.empty() &&
                                                sender_wm > 0 &&
                                                expected >= sender_wm;

                    if (at_tail && tail_confirmed) {
                        LOG_INFO(5000, "[COMMITTER-TAIL-CONFIRMED] expected=%llu sender_wm=%llu",
                                 (unsigned long long)expected,
                                 (unsigned long long)sender_wm);
                    } else if (at_tail && now_us - last_tail_probe_us > TAIL_PROBE_INTERVAL_US) {
                        // [TAIL-PROBE-WIDE] 探测宽度 32 → 2048 条 (64 块) 。流尾缺口是"从未见过的块"，
                        // 接收端不知道宽度；发送端对超出 max_sent_seq 的 seq 回报 hole (onHoleSeq 占位，
                        // 但 ready 停在最后一次孤儿写 +1，不会被推进过去) ，请求过宽无副作用。
                        // 上界优先取新鲜心跳的 sender_wm ([TAIL-CLOSE] 后最终心跳 = 已发布上界) ：
                        // 请求恰好覆盖流尾，避免对 max_sent 之外的 seq 回报几十个 hole 再反复续请
                        // (RETRANS_MAX_HOLE 每响应只装 64 个，1152 条 hole 要 18 轮往返) 。
                        // sender_wm 陈旧时只会偏低 (CAS 取 max) ，此时退回 2048 宽探测，无副作用。
                        const uint64_t probe_end = (sender_wm > expected)
                            ? std::min(expected + static_cast<uint64_t>(FECConfig::DATA_K << 6), sender_wm)
                            : expected + static_cast<uint64_t>(FECConfig::DATA_K << 6);

                        LOG_DEBUG("[COMMITTER-TAIL-PROBE] request seq range [%llu, %llu)",
                                (unsigned long long)expected, (unsigned long long)probe_end);
                        // ============================================================
                        // [B2-3] 尾部探测入队：自旋 → 非阻塞 (同 [B2-2]) 
                        // 原委：与 F5-3 共用 committer_gap_queue_(256)，风暴期同样长期满，
                        // 自旋会把 committer 的 CPU 烧在"往满队列里塞"上。
                        // 原理：探测同为"提示"语义，500ms 周期重发，丢一次的代价
                        // 只是至多 500ms 的重发延迟，而自旋堵死的是水位推进。
                        // ============================================================
                        RetransmitRequest rq{expected, probe_end};
                        if (!committer_gap_queue_.push(std::move(rq))) {
                            const uint64_t c = committer_gap_dropped_.fetch_add(
                                1, std::memory_order_relaxed);
                            if (c < 5 || c % 1000 == 0) {
                                LOG_DEBUG("[COMMITTER-GAP-DROP] 尾部探测丢弃 "
                                        "[%llu,%llu) (count=%llu)",
                                        (unsigned long long)expected,
                                        (unsigned long long)probe_end,
                                        (unsigned long long)(c + 1));
                            }
                        }
                        last_tail_probe_us = now_us;
                    }
                }

                // ========================================================
                // [F5-4] 硬跳过兜底：阈值仍是 stallSkipMs() (默认 1000ms) 
                //   语义不变 —— 只在"确实补不上"时才丢数据，与缺口探测解耦。
                // ========================================================
                if (isStallSkipEnabled() && stalled_ms > stallSkipMs() && !pending_map.empty()) {
                    const uint64_t skip_to = pending_map.begin()->first;
                    if (skip_to > expected) {
                        // ====================================================
                        // [FIX-CONVOY-3] 跳过前让位检查：expected 处存在 COMPLETE
                        // 块则本轮不跳
                        // 原委：F5-4 与 commit_queue 排水同轮竞态——块已 COMPLETE
                        // (其 info 已在队列：decodeWorker 先 push 后置状态) ，
                        // 但停滞判定先于排水执行，跳过抢先 markEmpty 抹掉真数据。
                        // 启动实测：块 [0,31] 已 40/40 COMPLETE 仍被跳过，
                        // 32 条真数据被抹、消费者丢 32 条——[STARTUP-SKIP] 实锤。
                        // 原理：查 expected 所在块 (upper_bound+prev，双 shard
                        // 兜底，与 injectRetransmittedPacket 同款算法) ；COMPLETE
                        // 则让位——本轮随后的 pop 循环必然推进 expected。
                        // 仅让位 COMPLETE：DECODING 是 µs 级瞬态，1s 停滞下
                        // 仍 DECODING 属病态，照跳不误。
                        // 锁序安全：此刻 committer 不持任何锁；shard.mutex 的
                        // 全部持有者都不反向等待 committer (decodeWorker 先
                        // 解锁再 push commit_queue、inject 解锁后统一 push) 。
                        // ====================================================
                        bool complete_in_flight = false;
                        {
                            const size_t s1 = shardIndex(expected);
                            const size_t s0 = (s1 + SHARD_COUNT - 1) % SHARD_COUNT;
                            for (size_t s : {s0, s1}) {
                                auto& shard = shards_[s];
                                std::lock_guard<std::mutex> lk(shard.mutex);
                                auto it = shard.blocks.upper_bound(expected);
                                if (it == shard.blocks.begin()) continue;
                                --it;
                                if (it->second.maxSeq < expected) continue;
                                if (it->second.state == FECBlockState::COMPLETE) {
                                    complete_in_flight = true;
                                }
                                break;
                            }
                        }
                        if (!complete_in_flight) {
                            auditDumpStalledBlock(expected, now_us);
                            // [AUD-4] skip 瞬间块现场
                            // [FIX-LOG3] 真丢数据必须可见：每次新停滞的首条立即
                            // WARN，后续次数/条数进 1s 汇总行。
                            ++stat_skip_count;
                            stat_skip_msgs += skip_to - expected;
                            if (!skip_first_logged) {
                                LOG_WARN("[COMMITTER-SKIP] 首次强制跳过缺口 [%llu, %llu)，"
                                    "丢失 %llu 条 (后续随 1s [COMMITTER-STAT] 汇总) ",
                                    (unsigned long long)expected,
                                    (unsigned long long)skip_to,
                                    (unsigned long long)(skip_to - expected));
                                skip_first_logged = true;
                            }
                            // [B-7] 不在这里 recordSkip：下面塞进 pending_map 的空块
                            // 会在 drain_pending 的"空块分支" (B-7d) 统一记账，
                            // 否则同一段被计两次。
                            for (uint64_t s = expected; s < skip_to; ++s) {
                                ring_->markEmptyIfVacant(s, expected);
                            }
                            DecodedBlockInfo empty{};
                            empty.blockId = expected;
                            empty.minSeq = expected;
                            empty.maxSeq = skip_to - 1;
                            empty.validCount = 0;
                            pending_map[expected] = std::move(empty);
                            did_work = true;   // [FIX-CONVOY-2] 跳过计为本轮工作
                        }
                        // complete_in_flight=true：本轮让位，不重置停滞计时——
                        // 若 pop 排水后仍停滞 (理论不可能：info 已在队列) ，
                        // 下一轮照跳，无死锁风险。
                    }
                }
            }
        }        

        DecodedBlockInfo info{};
        while (blocks_taken < max_batch_blocks && commit_queue_.pop(info)) {
            blocks_taken++;
            has_item = true;

            if (info.validCount == 0) {
                if (info.minSeq == expected) {
                    // [B-7] 死块/深跳的落地处之一：整块无有效数据 = 水位被强制推过
                    //   一段确定丢失的 seq，在这里记一次 (按区间长度计) 。
                    //   注意口径：死块里"已收到的那几条"也会被算进 skipped，
                    //   上界为该块的 K；逐条级的丢失看消费者侧 lost_count_。
                    recordSkip(info.minSeq, info.maxSeq);
                    expected = info.maxSeq + 1;
                    drain_pending(expected);
                } else if (info.minSeq > expected) {
                    pending_map[info.minSeq] = std::move(info);
                } else {
                    // ★ P0-2: 加 5000ms 窗口
                    LOG_DEBUG(5000, "丢弃过期死信空块: blockId=%llu",
                              (unsigned long long)info.blockId);
                }
                continue;
            }

            if (info.minSeq == expected) {
                batch.push_back(std::move(info));
                expected = info.maxSeq + 1;
                drain_pending(expected);
            } else if (info.minSeq > expected) {
                pending_map[info.minSeq] = std::move(info);
            } else {
                // ★ P0-2: 加 5000ms 窗口
                LOG_DEBUG(5000, "丢弃旧块: blockId=%llu",
                          (unsigned long long)info.blockId);
            }
        }

        // [RX-PERF ②C] 提交批上限与 FEC 语义解耦：64 → 256。
        //   1M msg/s 下 CommitInstruction 从 ~31k/s 降到 ~4k/s，
        //   等比例削减 notify_commit → 唤醒链的唤醒次数。
        //   延迟上界不受影响：1000µs 超时 flush 兜底仍在。
        static constexpr int COMMIT_FLUSH_MAX_MSGS = 256;

        for (auto& b : batch) {
            if (!has_pending) {
                has_pending = true;
                pending_start = std::chrono::steady_clock::now();
                pending_inst.minSeq = UINT64_MAX;
                pending_inst.maxSeq = 0;
                pending_inst.count = 0;
                pending_watermark = expected;
            }

            if (pending_inst.count + b.validCount > COMMIT_FLUSH_MAX_MSGS) {
                flush_pending();
                has_pending = true;
                pending_start = std::chrono::steady_clock::now();
                pending_inst.count = 0;
                pending_watermark = expected;
                pending_inst.minSeq = UINT64_MAX;
                pending_inst.maxSeq = 0;
            }

            pending_inst.count += b.validCount;
            if (b.minSeq < pending_inst.minSeq) pending_inst.minSeq = b.minSeq;
            if (b.maxSeq > pending_inst.maxSeq) pending_inst.maxSeq = b.maxSeq;
            pending_watermark = b.maxSeq + 1;

            if (pending_inst.count >= COMMIT_FLUSH_MAX_MSGS) {
                flush_pending();
            }
        }
        batch.clear();

        if (has_pending) {
            auto now = std::chrono::steady_clock::now();
            auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
                now - pending_start).count();
            if (elapsed > 1000) {
                // ★ P0-2: 加 5000ms 窗口
                LOG_DEBUG(5000, "超时强制提交: count=%d", pending_inst.count);
                flush_pending();
            }
        }

        {
            uint64_t cur_next = next_expected_seq_.load(std::memory_order_acquire);
            if (expected > cur_next) {
                if (has_pending) {
                    if (pending_watermark < expected) {
                        pending_watermark = expected;
                    }
                    flush_pending();
                } else {
                    CommitInstruction inst{};
                    inst.watermark = expected;
                    inst.minSeq    = expected - 1;
                    inst.maxSeq    = expected - 1;
                    inst.count     = 0;
                    while (!instruction_queue_.push(std::move(inst))) {
                        CPU_PAUSE();
                    }
                    next_expected_seq_.store(expected, std::memory_order_release);
                    PROBE_RECORD(PROBE_COMMIT_FLUSH, expected, 0);
                }
            }
        }

        // [B2-4] 100µs → 250µs
        // 原理：空闲期唤醒 4k/s 替代 10k/s；对新到块拾取延迟的
        // 增量上界 150µs，远小于 e2e p50=1ms 的延迟预算
        //  ([RX-PERF ②C] 的 1000µs flush 兜底不受影响) 。
        // 注意：instruction_queue_ / commit_queue_ 的 while 自旋
        // 【刻意不动】——指令与解码结果是"账本"不是"提示"，
        // 丢失即破坏正确性，满时自旋是正确的背压语义。
        // ============================================================
        // [FIX-CONVOY-2] 睡眠判定从"三空"改为"本轮无工作"：
        // 积压期 (pending_map 非空) 的真空闲轮也能睡，冻结期不再
        // 100% 自旋；活跃期每轮必有工作，吞吐不变。
        // 安全性：停滞积压期本轮无任何推进 (drain 失败/orphan 截断/
        // F5-3 有 500ms 节流/队列为空) → 睡 250µs；唤醒频率 4k/s，
        // 对 1s 停滞判定、500ms 兜底请求、新块拾取 (≤250µs 延迟，
        // 远小于 1000µs flush 兜底) 全部无感。
        // 注意：instruction_queue_ / commit_queue_ 的 while 自旋
        // 【刻意不动】——指令与解码结果是"账本"不是"提示"，
        // 丢失即破坏正确性，满时自旋是正确的背压语义。
        // ============================================================
        if (!did_work && !has_item && !has_pending) {
            // [TAIL-LOOP] 空转回退：前 64 轮 (~16ms) 保持 250µs 拾取节奏，
            // 之后 10ms 节拍。原委：发送端退出后 expected 永久停滞、pm 空、
            // 队列空，committer 以 ~14.6k 次/s 空转 (fec-commit 2%) 并刷
            // [COMMITTER-TAIL]。有工作即归零；迟到重传拾取延迟上界 10ms。
            if (++idle_rounds > 64) {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            } else {
                std::this_thread::sleep_for(std::chrono::microseconds(250));
            }
        } else {
            idle_rounds = 0;   // [TAIL-LOOP]
        }
    }

    flush_pending();
    LOG_INFO("Committer 线程结束");
}

void FECBlockManager::physicalExecutorLoop() {
    int core = CorePlanner::instance().acquireExclusive(
        CoreRole::PHYSICAL_EXECUTOR, "fec-physical");
    if (core >= 0) pin_thread_to_core(core);

    LOG_INFO("PhysicalExecutor loop started");

    while (physical_executor_running_.load(std::memory_order_relaxed)) {
        CommitInstruction inst;
        if (!instruction_queue_.pop(inst)) {
            std::this_thread::sleep_for(std::chrono::microseconds(100));
            continue;
        }

        bool advanced = ring_->commitBatch(inst.watermark);

        if (advanced) {
            PROBE_RECORD(PROBE_PHYSICAL_DONE, inst.watermark, inst.count);
            if (on_committed_) on_committed_();
        } else {
            // ★ P0-2: 加 5000ms 窗口
            LOG_DEBUG(5000, "PhysicalExecutor: watermark=%llu already covered, skip notify",
                      (unsigned long long)inst.watermark);
        }
    }

    LOG_INFO("PhysicalExecutor loop exiting");
}

std::vector<uint64_t> FECBlockManager::checkTimeouts() {
    std::vector<uint64_t> retryBlocks;
    std::vector<DecodedBlockInfo> dead_infos;

    // ============================================================
    // [B1-1] 自节流：扫描周期 1ms → 10ms
    // 原委：retransmitWorker 每 1ms 调一次本函数，每次给 16 个 shard
    // 各上一次锁、全量 map 遍历。300k msg/s 下活跃块数百~数千，
    // 扫描本身烧掉近一个核——rx-retwk 90%+ CPU 的主要出处
    //  (300k/500k 两轮双端日志均证实) 。
    // 原理：所有超时常量 ≥50ms，10ms 粒度对重试发起时刻的决策延迟
    // 上界仅 10ms；DEAD 宽限期到期判定同理 (500ms 粒度损 10ms 无感) 。
    // 实现放函数内部而非调用方：本函数有两个调用路径
    //  (retransmitWorker 直调 / collectRetransmitRequests) ，
    // 内部自节流一次覆盖全部调用方，且与调用频率解耦。
    // 注意：提前返回不影响 collectRetransmitRequests 对
    // committer_gap_queue_ 的排空 (排空在 checkTimeouts 之外) 。
    // ============================================================
    const uint64_t now_check_us = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
    if (now_check_us - last_check_time_us_.load(std::memory_order_relaxed)
            < CHECK_TIMEOUT_INTERVAL_US) {
        return retryBlocks;   // 空 = 本轮无重试块 (与正常无超时同形态) 
    }
    last_check_time_us_.store(now_check_us, std::memory_order_relaxed);

    uint64_t next_exp = next_expected_seq_.load(std::memory_order_acquire);
    for (auto& shard : shards_) {
        // ============================================================
        // [B1-2] 空分片免锁跳过
        // live_blocks_ 为零 ⇒ 整片无块，免去一次 mutex + 空遍历。
        // 健康期大多数分片非空，本门控主要收益在空闲/启动/低负载时段；
        // 高负载下的大头收益来自 [B1-1] 的周期放大 (扫描次数 ↓10×) 。
        // 读在锁外用 relaxed：门控只需"当前大概为空"，
        // 紧随其后的锁内遍历是精确判定，中间的创建窗口只导致
        // 一次多锁 (无害) ，不会漏扫已存在的块。
        // ============================================================
        if (shard.live_blocks_.load(std::memory_order_relaxed) == 0) continue;
        {
            std::lock_guard<std::mutex> lock(shard.mutex);
            auto it = shard.blocks.begin();
            while (it != shard.blocks.end()) {
                auto& block = it->second;
                // ============================================================
                // [BLOCK-LEAK] COMPLETE 块陈旧即清——必须放在 COMPLETE/DECODING
                // 跳过分支之前，否则永远到不了下面的 stale cleanup。
                // 原委：500k 下块表对 COMPLETE 块只增不减 (15.6k 块/s ×
                // ~2.5KB ≈ 40MB/s 匿名内存，60s ≈ 2.3GB) 。三个下游实锤：
                //  ① rx-retwk 8%→90%：本函数每 10ms 全量扫描，耗时随泄漏
                //    线性增长；
                //  ② 注入 19~33µs/条：扫描全程持 shard.mutex，注入路径抢
                //    同一把锁 (15705 条 ≈ 246 次加锁，各等半个分片扫描) ；
                //  ③ 风暴起点稳定 ~20s 的内存侧根因候选：泄漏不可回收，
                //    与 WAL 页缓存一起把 VM 吃满 → 内核回收停顿。
                // 判据 maxSeq < next_exp：committer 已越过该块 (提交或跳过) ，
                // 注入去重不再需要它 (seq < next_exp 的注入入口即 stale 丢弃) 。
                // 不计 dead：健康块的正常回收。DECODING 块刻意不在此清：
                // decodeWorker 解锁后仍持 &block (performDecode 无锁) ，删除即
                // UAF；它完成后转 COMPLETE (失败转 Accumulating 走原 stale
                // cleanup) ，下一轮自然被清。
                // ============================================================
                if (block.state == FECBlockState::COMPLETE && block.maxSeq < next_exp) {
                    it = shard.blocks.erase(it);
                    shard.live_blocks_.fetch_sub(1, std::memory_order_relaxed);
                    continue;
                }
                // [P1-3] COMPLETE / DECODING 跳过 (DEAD 单独处理) 
                if (block.state == FECBlockState::COMPLETE || block.state == FECBlockState::DECODING) {
                    ++it;
                    continue;
                }
                // ====================================================
                // [P1-3] DEAD 块宽限期处理
                // 自平衡：committer 已推进过此块 (maxSeq < next_exp) 
                // → 立即 finalize，不占用宽限期资源
                // 否则按 grace 计时判断：
                // - grace 到期 → finalize + erase
                // - grace 期内 → 保留 (P0-C 救援分支有效) 
                // ====================================================
                if (block.state == FECBlockState::DEAD) {
                    if (block.maxSeq < next_exp) {
                        // committer 已推进过此块，立即 finalize
                        finalizeDeadBlockLocked(block.blockId, shard, dead_infos);
                        it = shard.blocks.erase(it);
                        shard.live_blocks_.fetch_sub(1, std::memory_order_relaxed);   // [B1-3]
                        continue;
                    }
                    auto grace_us = std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now() - block.dead_at).count();
                    if (grace_us >= FECConfig::DEAD_GRACE_US) {
                        finalizeDeadBlockLocked(block.blockId, shard, dead_infos);
                        it = shard.blocks.erase(it);
                        shard.live_blocks_.fetch_sub(1, std::memory_order_relaxed);   // [B1-3]
                    } else {
                        ++it; // 宽限期内保留
                    }
                    continue;
                }

                // ---- stale cleanup ----
                if (block.maxSeq < next_exp) {
                    blocks_dead_total_.fetch_add(1, std::memory_order_relaxed);
                    static std::atomic<uint64_t> stale_cleanups{0};
                    uint64_t c = stale_cleanups.fetch_add(1, std::memory_order_relaxed);
                    if (c < 5 || c % 100 == 0) {
                        LOG_DEBUG("[DEAD-STALE] block=%llu seq=[%llu,%llu] "
                                  "next_exp=%llu (count=%llu)",
                                  (unsigned long long)block.blockId,
                                  (unsigned long long)block.minSeq,
                                  (unsigned long long)block.maxSeq,
                                  (unsigned long long)next_exp,
                                  (unsigned long long)(c + 1));
                    }
                    it = shard.blocks.erase(it);
                    shard.live_blocks_.fetch_sub(1, std::memory_order_relaxed);       // [B1-3]
                    continue;
                }

                // ---- lifetime timeout ----
                if (block.isLifetimeTimeout(FECConfig::DEAD_TIMEOUT_US)) {
                    LOG_WARN(1000, "[DEAD-LIFETIME] block=%llu seq=[%llu,%llu] "
                             "retryCount=%d state=%d exceeded lifetime",
                             (unsigned long long)block.blockId,
                             (unsigned long long)block.minSeq,
                             (unsigned long long)block.maxSeq,
                             block.retryCount, static_cast<int>(block.state));
                    // [P1-3] 改为进入宽限期，不立即 finalize
                    markDeadOnlyLocked(block.blockId, FECBlockState::DEAD_LIFETIME_TIMEOUT, shard);
                    ++it;
                    continue;
                }

                uint64_t nowUs = std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now().time_since_epoch()).count();
                if (block.state == FECBlockState::RETRY) {
                    if (block.retryCount >= FECConfig::MAX_RETRY_COUNT) {
                        if (nowUs - block.lastRetryTimeUs > (uint64_t)FECConfig::RETRY_TIMEOUT_US) {
                            // [P1-3] 进入宽限期
                            markDeadOnlyLocked(block.blockId, FECBlockState::DEAD_RETRY_TIMEOUT, shard);
                            ++it;
                            continue;
                        }
                        ++it;
                        continue;
                    }
                    if (nowUs - block.lastRetryTimeUs > (uint64_t)FECConfig::RETRY_INTERVAL_US) {
                        retryBlockLocked(block.blockId, shard);
                        retryBlocks.push_back(block.blockId);
                    }
                    ++it;
                    continue;
                }
                if (block.isTimeout(FECConfig::FEC_TIMEOUT_US)) {
                    // [Q2-W4] 哨兵 → 显式标志 (理由同 getBlockSeqRange [Q2-W2]) 
                    bool seq_known = block.filler_premarked;
                    if (seq_known) {
                        if (block.retryCount >= FECConfig::MAX_RETRY_COUNT) {
                            // [P1-3] 进入宽限期
                            markDeadOnlyLocked(block.blockId, FECBlockState::DEAD_RETRY_EXHAUSTED, shard);
                            ++it;
                            continue;
                        }
                        retryBlockLocked(block.blockId, shard);
                        retryBlocks.push_back(block.blockId);
                    } else if (block.isTimeout(FECConfig::DEAD_TIMEOUT_US)) {
                        // [P1-3] 进入宽限期
                        markDeadOnlyLocked(block.blockId, FECBlockState::DEAD_RETRY_EXHAUSTED, shard);
                        ++it;
                        continue;
                    }
                }
                ++it;
            }
        }
    }
    for (auto& info : dead_infos) {
        while (!commit_queue_.push(std::move(info))) {
            CPU_PAUSE();
        }
    }
    return retryBlocks;
}

void FECBlockManager::resetStats() {
    stats_.reset();
}

// ============================================================
// injectRetransmittedPacket —— 只接收 seq，从 seq 反查所属块
//   算法：
//     1. 候选 shard：shardIndex(seq) 和 shardIndex(seq) - 1
//         (块跨度 < SHARD_UNIT，最多跨 2 个相邻 shard) 
//     2. 每个 shard 内 std::map::upper_bound(seq) + --it
//        找 minSeq <= seq 且 maxSeq >= seq 的块
//     3. 找到 → packetIndex = seq - minSeq，写入 receivedMask
//        未找到 → 丢弃 (整块 UDP 全丢，或块已被回收) 
//   不创建新块：块只能由 UDP 首包 (携带 minSeq/maxSeq) 建立。
// ============================================================
void FECBlockManager::injectRetransmittedPacket(uint64_t seq,
                                                const void* data,
                                                uint32_t len,
                                                uint8_t fragState) {

    uint64_t next_exp = next_expected_seq_.load(std::memory_order_acquire);
    if (seq < next_exp) {
        uint64_t c = retrans_stale_.fetch_add(1, std::memory_order_relaxed);
        if (c < 5 || c % 1000 == 0) {
            LOG_DEBUG("[RETRANSMIT-STALE] seq=%llu < next_exp=%llu (count=%llu)",
                      (unsigned long long)seq,
                      (unsigned long long)next_exp,
                      (unsigned long long)(c + 1));
        }
        return;
    }

    const size_t s1 = shardIndex(seq);
    const size_t s0 = (s1 + SHARD_COUNT - 1) % SHARD_COUNT;

    for (size_t s : {s0, s1}) {
        auto& shard = shards_[s];
        std::unique_lock<std::mutex> lock(shard.mutex);

        auto it = shard.blocks.upper_bound(seq);
        if (it == shard.blocks.begin()) continue;
        --it;
        if (it->second.maxSeq < seq) continue;

        auto& block = it->second;

        // ============================================================
        // [P1-3 同步] 单条接口的 DEAD 分支同步批量接口的救援逻辑
        //   原实现：DEAD 块到达单条接口直接丢弃 (与批量接口的救援不一致) 
        //   fallback 路径 (跨 shard / 块已回收 / UDP 首包全丢) 会失效
        // ============================================================

        // COMPLETE 块：无需处理
        if (block.state == FECBlockState::COMPLETE) {
            retrans_complete_.fetch_add(1, std::memory_order_relaxed);
            return;
        }

        const uint16_t packetIndex =
            static_cast<uint16_t>(seq - block.minSeq);
        if (packetIndex >= block.expectedN) {
            retrans_oob_.fetch_add(1, std::memory_order_relaxed);
            LOG_ERROR(1000, "重传包 packetIndex=%u 越界 (expectedN=%u), "
                      "seq=%llu, block=[%llu,%llu]",
                      packetIndex, block.expectedN,
                      (unsigned long long)seq,
                      (unsigned long long)block.minSeq,
                      (unsigned long long)block.maxSeq);
            return;
        }

        // dedup (DEAD / 非 DEAD 都要做，避免重复计入) 
        if (block.receivedMask[packetIndex]) {
            uint64_t c = retrans_dedup_.fetch_add(1, std::memory_order_relaxed);
            if (c < 5 || c % 1000 == 0) {
                LOG_DEBUG("重传包 seq=%llu 已收到，去重跳过 (count=%llu)",
                          (unsigned long long)seq,
                          (unsigned long long)(c + 1));
            }
            return;
        }

        // ---- DEAD 块救援 ----
        if (block.state == FECBlockState::DEAD) {
            if (packetIndex < block.expectedK && len > 0) {
                // [MARKEMPTY-LAP] 旧判据恒真 (理由见批量接口同名注释) 。槽位持有本 seq 或更旧才可写。
                const bool ring_not_wrapped = (ring_->slotAt(seq).seq <= seq);

                if (ring_not_wrapped) {
                    ring_->writeAt(seq, data, len, fragState);
                    TC_ADD(ThreadCounters::TC_RING_WRITE, 1);
                    block.receivedMask[packetIndex] = 1;
                    block.receivedDataCount++;
                    block.dataLens[packetIndex] = len;
                    retrans_dead_rescued_.fetch_add(1, std::memory_order_relaxed);

                    if (block.isComplete()) {
                        DecodedBlockInfo info{};
                        info.blockId    = block.blockId;
                        info.minSeq     = block.minSeq;
                        info.maxSeq     = block.maxSeq;
                        info.validCount = 0;
                        for (int i = 0; i < block.expectedK; ++i) {
                            if (!block.isFillerMask[i] && block.dataLens[i] > 0) {
                                info.validCount++;
                            }
                        }

                        aud_complete_inject_.fetch_add(1, std::memory_order_relaxed);       // [AUD-3]

                        block.state = FECBlockState::COMPLETE;
                        blocks_completed_total_.fetch_add(1, std::memory_order_relaxed);
                        lock.unlock();
                        while (!commit_queue_.push(std::move(info))) {
                            CPU_PAUSE();
                        }
                        return;
                    }
                }
            }
            return;
        }
        // ---- 非 DEAD 的常规处理 ----
        if (packetIndex >= block.expectedK) {
            block.storeRedundant(packetIndex, data, len);
            block.receivedMask[packetIndex] = 1;
            block.receivedRedundantCount++;
        } else {
            // [MARKEMPTY-LAP] 槽位被更新的圈占用则放弃写槽 (理由见批量接口同名注释) 
            if (ring_->slotAt(seq).seq <= seq) {
                ring_->writeAt(seq, data, len, fragState);
                TC_ADD(ThreadCounters::TC_RING_WRITE, 1);
            }
            block.receivedMask[packetIndex] = 1;
            block.receivedDataCount++;
            block.dataLens[packetIndex] = len;
        }

        if (block.isComplete()) {
            DecodedBlockInfo info{};
            info.blockId    = block.blockId;
            info.minSeq     = block.minSeq;
            info.maxSeq     = block.maxSeq;
            info.validCount = 0;
            for (int i = 0; i < block.expectedK; ++i) {
                if (!block.isFillerMask[i] && block.dataLens[i] > 0) {
                    info.validCount++;
                }
            }

            aud_complete_inject_.fetch_add(1, std::memory_order_relaxed);       // [AUD-3]

            block.state = FECBlockState::COMPLETE;
            blocks_completed_total_.fetch_add(1, std::memory_order_relaxed);
            lock.unlock();
            while (!commit_queue_.push(std::move(info))) {
                CPU_PAUSE();
            }
            return;
        } 
        // [Q2-R4] 原：else if (block.hasEnoughForDecode() && block.isRecoverable())
        else if (block.isRecoverable()) {
            if (block.state == FECBlockState::Accumulating || block.state == FECBlockState::RETRY) {
                block.state = FECBlockState::DECODING; // 状态转换在锁内
                LOG_DEBUG(5000, "[FEC] 重传触发解码: block=[%llu,%llu]", (unsigned long long)block.blockId, (unsigned long long)block.maxSeq);
                aud_complete_inject_.fetch_add(1, std::memory_order_relaxed);
                lock.unlock(); // [INJECT-TASKQ] push 在解锁后 (见批量接口同名注释) 
                task_queue_.push(block.blockId);
            }
        }

        return;
    }

    // ============================================================
    // [FIX-ORPHAN] 无归属块的重传数据：写 ring 兜底，不再丢弃
    // 原委：原实现 retrans_orphan_++ 后直接丢弃。但"无归属块"恰是
    // 这批数据唯一的存在形态——其块 UDP 首包全丢，块永远不会被创建，
    // 丢弃即永久丢失，committer 卡死形成 请求→丢弃→再请求 死循环。
    // 原理：
    //  1) 函数顶部已有 seq < next_exp 的 stale 早退，能走到这里的数据
    //     天然在 expected 之上，有提交意义；
    //  2) ring_->writeAt 按 seq 独立寻址；槽位未被更新的圈占用时覆盖 ([MARKEMPTY-LAP]) 
    //     槽位内容与发送端 WAL 原文一致；与 UDP 稍后的同 seq 写入等价幂等；
    //  3) 这里只写不做连续性裁决——expected 推进由 committerLoop
    //     按"槽位已写"逐条校验 (见 2.2) ，收包热路径不做区间扫描，
    //     ready 上界偏大时校验自然截断。
    // ============================================================
    uint64_t c = retrans_orphan_.fetch_add(1, std::memory_order_relaxed);
    if (c < 5 || c % 1000 == 0) {
        LOG_DEBUG("[RETRANSMIT-ORPHAN] seq=%llu 无归属块，转 ring 兜底 (count=%llu)",
                  (unsigned long long)seq, (unsigned long long)(c + 1));
    }
    // [MARKEMPTY-LAP] 槽位被更新的圈占用则放弃：写会抹掉更新的消息，且此时提 ready
    // 无意义 (committer 槽位校验会在此截断) 。
    if (ring_->slotAt(seq).seq > seq) {
        return;
    }
    ring_->writeAt(seq, data, len, fragState);  // [D] 状态随包透传
    TC_ADD(ThreadCounters::TC_RING_WRITE, 1);
    noteOrphanWritten(seq + 1);
    retrans_orphan_saved_.fetch_add(1, std::memory_order_relaxed);
}
// ============================================================
// [P0-B/C] 批量重传注入 + DEAD 块救援
//
//   原委 (批量化) ：
//     原 retransmitSenderLoop 逐条调用 injectRetransmittedPacket，
//     每条一次 shard.mutex 抢锁 + 一次 shard.blocks.upper_bound 二分。
//     1MB 响应最多 3900 条，响应处理时间几十 ms。
//
//   原委 (DEAD 救援) ：
//     deadBlockLocked 里 markEmpty 占位后，ring 槽位 seq 匹配但 payload len=0。
//     此后重传到达，原代码对 state==DEAD 直接 return，浪费发送端 WAL 读
//     和 TCP 带宽。改为允许覆盖写入 (消费者若未读能拿到真数据) ，
//     但不触发 decode / 重新提交。
//
//   原理 (分组) ：
//     按 shardIndex(seq) 分组，一组一锁。组内 seq 升序 (响应顺序) ，
//     用游标代替每次 upper_bound。
//
//   原理 (锁与提交) ：
//     pending_commits 收集需要 push 到 commit_queue_ 的块，解锁后统一 push。
//     理由：commit_queue_.push 满时自旋等待，持锁自旋会让其他线程
//     卡在 shard.mutex 上，形成死锁/活锁。
// ============================================================
void FECBlockManager::injectRetransmittedPacketBatch(
        const std::vector<RetransInjectItem>& items) {

    if (items.empty()) return;

    // ---- 1. 按 shardIndex(seq) 分组 ----
    //   注意：shard 归属是 shardIndex(seq) 而不是 shardIndex(block.minSeq)。
    //   原单条接口会查 s1 和 s0 两个 shard；这里只查 s1，找不到的交回
    //   单条接口 (罕见，跨 shard 边界) 。
    std::array<std::vector<const RetransInjectItem*>, SHARD_COUNT> groups;
    for (const auto& item : items) {
        const size_t s1 = shardIndex(item.seq);
        groups[s1].push_back(&item);
    }

    std::vector<DecodedBlockInfo> pending_commits;
    pending_commits.reserve(items.size() / 4);
    // [INJECT-TASKQ] 解锁后统一推任务队列：TaskQueue::push 内部持锁 + cv 唤醒 (futex
    // syscall) ，持 shard.mutex 做 syscall 拉长临界区；被唤醒的解码器立刻抢同一把
    // shard.mutex，再制造一次 futex 等待。与 pending_commits 同款纪律。
    std::vector<uint64_t> pending_decodes;
    pending_decodes.reserve(16);

    for (size_t s = 0; s < SHARD_COUNT; ++s) {
        auto& group = groups[s];
        if (group.empty()) continue;

        auto& shard = shards_[s];
        std::unique_lock<std::mutex> lock(shard.mutex);

        // 组内按 seq 升序 (响应本身有序，但如果响应跨越多个 shard 分组，
        // 组的顺序可能乱——这里排序一次，成本 O(n log n)，n < 256) 
        //
        // [P3 优化] 快速路径：先检查是否已排序，已排序则跳过 sort。
        //   TCP 响应的 items 本身按 seq 升序 (发送端按请求区间顺序输出) ，
        //   绝大多数批次无需排序。64 items 的 sort 成本 ~200ns，
        //   2048 batches/s → 26ms/s CPU 浪费在 hot path 上。
        //   未排序时 fallback 到 sort，语义与原来完全一致。
        bool sorted = true;
        for (size_t i = 1; i < group.size(); ++i) {
            if (group[i - 1]->seq > group[i]->seq) { sorted = false; break; }
        }
        if (!sorted) {
            std::sort(group.begin(), group.end(),
                    [](const RetransInjectItem* a, const RetransInjectItem* b) {
                        return a->seq < b->seq;
                    });
        }

        // 游标：seq 单调递增时，命中当前块的区间就不再二分
        auto cursor = shard.blocks.end();
        bool cursor_valid = false;

        for (const auto* item : group) {
            // ---- stale 过滤 ----
            const uint64_t next_exp =
                next_expected_seq_.load(std::memory_order_acquire);
            if (item->seq < next_exp) {
                retrans_stale_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }

            // ---- 找块 (游标优先，否则二分) ----
            auto it = shard.blocks.end();
            if (cursor_valid && cursor != shard.blocks.end() &&
                item->seq >= cursor->second.minSeq &&
                item->seq <= cursor->second.maxSeq) {
                it = cursor;
            } else {
                auto ub = shard.blocks.upper_bound(item->seq);
                if (ub != shard.blocks.begin()) {
                    auto prev = std::prev(ub);
                    if (prev->second.maxSeq >= item->seq &&
                        prev->second.minSeq <= item->seq) {
                        it = prev;
                        cursor = prev;
                        cursor_valid = true;
                    }
                }
            }

            if (it == shard.blocks.end()) {
                // 本 shard 找不到：跨 shard 边界 / 块已回收 / 整块 UDP 全丢
                // 交回单条接口，它会查 s0 兜底
                lock.unlock();
                injectRetransmittedPacket(item->seq, item->data,
                                          item->len, item->fragState);
                lock.lock();
                cursor_valid = false;   // 状态可能已被其他线程修改
                continue;
            }

            auto& block = it->second;

            // ---- DEAD 块救援 (P0-C + P1-3 + 修复 + P3-2 计数一致化) ----
            if (block.state == FECBlockState::DEAD) {
                const uint16_t pidx = static_cast<uint16_t>(item->seq - block.minSeq);

                // [P3-2] dedup/oob 计数与单条接口一致
                if (pidx >= block.expectedN) {
                    retrans_oob_.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                if (block.receivedMask[pidx]) {
                    retrans_dedup_.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }

                if (pidx < block.expectedK && item->len > 0) {
                    // [MARKEMPTY-LAP] 旧判据恒真：无符号减法让 slot_seq < seq 时第二项因回绕
                    // 恒 ≥ MAX_CAP，新一圈 (差恰为 MAX_CAP) 也满足。统一规则：槽位持有本 seq
                    // 或更旧才可写。
                    const bool ring_not_wrapped = (ring_->slotAt(item->seq).seq <= item->seq);

                    if (ring_not_wrapped) {
                        ring_->writeAt(item->seq, item->data, item->len, item->fragState);
                        TC_ADD(ThreadCounters::TC_RING_WRITE, 1);
                        block.receivedMask[pidx] = 1;
                        block.receivedDataCount++;
                        block.dataLens[pidx] = item->len;
                        retrans_dead_rescued_.fetch_add(1, std::memory_order_relaxed);

                        if (block.isComplete()) {
                            DecodedBlockInfo info{};
                            info.blockId = block.blockId;
                            info.minSeq = block.minSeq;
                            info.maxSeq = block.maxSeq;
                            info.validCount = 0;
                            for (int i = 0; i < block.expectedK; ++i) {
                                if (!block.isFillerMask[i] && block.dataLens[i] > 0) {
                                    info.validCount++;
                                }
                            }

                            aud_complete_inject_.fetch_add(1, std::memory_order_relaxed);       // [AUD-3]

                            block.state = FECBlockState::COMPLETE;
                            blocks_completed_total_.fetch_add(1, std::memory_order_relaxed);
                            pending_commits.push_back(std::move(info));
                        }
                    }
                }
                continue;
            }

            if (block.state == FECBlockState::COMPLETE) {
                retrans_complete_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }

            // ---- 常规处理 (与单条接口逻辑一致) ----
            const uint16_t pidx =
                static_cast<uint16_t>(item->seq - block.minSeq);
            if (pidx >= block.expectedN) {
                retrans_oob_.fetch_add(1, std::memory_order_relaxed);
                LOG_ERROR(1000, "重传包 packetIndex=%u 越界 (expectedN=%u), "
                          "seq=%llu, block=[%llu,%llu]",
                          pidx, block.expectedN,
                          (unsigned long long)item->seq,
                          (unsigned long long)block.minSeq,
                          (unsigned long long)block.maxSeq);
                continue;
            }

            if (block.receivedMask[pidx]) {
                retrans_dedup_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }

            if (pidx >= block.expectedK) {
                // 冗余包 → 存块内私有缓冲
                block.storeRedundant(pidx, item->data, item->len);
                block.receivedMask[pidx] = 1;
                block.receivedRedundantCount++;
            } else {
                // 数据包 → 写 ring
                // [MARKEMPTY-LAP] 槽位被更新的圈占用 (slot.seq > seq) 则放弃写槽——
                // 写入会抹掉更新的消息；掩码/计数照常置位，让块完成、水位推进，
                // 消费者按 JUMP_ABANDONED 语义把该 seq 记为丢失。
                if (ring_->slotAt(item->seq).seq <= item->seq) {
                    ring_->writeAt(item->seq, item->data, item->len, item->fragState);
                    TC_ADD(ThreadCounters::TC_RING_WRITE, 1);
                }
                block.receivedMask[pidx] = 1;
                block.receivedDataCount++;
                block.dataLens[pidx] = item->len;
            }
            // ---- 状态转换 ----
            if (block.isComplete()) {
                DecodedBlockInfo info{};
                info.blockId = block.blockId;
                info.minSeq = block.minSeq;
                info.maxSeq = block.maxSeq;
                info.validCount = 0;
                for (int i = 0; i < block.expectedK; ++i) {
                    if (!block.isFillerMask[i] && block.dataLens[i] > 0) {
                        info.validCount++;
                    }
                }

                aud_complete_inject_.fetch_add(1, std::memory_order_relaxed);       // [AUD-3]

                block.state = FECBlockState::COMPLETE;
                blocks_completed_total_.fetch_add(1, std::memory_order_relaxed);
                pending_commits.push_back(std::move(info));
            } 
            // [Q2-R4] 原：else if (block.hasEnoughForDecode() && block.isRecoverable())
            else if (block.isRecoverable()) {
                if (block.state == FECBlockState::Accumulating || block.state == FECBlockState::RETRY) {
                    block.state = FECBlockState::DECODING; // [INJECT-TASKQ] 状态转换在锁内，推队列在解锁后
                    pending_decodes.push_back(block.blockId);
                    aud_complete_inject_.fetch_add(1, std::memory_order_relaxed);
                }
            }
        }
    }
    // ---- 解锁后统一 push 到 commit_queue_ / task_queue_ ----
    for (auto& info : pending_commits) {
        while (!commit_queue_.push(std::move(info))) {
            CPU_PAUSE();
        }
    }
    for (uint64_t id : pending_decodes) {   // [INJECT-TASKQ]
        task_queue_.push(id);
    }
}

std::vector<FECBlockManager::BlockDiag>
FECBlockManager::collectStuckBlocks(uint64_t sinceSeq,
                                    uint64_t stuckThresholdMs) {
    std::vector<BlockDiag> result;
    uint64_t nowUs = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
    uint64_t thresholdUs = stuckThresholdMs * 1000ULL;

    for (auto& shard : shards_) {
        std::lock_guard<std::mutex> lock(shard.mutex);
        for (auto& kv : shard.blocks) {
            const auto& b = kv.second;
            if (b.state == FECBlockState::COMPLETE ||
                b.state == FECBlockState::DEAD) continue;
            if (b.maxSeq < sinceSeq) continue;

            uint64_t seenUs = std::chrono::duration_cast<std::chrono::microseconds>(
                b.firstSeen.time_since_epoch()).count();
            // [FIX-AGE] 防无符号下溢 (上轮日志出现过 age≈1.8e19) 。
            // seenUs 取自 firstSeen(steady_clock)，与 nowUs 同钟时不会下溢，
            // 钳位是防御性兜底 (时钟被外部调整/字段未初始化时不误报) 。
            uint64_t ageUs = (nowUs >= seenUs) ? (nowUs - seenUs) : 0;
            if (ageUs < thresholdUs) continue;

            BlockDiag d;
            d.blockId           = b.blockId;
            d.minSeq            = b.minSeq;
            d.maxSeq            = b.maxSeq;
            d.expectedK         = b.expectedK;
            d.expectedM         = b.expectedM;
            d.receivedData      = b.receivedDataCount;
            d.receivedRedundant = b.receivedRedundantCount;
            d.state             = static_cast<uint8_t>(b.state);
            d.retryCount        = b.retryCount;
            d.ageUs             = ageUs;
            for (int i = 0; i < b.expectedN; ++i) {
                if (!b.isFillerMask[i] && !b.receivedMask[i]) {
                    d.missing.push_back(i);
                }
            }
            result.push_back(std::move(d));
        }
    }
    return result;
}

void FECBlockManager::dumpStuckBlocks(uint64_t watermark,
                                       uint64_t stuckThresholdMs) {
    uint64_t nextExp = next_expected_seq_.load(std::memory_order_acquire);
    uint64_t gap = (nextExp > watermark) ? (nextExp - watermark) : 0;

    LOG_WARN("========== FEC 卡块诊断 ==========");
    LOG_WARN("watermark=%llu, next_expected_seq=%llu, gap=%llu, threshold=%llums",
             (unsigned long long)watermark,
             (unsigned long long)nextExp,
             (unsigned long long)gap,
             (unsigned long long)stuckThresholdMs);

    auto stuck = collectStuckBlocks(watermark, stuckThresholdMs);
    LOG_WARN("stuck blocks: %llu", (unsigned long long)stuck.size());

    static const char* STATE_NAMES[] = {
        "Accumulating", "READY", "DECODING", "COMPLETE", "RETRY", "DEAD"
    };

    // static const char* DEAD_REASON_NAMES[] = {
    //     "?",                 // 0
    //     "RETRY_EXHAUSTED",   // 1
    //     "RETRY_TIMEOUT",     // 2
    //     "LIFETIME_TIMEOUT",  // 3
    //     "BEYOND_WAL"         // 4
    // };

    for (const auto& b : stuck) {
        const char* sn = (b.state < 6) ? STATE_NAMES[b.state] : "?";
        bool coversNext = (b.minSeq <= nextExp && nextExp <= b.maxSeq);
        LOG_WARN("  %sblockId=%llu seq=[%llu,%llu] K=%d M=%d recvD=%d recvR=%d "
                 "state=%s retry=%d age=%llums missing=%llu",
                 coversNext ? "* " : "  ",
                 (unsigned long long)b.blockId,
                 (unsigned long long)b.minSeq,
                 (unsigned long long)b.maxSeq,
                 b.expectedK, b.expectedM,
                 b.receivedData, b.receivedRedundant,
                 sn, b.retryCount,
                 (unsigned long long)(b.ageUs / 1000),
                 (unsigned long long)b.missing.size());
        if (!b.missing.empty()) {
            char buf[256] = {0};
            size_t off = 0;
            int cnt = 0;
            for (int idx : b.missing) {
                if (cnt >= 12) {
                    off += snprintf(buf + off, sizeof(buf) - off, " ...");
                    break;
                }
                off += snprintf(buf + off, sizeof(buf) - off, " %d", idx);
                ++cnt;
            }
            LOG_WARN("      missing indices:%s", buf);
        }
    }
    LOG_WARN("========== 诊断结束 ==========");
}

std::vector<FECBlockManager::RetransmitRequest>
FECBlockManager::collectRetransmitRequests() {
    std::vector<RetransmitRequest> out;
    out.reserve(32);

    auto retryBlocks = checkTimeouts();
    for (uint64_t id : retryBlocks) {
        // [MODIFIED] W2: 请求缺口，不再请求整段。
        //   即使只缺 1 个包也会请求整块 K 个，浪费 TCP 带宽。
        getMissingDataSeqRanges(id, out);
    }

    RetransmitRequest req;
    while (committer_gap_queue_.pop(req)) {
        if (req.begin >= req.end) continue;
        out.push_back(req);
    }

    return out;
}

FECBlockManager::DiagSnapshot FECBlockManager::diagSnapshot() {
    DiagSnapshot s;
    s.min_block_seen         = min_block_seen_.load(std::memory_order_relaxed);
    s.max_block_seen         = max_block_seen_.load(std::memory_order_relaxed);
    s.blocks_created_total   = blocks_created_total_.load(std::memory_order_relaxed);
    s.blocks_completed_total = blocks_completed_total_.load(std::memory_order_relaxed);
    s.blocks_dead_total      = blocks_dead_total_.load(std::memory_order_relaxed);
    s.blocks_retried_total   = blocks_retried_total_.load(std::memory_order_relaxed);
    s.blocks_decoded_ok_total   = blocks_decoded_ok_total_.load(std::memory_order_relaxed);
    s.blocks_decoded_fail_total = blocks_decoded_fail_total_.load(std::memory_order_relaxed);
    s.active_blocks = getActiveBlockCount();
    s.late_groups_dropped_total = late_groups_dropped_.load(std::memory_order_relaxed);
    return s;
}

// ============================================================
// [F6-8] 发送端明确回报"该 seq 已出 WAL 窗口"
// 处理原则：
// 1) seq < next_expected 说明已经过去了，忽略 (可能同时从 UDP 补到) ；
// 2) 槽位已有真实数据 → 绝不能擦：[MARKEMPTY-LAP] markEmptyIfVacant 以
//    "slot.seq < floor (消费者游标下界 = next_expected) "为唯一可擦判据——
//    本 seq 的真数据 (slot.seq == seq ≥ floor) 、更新的圈 (slot.seq > seq) 、
//    区间内其它圈的数据一律保留，只有从未写过/上一圈残骸才清。与 writeAt 的
//    µs 级竞争窗口 (UDP 副本正在写、seq 尚未落) 仍在：写者最后会把 seq 置为
//    同值，最坏只是把一条本该投递的消息降级为空消息——与旧注释同级；
// 3) 其余情况立即占空位 (len=0) ，让消费者/committer 正常前进。
// ============================================================
void FECBlockManager::onHoleSeq(uint64_t seq) {
    const uint64_t next_exp = next_expected_seq_.load(std::memory_order_acquire);
    if (seq < next_exp) {
        holes_stale_.fetch_add(1, std::memory_order_relaxed);
        return;
    }

    ring_->markEmptyIfVacant(seq, next_exp); // 守卫已内化进 helper (slot.seq >= floor 不清) 
    // [B-7] 这里不再 recordSkip：同一条 seq 会被
    //   "hole 名单" / "死块占位" / "深跳区间" 三条路径各计一次，
    //   skipped_msgs_total_ 再经 skipped_msgs_delta 上报给发送端 → 丢失率虚高。
    //   损失统一由 committer 的 validCount==0 分支计一次 (见 B-7b) 。
    holes_reported_.fetch_add(1, std::memory_order_relaxed);
}

// ============================================================
// [AUD-4] 停滞块法证转储 (每次 COMMITTER-SKIP 打一行块现场) 
// 修正记录 (对照上一版规格) ：
//  ① shardIdx → shardIndex (本工程函数名) ；
//  ② 块表以 minSeq 为 key (本工程 blockId == minSeq) ，expected>>5 定位
//     是错的——改用 upper_bound(expected)+prev 反查"包含 expected 的块"
//      (与 injectRetransmittedPacket 同款算法，双 shard 兜底跨界) ；
//  ③ receivedMask 是数组不是位图；first/last_recv_us 字段不存在，删。
// ============================================================
void FECBlockManager::auditDumpStalledBlock(uint64_t expected, uint64_t now_us) {
    (void)now_us;
    const size_t s1 = shardIndex(expected);
    const size_t s0 = (s1 + SHARD_COUNT - 1) % SHARD_COUNT;
    for (size_t s : {s0, s1}) {
        auto& shard = shards_[s];
        std::lock_guard<std::mutex> lk(shard.mutex);
        auto it = shard.blocks.upper_bound(expected);
        if (it == shard.blocks.begin()) continue;
        --it;
        if (it->second.maxSeq < expected) continue;
        const auto& blk = it->second;
        char mask[FECConfig::ACTUAL_N + 1];
        int ones = 0, missing_data = 0;
        for (int i = 0; i < FECConfig::ACTUAL_N; ++i) {
            mask[i] = blk.receivedMask[i] ? '1' : '0';
            ones += blk.receivedMask[i] ? 1 : 0;
        }
        mask[FECConfig::ACTUAL_N] = '\0';
        for (int i = 0; i < blk.expectedK; ++i) {
            if (!blk.isFillerMask[i] && !blk.receivedMask[i]) ++missing_data;
        }
        LOG_WARN("[AUD-停滞] 块 [%llu,%llu] 含 expected=%llu：mask=[%s] 已收 %d/%d "
                 "缺数据位 %d | state=%d retry=%d",
                 (unsigned long long)blk.minSeq, (unsigned long long)blk.maxSeq,
                 (unsigned long long)expected, mask, ones, FECConfig::ACTUAL_N,
                 missing_data, (int)blk.state, blk.retryCount);
        return;
    }
    LOG_WARN("[AUD-停滞] expected=%llu 无归属块 (UDP 首包全丢或已回收) ",
             (unsigned long long)expected);
}

} // namespace fec