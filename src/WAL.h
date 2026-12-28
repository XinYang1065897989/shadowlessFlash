// WAL.h
#pragma once

#include <mutex>
#include <atomic>
#include <string>
#include <thread>
#include <vector>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <functional>
#include <condition_variable>

#include "PlatformUtil.h"
#include "GlobalConfig.h"
#include "CorePlanner.h"
#include "Logger.h"

#if defined(_WIN32) || defined(_WIN64)
  #include <windows.h>
#else
  #include <sys/mman.h>
  #include <sys/stat.h>
  #include <fcntl.h>
  #include <unistd.h>
#endif

static constexpr size_t RECORD_SIZE = 16 + MAX_MSG_SIZE;
static_assert(RECORD_SIZE % 8 == 0, "RECORD_SIZE must stay constexpr for magic-div");

// ============================================================
// WALSegment —— 单个 WAL 段
//   公开成员保持 snake_case (struct 语义，直接访问) 
// ============================================================
struct WALSegment {
    uint32_t id;
    std::string filename;
    uint64_t start_seq;
    std::atomic<uint64_t> end_seq;
    std::atomic<uint64_t> file_size;
    size_t mapped_size;

    // 内存序：
    //   create_new_segment: store(true, relaxed)     (锁保护下) 
    //   append 段满:        store(false, release)    (需要发布之前写入) 
    //   所有读:             load(acquire)            (保守统一) 
    std::atomic<bool> is_active;
    std::atomic<bool> marked_for_recycle;

#if defined(_WIN32) || defined(_WIN64)
    HANDLE file_handle;
    HANDLE mapping_handle;
#else
    int fd;
#endif
    char* mapped_base;
    int io_fd;                  // 只读文件描述符，用于零拷贝/随机读取
    std::mutex io_fd_mu;        // 保护 io_fd 的惰性初始化

    std::atomic<bool> dirty{false};
    std::mutex write_mu;        // 段级写锁

    WALSegment();
    ~WALSegment();
    void close();

    WALSegment(const WALSegment&) = delete;
    WALSegment& operator=(const WALSegment&) = delete;
    WALSegment(WALSegment&&) = delete;
    WALSegment& operator=(WALSegment&&) = delete;
};

// [D] WAL 记录头 len 字段的位分配：低 24 位长度，高 8 位 fragState。
// 为什么挤在一个 uint32 里：RecordHeader 必须保持 16 字节——
// RECORD_SIZE = 16 + MAX_MSG_SIZE (见文件顶部定义) ，若 RecordHeader
// 变大，所有段布局 (records_per_seg_ 等) 与存量文件全部失效。
// 注意：RecordHeader 尺寸变更属于破坏性格式变更，须同步迁移存量段文件。
static constexpr uint32_t WAL_LEN_MASK    = 0x00FFFFFFu;
static constexpr int      WAL_STATE_SHIFT = 24;

// ============================================================
// WAL —— 预写日志
//
//   当前架构：单写者 (N=1) 
//     - 外部 append(seq, data, len) 单线程调用
//     - 内部 seg->write_mu 保护段内状态
//
//   多写者扩展路径 (未来需要时) ：
//     1. 对外接口不变
//     2. 核心映射：seq → (writer_id = seq % N, slot_idx = seq / N)
//     3. 需要改动：WALSegment 增加 writer_id；get/create 带 writer_id 参数
//     4. 不需要改动：回收条件、fsync、段满判断、replay
//     5. N=1 时退化为单 writer
// -------------------------------------------------------------
// [修改点1] 顶部注释正名：本组件是"重传缓冲" (进程存活期内可重传) ，
// 不是崩溃不丢数据的预写日志——publish 返回早于 append，mmap 刷盘 MS_ASYNC。
// 若未来需要 durability，须把 ack 门槛后移到落盘之后 (group commit) 。
// ============================================================
class WAL {
public:
    enum Mode { MODE_FWRITE = 0, MODE_MMAP = 1 };

    explicit WAL(const std::string& path, Mode mode = MODE_MMAP,
                 size_t segment_size_mb = 64);
    ~WAL();

    WAL(const WAL&) = delete;
    WAL& operator=(const WAL&) = delete;

    // --- 核心接口 ---
    void append(uint64_t seq, 
                const void* data, 
                uint32_t len,
                uint8_t fragState = FRAG_UNKNOWN);

    void replay(uint64_t begin, 
                uint64_t end,
                const std::function<void(uint64_t, 
                                         const void*, 
                                         uint32_t, 
                                         uint8_t)>& cb);

    // --- 查询接口 ---
    bool payloadInfo(uint64_t seq, 
                     uint64_t* out_offset,
                     uint32_t* out_len = nullptr, 
                     uint32_t* out_crc = nullptr,
                     uint8_t* out_state = nullptr);

    // --- 回收控制 ---
    void updateMinReadSeq(uint64_t min_seq);

    // --- 零拷贝接口 (返回 shared_ptr 防止回收)  ---
    bool getRecordLocation(uint64_t seq,
                           std::shared_ptr<WALSegment>& out_seg,
                           int& out_fd,
                           uint64_t& out_offset,
                           uint32_t& out_len,
                           uint8_t&  out_state,
                           uint32_t& out_crc);

    inline Mode mode() const { return mode_; }

    // [ADD] 读当前已写入的最大 seq + 1 (水位线) ，供 TCP 心跳使用
    uint64_t peekLatestSeq() const;

    // WAL 里最早还能重传的 seq = 最老存活段的 start_seq ([FIX-P0]) 。
    // 与 getRecordLocation 的服务能力严格一致；与消费水位 min_read_seq_
    // 无关 (后者是回收下界，受 RETENTION_MARGIN 保护后二者可相差 ~2s 数据量) 。
    uint64_t peekMinAvailableSeq() const;

    inline uint64_t appendFailures() const { return append_failures_.load(std::memory_order_relaxed); }

    // WAL.h public 区，appendFailures() 旁边：
    // 构造期建段失败 (磁盘不可写) 时为 false。main 启动后必须检查，
    // 否则进程带病运行：消息已上线、WAL 记不下来，洞必然永久化。
    inline bool healthy() const { return !segment_create_failed_.load(std::memory_order_acquire); }

    // [DIAG-LOC] 重传查找失败分类诊断 (配合 buildRetransmitResponse 的 items=0 问题) 
    // 计数器全部为实例成员：多实例 WAL 不串号；采样节流状态也内聚在此。
    struct LocDiag {
        std::atomic<uint64_t> hit{0};
        std::atomic<uint64_t> hit_placeholder{0}; // len==0 的占位记录 (发送端已知丢失) 
        std::atomic<uint64_t> miss_no_segment{0}; // findSegmentBySeq 落空
        std::atomic<uint64_t> miss_index{0};      // 槽位跳号 (从未 append) 
        std::atomic<uint64_t> miss_mismatch{0};   // 头校验 seq 不符 (仅逐条路径) 
        std::atomic<uint64_t> miss_io{0};         // pread/打开文件失败
        std::atomic<uint64_t> miss_len_corrupt{0};// len > MAX_MSG_SIZE (记录头损坏) 
        // [WAL-SERVE-BATCH] 批路径活跃度：调用次数 / FWRITE 实际 pread 块数
        // (MMAP 模式 chunks 恒 0 = 零系统调用，就是预期) 
        std::atomic<uint64_t> serve_calls{0};
        std::atomic<uint64_t> serve_chunks{0};
        std::atomic<uint64_t> ns_sample{0};
        std::atomic<uint64_t> ix_sample{0};
        void dump() const {
            LOG_INFO("[DIAG-LOC] HIT=%llu(placeholder=%llu) NO_SEG=%llu INDEX=%llu "
                     "MISMATCH=%llu IO=%llu LEN_CORRUPT=%llu | BATCH calls=%llu chunks=%llu",
                     (unsigned long long)hit.load(std::memory_order_relaxed),
                     (unsigned long long)hit_placeholder.load(std::memory_order_relaxed),
                     (unsigned long long)miss_no_segment.load(std::memory_order_relaxed),
                     (unsigned long long)miss_index.load(std::memory_order_relaxed),
                     (unsigned long long)miss_mismatch.load(std::memory_order_relaxed),
                     (unsigned long long)miss_io.load(std::memory_order_relaxed),
                     (unsigned long long)miss_len_corrupt.load(std::memory_order_relaxed),
                     (unsigned long long)serve_calls.load(std::memory_order_relaxed),
                     (unsigned long long)serve_chunks.load(std::memory_order_relaxed));
        }
    };

    inline const LocDiag& locDiag() const { return loc_diag_; }

    // ============================================================
    // [DIAG-PROBE] 重传命中诊断：真未命中 vs 假未命中
    //
    // 原委：[DIAG-LOC] 六桶只在"查不到"时计数，回答不了排障两问：
    // 这条 seq 本来该不该在 WAL 里？
    //   不该在 → 真未命中 (已回收/尚未写入) ——重传响应上报 hole
    //            是正确动作，WAL 本身健康；
    //   该在却查不到 → 假未命中 (段链断裂/网格错位/IO 故障) ——
    //            发送端 bug，必须带现场告警。
    // 本接口在重传未命中时被 NetSender::buildRetransmitResponse 调用，
    // 输出一份"WAL 镜像断面"：全局窗口 + 候选段账本 + 网格直查/二分读回。
    //
    // 纪律：
    // - 只读诊断，不改状态；不消耗重传令牌 (token 只计费真实 payload) 
    // - segments_mu_ 内只做快照与段定位；locateRecordIndex /
    //   getRecordLocation 在锁外调用 (它们各自持锁，嵌套即死锁) 
    // - 候选段以 shared_ptr 拷贝钉住生命期——与 recycleLoop 的
    //   use_count()==1 退役检查同一机制，诊断期间段不会被回收
    // - 冷路径：仅在未命中时调用，热路径零成本
    // ============================================================
    enum class ProbeClass : uint8_t {
        PROBE_HIT = 0,           // 能命中且 len>0：getRecordLocation 会成功
        PROBE_PLACEHOLDER = 1,    // 命中的是占位记录 (len=0) ：可服务，语义=空洞
        PROBE_MISS_BEHIND = 2,    // 真未命中：seq < 存活窗口下限 (已被回收) 
        PROBE_MISS_AHEAD = 3,     // 真未命中：seq > 已追加最大值 (尚未写入) 
        PROBE_FALSE_INDEX = 4,    // 假未命中：段在，locateRecordIndex 直查+二分皆失败
        PROBE_FALSE_IO = 5        // 假未命中：定位到下标，getRecordLocation 读取失败
    };

    struct ProbeReport {
        // ---- 请求 ----
        uint64_t seq = 0;
        // ---- 结论 ----
        ProbeClass cls = ProbeClass::PROBE_FALSE_INDEX;
        // ---- 镜像断面·全局窗口 ----
        size_t   seg_count = 0;        // segments_ 存活段数
        uint64_t first_start_seq = 0;  // 最早段 start_seq
        uint64_t last_end_seq = 0;     // 最后段 end_seq = 已追加最大值
        uint64_t min_avail_seq = 0;    // peekMinAvailableSeq()：服务能力真相
        uint64_t min_read_seq = 0;    // 消费水位 (recycle 判决基准) 
        bool     create_failed = false; // 建段熔断中？
        uint64_t append_failures = 0;  // append 累计失败 (假未命中的根因旁证) 
        // ---- 镜像断面·候选段账本 ----
        bool     seg_found = false;
        uint32_t seg_id = 0;
        uint64_t seg_start_seq = 0;
        uint64_t seg_end_seq = 0;      // 段内最后一条已追加 seq
        uint64_t seg_written = 0;      // (file_size-段头)/RECORD_SIZE：已写记录数
        bool     seg_active = false;
        // ---- 镜像断面·网格 ----
        int64_t  grid_direct_idx = -1; // 直查下标 seq-start_seq (-1=越界未查) 
        uint64_t grid_direct_seq = 0;  // 直查下标读回的 seq (≠seq 即错位，肉眼可见) 
        int64_t  grid_final_idx = -1;   // locateRecordIndex 最终定位 (含二分回退) 
        // ---- 命中记录概况 ----
        uint32_t rec_len = 0;
        uint8_t  rec_frag = 0xFF;
    };

    // 返回 true ⟺ 该 seq 可被 getRecordLocation 服务 (HIT 或 PLACEHOLDER) 
    bool probeRetransmitHit(uint64_t seq, ProbeReport& r);
    // 断面格式化为单行日志 (实现见 WAL.cxx) 
    std::string formatProbeReport(const ProbeReport& r) const;
    // ============================================================
    // [WAL-SERVE-BATCH] 批量重传服务 —— 一个连续请求区间一次走完
    // 原委：500k 实测修复带宽钉死 ~50k 条/s，[AUD-头] 比值 ~18µs/条
    // 与 3072 时代持平 (线性主导) 。逐条路径的成本大头是
    // "每条一次 ::pread 系统调用 (MMAP 模式下 payload 仍走 pread) "
    // 与"每条一次 segments_mu_ 加锁" (与 fsyncLoop 每 100µs 的全段
    // 快照抢锁) ——15705 条响应 = 15705 次 syscall + 2×15705 次锁。
    // 原理：WAL 记录定长 (RECORD_SIZE) 、段内按槽位网格排布、seq 严格
    // 递增 (单写者按序 append) ——连续 seq 区间 = 段内连续槽位 =
    // 连续字节区间。本接口对 [b,e) 做：一次段定位 (一次锁) + 一次
    // 下界定位，MMAP 模式直接在映射上网格化游走 (零系统调用、零拷贝
    // 读) ，FWRITE 模式按 SERVE_CHUNK_RECORDS 一块一次 pread。
    // 每条真实记录收敛为：解析头 + 调用方 memcpy (响应拼装本来就要
    // 一次 memcpy) + 调用方令牌计费——目标 18µs → <1µs/条。
    // 跳号语义 (DataFetcher 越洞 → 该 seq 从未 append) ：段内槽位
    // 存的是后续 seq，游走时 stored_seq > cur 即判定 [cur, stored)
    // 为洞，逐个上报 on_hole——与逐条路径 locateRecordIndex 失败 →
    // hole 的语义严格一致。DIAG-LOC 计数 (hit/placeholder/miss_index/
    // miss_no_segment) 同口径累加，[DIAG-LOC] dump 前后可比；
    // 新增 serve_calls/serve_chunks 观测批路径活跃度。
    // 契约：payload 指针仅在 on_item 返回前有效 (指向 mmap 或
    // 线程本地批缓冲) ，调用方必须立即拷走；RETRY = "重试同一条"
    // (调用方的令牌等待) ，调用方必须保证终止 (NetSender 侧有
    // bw_retry 上限) 。
    // ============================================================
    enum class BatchCtl : uint8_t { CONTINUE = 0, STOP = 1, RETRY = 2 };
    struct BatchServeStats {
        uint64_t items = 0;      // on_item 成功输出条数 (含 len==0 占位) 
        uint64_t holes = 0;      // on_hole 上报洞数
        bool stopped = false;    // 被调用方叫停
    };
    using BatchItemCb = std::function<BatchCtl(uint64_t seq, const uint8_t* payload,
                                               uint32_t len, uint8_t fragState, uint32_t crc)>;
    using BatchHoleCb = std::function<bool(uint64_t seq)>;   // 返回 false = 叫停
    BatchServeStats serveRangeBatch(uint64_t b, uint64_t e,
                                    const BatchItemCb& on_item,
                                    const BatchHoleCb& on_hole);

private:
    LocDiag loc_diag_;   // mutable 不需要：dump 在 const 路径只读
    uint64_t fsync_dump_tick_{0};   // fsyncLoop 周期 dump 用 (单线程访问，无需原子) 

    struct SegmentHeader {
        uint64_t start_seq;
        uint64_t end_seq;
        uint32_t record_count;
        uint8_t  reserved[28];
    };
    static_assert(sizeof(SegmentHeader) == 48, "SegmentHeader size mismatch");

    void createNewSegment();
    std::shared_ptr<WALSegment> getActiveSegment();
    std::shared_ptr<WALSegment> findSegmentBySeq(uint64_t seq);

    void recycleLoop();
    void fsyncLoop();

    std::string base_path_;
    Mode mode_;
    size_t segment_size_;
    size_t records_per_seg_;
    std::atomic<bool> running_;
    std::atomic<uint32_t> current_segment_id_;

    std::vector<std::shared_ptr<WALSegment>> segments_;
    mutable std::mutex segments_mu_;

    std::atomic<uint64_t> min_read_seq_;

    std::thread fsync_thread_;
    std::thread recycle_thread_;

    // [修改点1] 段对象池：回收的段连同 fd/mmap/io_fd 一起保活，
    // createNewSegment 优先复用。与 segments_ 共用 segments_mu_。
    // 原委：旧实现回收只释放进程内资源、文件从不删除 (磁盘 ~272MB/s 只增不减) ；
    // 方案A (删除重建) 虽止住泄漏，但每秒 ~4 次 create/ftruncate/mmap 开销仍在。
    // 池化把磁盘钉在"窗口 + 池上限"，并让建段走热路径。
    std::vector<std::shared_ptr<WALSegment>> segment_pool_;
    static constexpr size_t SEGMENT_POOL_MAX = 4;   // 4 × 64MB = 256MB 热备

    // [修改点2] 回收线程停机唤醒 (与问题六共用) 
    std::mutex wake_mu_;
    std::condition_variable wake_cv_;

    // [修改点5] 直查 + 头校验 + 二分回退：任何原因破坏连续性都可自愈，
    // 不再静默错读。
    bool readSeqAt(const WALSegment& seg, uint64_t idx, uint64_t& out_seq);
    bool locateRecordIndex(const std::shared_ptr<WALSegment>& seg,
                           uint64_t seq, 
                           uint64_t& out_idx);
    // ============================================================
    // [WAL-SERVE-BATCH] 批读辅助 (私有) 
    // ============================================================
    // 下界定位：第一个 stored_seq >= seq 的槽位下标；全小于 seq 时返回 written。
    // 与 locateRecordIndex 的差别：后者回答"这条 seq 的槽位" (不存在即失败) ，
    // 本函数回答"从哪个槽位开始游走" (b 本身可以是洞) 。复用 readSeqAt 与
    // 同一套直查+二分 (mmap 模式二分约 18 次 memcpy，每块一次，可忽略) 。
    bool locateLowerBoundIdx(const std::shared_ptr<WALSegment>& seg, uint64_t seq, uint64_t& out_idx);
    // 惰性打开段只读 fd (与 getRecordLocation 内联逻辑同款；仅 FWRITE 模式用) 
    int ensureIoFd(const std::shared_ptr<WALSegment>& seg);
    // FWRITE 模式批读块粒度：2048 条 × 272B ≈ 557KB/pread
    // 原理：15705 条请求 ≈ 8 次 pread (原 15705 次) ；块太大浪费局部性，
    // 块太小系统调用回升；2048 让 syscall 摊到 ~0.03µs/条，线程本地
    // 缓冲 ~557KB/worker 可接受。MMAP 生产模式不受此影响。
    static constexpr uint64_t SERVE_CHUNK_RECORDS = 2048;

    std::atomic<uint64_t> append_failures_{0};   // [修改点2]
    // [修改点1] 原 getActiveSegment 每条 append 都在 segments_mu_ 内线性扫 vector。
    // 用 shared_ptr + 原子加载：引用计数钉住生命周期，杜绝"拿到指针的瞬间
    // 段被回收析构"的竞态 (裸指针缓存做不到) 。
    std::shared_ptr<WALSegment> active_cache_;
    std::atomic<bool> segment_create_failed_{false};

    // 保留余量：消费指针之后再多留 ~2s 数据 (1M msg/s × 2s ≈ 8M 条) ，
    // 覆盖 broker 5s 上报周期 + 回收 500ms 节奏 + 接收端重传往返。
    // 没有它，跳过/消费抖动会直接反映成 WAL 骤缩，形成
    // "跳过→回收→更补不上→跳更大"的正反馈 (本次 530 万条雪崩的燃料) 。
    static constexpr uint64_t RETENTION_MARGIN = 8000000;  // 按实际速率调
};