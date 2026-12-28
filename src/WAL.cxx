// WAL.cxx
#include "WAL.h"
#include "Logger.h"
#include <cstring>
#include <cstdio>
#include <chrono>
#include <thread>
#include <algorithm>
#include <errno.h>
// [MODIFIED] P1-3: pwritev 需要 sys/uio.h (仅 Linux 路径使用) 
#if !defined(_WIN32) && !defined(_WIN64)
  #include <sys/uio.h>
#endif

// ============================================================
// WALSegment 实现
// ============================================================
WALSegment::WALSegment()
    : id(0), start_seq(0), end_seq(0), file_size(0), mapped_size(0),
      is_active(false), marked_for_recycle(false)
#if defined(_WIN32) || defined(_WIN64)
      , file_handle(INVALID_HANDLE_VALUE), mapping_handle(NULL)
#else
      , fd(-1)
#endif
      , mapped_base(NULL), io_fd(-1)
{}

WALSegment::~WALSegment() { close(); }

void WALSegment::close() {
#if defined(_WIN32) || defined(_WIN64)
    if (mapped_base) { UnmapViewOfFile(mapped_base); mapped_base = NULL; }
    if (mapping_handle) { CloseHandle(mapping_handle); mapping_handle = NULL; }
    if (file_handle != INVALID_HANDLE_VALUE) {
        CloseHandle(file_handle);
        file_handle = INVALID_HANDLE_VALUE;
    }
#else
    if (mapped_base) { ::munmap(mapped_base, mapped_size); mapped_base = NULL; }
    if (fd >= 0) { ::close(fd); fd = -1; }
#endif
    if (io_fd >= 0) {
#if defined(_WIN32) || defined(_WIN64)
        ::_close(io_fd);
#else
        ::close(io_fd);
#endif
        io_fd = -1;
    }
}

// ============================================================
// WAL 构造 / 析构
// ============================================================
WAL::WAL(const std::string& path, Mode mode, size_t segment_size_mb)
    : base_path_(path), mode_(mode),
      segment_size_(segment_size_mb * 1024ULL * 1024ULL),
      records_per_seg_(segment_size_ / RECORD_SIZE),
      running_(true), current_segment_id_(0), min_read_seq_(0)
{
    createNewSegment();
    fsync_thread_ = std::thread(&WAL::fsyncLoop, this);
    recycle_thread_ = std::thread(&WAL::recycleLoop, this);
}

WAL::~WAL() {
    // [DIAG-LOC] 退出前输出重传查找分布 (六个桶) 
    loc_diag_.dump();

    running_.store(false);
    wake_cv_.notify_all();                    // [修改点10] 立即唤醒回收线程
    if (fsync_thread_.joinable()) fsync_thread_.join();
    if (recycle_thread_.joinable()) recycle_thread_.join();

    // [修改点11] 优雅退出清理全部段文件 (窗口段 + 池中段) 。
    // 原委：当前系统没有重启 replay 语义，保留文件只会跨运行泄漏磁盘。
    // ⚠ 语义决策点：若未来引入"重启恢复"，此处要改为保留窗口段、只清池。
    std::vector<std::shared_ptr<WALSegment>> all;
    {
        std::lock_guard<std::mutex> lk(segments_mu_);
        all.swap(segments_);
        for (auto& s : segment_pool_) all.push_back(std::move(s));
        segment_pool_.clear();
    }
    std::vector<std::string> names;
    for (auto& s : all) names.push_back(s->filename);
    // [补] 释放活动段缓存持有的最后一份引用，确保所有句柄在删文件前关闭
    //  (Windows 不允许删除仍打开的文件；Linux 也保持顺序一致) 
    std::atomic_store(&active_cache_, std::shared_ptr<WALSegment>());
    all.clear();  // 析构：munmap + close
    for (auto& n : names) ::remove(n.c_str());
    // 注：崩溃残留的旧段文件本函数管不到，可选在 WAL 构造时按
    // base_path_ 前缀清扫一次 (当前无恢复语义，清扫是安全的) 。
}

// ============================================================
// append —— 追加一条记录
// ============================================================
void WAL::append(uint64_t seq, 
                 const void* data, 
                 uint32_t len, 
                 uint8_t fragState) {
    // CRC 在锁外计算：缩短临界区
    uint32_t crc = crc32_calc(data, len);

    // [MODIFIED] P1-3: RecordHeader 提升到函数级，两种模式共用，
    //   避免在每个分支内重复定义。
    struct RecordHeader {
        uint64_t seq;
        uint32_t len;
        uint32_t crc;
    };
    static_assert(sizeof(RecordHeader) == 16, "RecordHeader must be 16 bytes");
    // [D] fragState 塞进 len 高 8 位；低 24 位仍是真实长度，读取方必须掩码
    const uint32_t packedLen =
        (len & WAL_LEN_MASK) | (static_cast<uint32_t>(fragState) << WAL_STATE_SHIFT);
    RecordHeader hdr{seq, packedLen, crc};

    while (true) {
        if (segment_create_failed_.load(std::memory_order_acquire)) {
            append_failures_.fetch_add(1, std::memory_order_relaxed);
            LOG_WARN(5000, "段创建失败, 无逃生通道!");
            std::this_thread::sleep_for(std::chrono::milliseconds(10)); // 退避，不烧核
            // 不再走下方段满重试，直接继续循环等恢复；恢复由后续 createNewSegment 成功时清除
            continue;
        }
        // ---- 获取当前活动段 ----
        std::shared_ptr<WALSegment> seg = getActiveSegment();
        if (!seg) {
            createNewSegment();
            seg = getActiveSegment();
            if (!seg) {
                append_failures_.fetch_add(1, std::memory_order_relaxed); // [修改点3] 静默丢弃改为可量化
                LOG_ERROR("无法获取活动段，消息 seq=%llu 丢弃",
                          (unsigned long long)seq);
                return;
            }
        }

        std::unique_lock<std::mutex> lk(seg->write_mu);

        uint64_t cur = seg->file_size.load(std::memory_order_relaxed);
        // [FIX] record_index 语义：file_size 起点是 sizeof(SegmentHeader)，
        //   不是 0。旧写法 `cur / RECORD_SIZE` 只是因为 SegmentHeader(48)
        //   小于 RECORD_SIZE(272) 才巧合正确；一旦段头改大就全错。
        uint64_t record_index = (cur - sizeof(SegmentHeader)) / RECORD_SIZE;

        // ---- 段满检查 ----
        if (record_index >= records_per_seg_) {
            seg->is_active.store(false, std::memory_order_release);
            lk.unlock();
            createNewSegment();
            continue;   // 循环回到顶部，用新段重试
        }

        // ---- 写入记录 ----
        uint64_t offset = cur;

        if (mode_ == MODE_MMAP) {
            // [MODIFIED] P1-3: mmap 路径保持不变——已经是直接写内存，
            //   无需中间 buffer。两次 memcpy 分别写头与 payload 到 mmap 区。
            if (!seg->mapped_base) {
                append_failures_.fetch_add(1, std::memory_order_relaxed); // [补] 写入失败才计入
                LOG_ERROR("mmap 基址为空，seq=%llu",
                          (unsigned long long)seq);
                return;
            }

            char* dst = seg->mapped_base + offset;
            memcpy(dst, &hdr, 16);
            if (len > 0) {
                memcpy(dst + 16, data, len);
            }
        } else {
            // [MODIFIED] P1-3: 消除栈 buffer 和 256B memset。
            //
            //   旧实现：栈上 record[272] → memcpy 头 → memset 256B 零
            //           → memcpy payload → pwrite 272B
            //   新实现：pwritev 两段 (16B 头, lenB payload) 直接落盘
            //
            //   尾部 [16+len, 272) 字节不再显式写。该区域由 createNewSegment
            //   里的 ftruncate 预分配，POSIX 语义保证首次读取返回零；且 WAL
            //   是只追加的，同一 offset 不会写第二次，读取端只读 [0, 16+len)，
            //   与旧实现的显式零语义完全等价。
#if defined(_WIN32) || defined(_WIN64)
            // Windows: 两次 WriteFile 分别写头与 payload，避免中间 buffer
            //   和栈数据泄漏。
            HANDLE hFile = seg->file_handle;

            OVERLAPPED ov1 = {0};
            ov1.Offset     = (DWORD)(offset & 0xFFFFFFFF);
            ov1.OffsetHigh = (DWORD)(offset >> 32);
            DWORD written1 = 0;
            if (!WriteFile(hFile, &hdr, 16, &written1, &ov1)
                    || written1 != 16) {
                append_failures_.fetch_add(1, std::memory_order_relaxed); // [修改点3] 静默丢弃改为可量化
                LOG_ERROR_SYS("WriteFile 头部失败 seq=%llu, offset=%llu",
                              (unsigned long long)seq,
                              (unsigned long long)offset);
                return;
            }

            if (len > 0) {
                uint64_t payload_off = offset + 16;
                OVERLAPPED ov2 = {0};
                ov2.Offset     = (DWORD)(payload_off & 0xFFFFFFFF);
                ov2.OffsetHigh = (DWORD)(payload_off >> 32);
                DWORD written2 = 0;
                if (!WriteFile(hFile, data, len, &written2, &ov2)
                        || written2 != len) {
                    append_failures_.fetch_add(1, std::memory_order_relaxed); // [修改点3] 静默丢弃改为可量化
                    LOG_ERROR_SYS("WriteFile payload 失败 seq=%llu, "
                                  "offset=%llu, len=%u",
                                  (unsigned long long)seq,
                                  (unsigned long long)payload_off, len);
                    return;
                }
            }
#else
            int fd = seg->fd;
            if (fd < 0) {
                append_failures_.fetch_add(1, std::memory_order_relaxed); // [修改点3] 静默丢弃改为可量化
                LOG_ERROR("无效的 fd，seq=%llu", (unsigned long long)seq);
                return;
            }

            struct iovec iov[2];
            iov[0].iov_base = &hdr;
            iov[0].iov_len  = 16;
            iov[1].iov_base = const_cast<void*>(data);
            iov[1].iov_len  = len;
            int iovcnt = (len > 0) ? 2 : 1;

            ssize_t n = ::pwritev(fd, iov, iovcnt,
                                  static_cast<off_t>(offset));
            if (n != (ssize_t)(16 + len)) {
                append_failures_.fetch_add(1, std::memory_order_relaxed); // [修改点3] 静默丢弃改为可量化
                LOG_ERROR_SYS("pwritev 失败 seq=%llu, offset=%llu, "
                              "期望 %llu, 实际 %zd",
                              (unsigned long long)seq,
                              (unsigned long long)offset,
                              (unsigned long long)(16 + len), n);
                return;
            }
#endif
        }

        // ---- 更新段状态 ----
        seg->file_size.store(cur + RECORD_SIZE, std::memory_order_release);
        seg->end_seq.store(seq, std::memory_order_release);
        seg->dirty.store(true, std::memory_order_release);

        return;
    }
}

// ============================================================
// replay —— 重放指定区间的记录
// ============================================================
void WAL::replay(uint64_t begin, 
                 uint64_t end,
                 const std::function<void(uint64_t, 
                                          const void*, 
                                          uint32_t,
                                          uint8_t)>& cb) {
    if (begin >= end) return;

    // ---- 定位段 ----
    std::shared_ptr<WALSegment> seg = findSegmentBySeq(begin);

    if (!seg) {
        // begin 已被回收/超出范围：属预期 (重传晚到) ，不再 fallback 到
        // 活动段——旧 fallback 会把 begin 映射进错误段的索引区间。
        LOG_DEBUG(1000, "replay: begin=%llu 不在保留范围内", (unsigned long long)begin);
        return;
    }

    uint64_t seg_end_seq = seg->end_seq.load(std::memory_order_acquire);
    if (begin > seg_end_seq) return;

    // ---- 计算遍历范围 ----
    // [FIX-BUG] 与 payloadInfo/getRecordLocation 同构：
    // 直查 + 头校验 + 二分回退 (locateRecordIndex) ，不再假设段内占位连续。
    // begin == start_seq 时 idx=0 直查也成立，走同一入口减少分支。
    uint64_t start_idx = 0;
    if (!locateRecordIndex(seg, begin, start_idx)) {
        LOG_WARN(1000, "replay: begin=%llu 在段 %u 内定位失败，放弃本段",
                 (unsigned long long)begin, seg->id);
        return;
    }
    
    // end 边界仍按占位推算上界即可——它只影响遍历终点，多读的记录会被
    // 后面逐条的真实 seq 校验过滤，不会错读。
    uint64_t req_end_in_seg = (end < seg_end_seq) ? end : (seg_end_seq + 1);
    if (req_end_in_seg <= seg->start_seq) return;

    uint64_t end_idx = req_end_in_seg - seg->start_seq;

    uint64_t written_size = seg->file_size.load(std::memory_order_acquire);
    uint64_t written_records = (written_size - sizeof(SegmentHeader)) / RECORD_SIZE;
    if (end_idx > written_records) end_idx = written_records;
    if (start_idx >= end_idx) return;

    // ---- 遍历段内记录 ----
    for (uint64_t idx = start_idx; idx < end_idx; ++idx) {
        uint64_t offset = sizeof(SegmentHeader) + idx * RECORD_SIZE;
        uint8_t buf[RECORD_SIZE];
        if (mode_ == MODE_MMAP) {
            if (!seg->mapped_base) {
                LOG_ERROR("mmap 基址为空，跳过 idx=%llu",
                          (unsigned long long)idx);
                return;
            }
            memcpy(buf, seg->mapped_base + offset, RECORD_SIZE);
        } else {
#if defined(_WIN32) || defined(_WIN64)
            HANDLE hFile = seg->file_handle;
            OVERLAPPED ov = {0};
            ov.Offset = (DWORD)(offset & 0xFFFFFFFF);
            ov.OffsetHigh = (DWORD)(offset >> 32);
            DWORD read = 0;
            if (!ReadFile(hFile, buf, RECORD_SIZE, &read, &ov)
                    || read != RECORD_SIZE) {
                LOG_ERROR_SYS("ReadFile 失败 offset=%llu",
                              (unsigned long long)offset);
                continue;
            }
#else
            int fd = seg->fd;
            if (fd < 0) {
                LOG_ERROR("无效 fd, offset=%llu",
                          (unsigned long long)offset);
                continue;
            }
            ssize_t n = ::pread(fd, buf, RECORD_SIZE, offset);
            if (n != (ssize_t)RECORD_SIZE) {
                LOG_ERROR_SYS("pread 失败 offset=%llu, 期望 %llu, 实际 %zd",
                              (unsigned long long)offset,
                              (unsigned long long)RECORD_SIZE, n);
                continue;
            }
#endif
        }

        uint64_t seq;
        memcpy(&seq, buf, 8);

        // 期望 seq 校验：防止命中未写入的记录
        uint64_t expected_seq = seg->start_seq + idx;
        if (seq != expected_seq) continue;

        uint32_t packedLen, 
                 crc;
        memcpy(&packedLen, buf + 8, 4);
        memcpy(&crc, buf + 12, 4);

        if (seq >= begin && seq < end) {
            const uint32_t len = packedLen & WAL_LEN_MASK;                    // [D]
            const uint8_t  st  = static_cast<uint8_t>(packedLen >> WAL_STATE_SHIFT);
            if (crc32_calc(buf + 16, len) == crc) {
                cb(seq, buf + 16, len, st);                                   // [D]
            } else {
                LOG_WARN("CRC 校验失败 seq=%llu", (unsigned long long)seq);
            }
        }
    }
}

// ============================================================
// payloadInfo —— 查询某条记录的 payload 位置
// ============================================================
bool WAL::payloadInfo(uint64_t seq, 
                      uint64_t* out_offset,
                      uint32_t* out_len, 
                      uint32_t* out_crc,
                      uint8_t* out_state) {
    std::shared_ptr<WALSegment> seg = findSegmentBySeq(seq);
    if (!seg) {
        LOG_ERROR("找不到 seq=%llu 的段", (unsigned long long)seq);
        return false;
    }

    // [补齐] 与 getRecordLocation 同构：直查 + 头校验 + 二分回退。
    // 原实现 idx = seq - start_seq 直接乘 RECORD_SIZE，
    // 任何原因破坏段内连续性都会整段错位。
    uint64_t idx = 0;
    if (!locateRecordIndex(seg, seq, idx)) {
        LOG_ERROR("seq=%llu 在段 %u 内定位失败",
                  (unsigned long long)seq, seg->id);
        return false;
    }
    uint64_t offset = sizeof(SegmentHeader) + idx * RECORD_SIZE;

    uint8_t buf[16];
    if (mode_ == MODE_MMAP) {
        if (!seg->mapped_base) {
            LOG_ERROR("mmap 基址为空 seq=%llu", (unsigned long long)seq);
            return false;
        }
        memcpy(buf, seg->mapped_base + offset, 16);
    } else {
#if defined(_WIN32) || defined(_WIN64)
        HANDLE hFile = seg->file_handle;
        OVERLAPPED ov = {0};
        ov.Offset = (DWORD)(offset & 0xFFFFFFFF);
        ov.OffsetHigh = (DWORD)(offset >> 32);
        DWORD read = 0;
        if (!ReadFile(hFile, buf, 16, &read, &ov) || read != 16) {
            LOG_ERROR_SYS("ReadFile 失败 offset=%llu",
                          (unsigned long long)offset);
            return false;
        }
#else
        int fd = seg->fd;
        if (fd < 0) {
            LOG_ERROR("无效 fd, offset=%llu", (unsigned long long)offset);
            return false;
        }
        ssize_t n = ::pread(fd, buf, 16, offset);
        if (n != 16) {
            LOG_ERROR_SYS("pread 失败 offset=%llu, 期望 16, 实际 %zd",
                          (unsigned long long)offset, n);
            return false;
        }
#endif
    }

    uint64_t seq_read;
    uint32_t packedLen, crc;
    memcpy(&seq_read, buf, 8);
    memcpy(&packedLen, buf + 8, 4);
    memcpy(&crc, buf + 12, 4);
    if (seq_read != seq) {
        LOG_ERROR("seq 不匹配: 请求=%llu, 读到=%llu",
                  (unsigned long long)seq, (unsigned long long)seq_read);
        return false;
    }

    const uint32_t len = packedLen & WAL_LEN_MASK;          // [D] 必须掩码
    const uint8_t  st  = static_cast<uint8_t>(packedLen >> WAL_STATE_SHIFT);
    *out_offset = offset + 16;
    if (out_len) *out_len = len;
    if (out_crc) *out_crc = crc;
    if (out_state) *out_state = st;                          // [D] 新出参
    return true;
}

// ============================================================
// updateMinReadSeq —— 更新最小读指针
// ============================================================
void WAL::updateMinReadSeq(uint64_t min_seq) {
    min_read_seq_.store(min_seq, std::memory_order_release);
    std::lock_guard<std::mutex> lk(segments_mu_);
    for (auto& seg : segments_) {
        if (!seg->is_active.load(std::memory_order_acquire) &&
            seg->end_seq.load(std::memory_order_acquire) < min_seq) {
            seg->marked_for_recycle.store(true, std::memory_order_relaxed);
        }
    }
}

// ============================================================
// getRecordLocation —— 零拷贝获取记录位置
// ============================================================
bool WAL::getRecordLocation(uint64_t seq,
                            std::shared_ptr<WALSegment>& out_seg,
                            int& out_fd,
                            uint64_t& out_offset,
                            uint32_t& out_len,
                            uint8_t&  out_state,
                            uint32_t& out_crc) {
    auto seg = findSegmentBySeq(seq);
    if (!seg) {
        // [DIAG-LOC] 出口1：段范围不覆盖。
        // min_read_seq_ 一并列出：若 NO_SEG 主导且 seq < min_read_seq_，
        // 判决是"回收超前于空洞" (消费水位失真) ，去追 updateMinReadSeq 调用方；
        // 若 seq >> min_read_seq_ 仍 NO_SEG，则是段范围链本身断裂。
        loc_diag_.miss_no_segment.fetch_add(1, std::memory_order_relaxed);
        const uint64_t c = loc_diag_.ns_sample.fetch_add(1, std::memory_order_relaxed);
        if (c < 10 || c % 100000 == 0) {
            LOG_WARN("[DIAG-LOC] NO_SEGMENT seq=%llu oldest_start=%llu "
                     "latest=%llu min_read=%llu (count=%llu)",
                     (unsigned long long)seq,
                     (unsigned long long)peekMinAvailableSeq(),
                     (unsigned long long)peekLatestSeq(),
                     (unsigned long long)min_read_seq_.load(std::memory_order_relaxed),
                     (unsigned long long)(c + 1));
        }
        LOG_DEBUG(1000, "seq=%llu 不在保留范围内 (oldest=%llu)",
                  (unsigned long long)seq, (unsigned long long)peekMinAvailableSeq());
        return false;
    }

    uint64_t idx = 0;
    if (!locateRecordIndex(seg, seq, idx)) {
        // [DIAG-LOC] 出口2：段在、但段内查不到 (直查+二分都 miss) 
        // → 段内 seq 跳号：这条 seq 从未被 append (发送端主动丢弃) 
        loc_diag_.miss_index.fetch_add(1, std::memory_order_relaxed);
        const uint64_t c = loc_diag_.ix_sample.fetch_add(1, std::memory_order_relaxed);
        if (c < 10 || c % 100000 == 0) {
            LOG_WARN("[DIAG-LOC] INDEX_MISS seg=%u seq=%llu seg_range=[%llu,%llu] "
                     "(count=%llu) —— 段内跳号，该 seq 可能从未写入 WAL",
                     seg->id, (unsigned long long)seq,
                     (unsigned long long)seg->start_seq,           // ← 普通 uint64_t，直接读
                     (unsigned long long)seg->end_seq.load(std::memory_order_acquire),  // ← atomic，保留
                     (unsigned long long)(c + 1));
        }
        return false;
    }


    uint64_t payload_offset = sizeof(SegmentHeader) + idx * RECORD_SIZE + 16;
    uint64_t header_offset = payload_offset - 16;
    uint8_t header[16];

    if (mode_ == MODE_MMAP) {
        if (!seg->mapped_base) {
            loc_diag_.miss_io.fetch_add(1, std::memory_order_relaxed);
            LOG_ERROR("mmap 基址为空 seq=%llu", (unsigned long long)seq);
            return false;
        }
        memcpy(header, seg->mapped_base + header_offset, 16);
    } else {
        int fd;
        {
            std::lock_guard<std::mutex> lk(seg->io_fd_mu);
            if (seg->io_fd == -1) {
#if defined(_WIN32) || defined(_WIN64)
                HANDLE h = CreateFileA(seg->filename.c_str(), GENERIC_READ,
                                       FILE_SHARE_READ, NULL, OPEN_EXISTING,
                                       FILE_ATTRIBUTE_NORMAL, NULL);
                if (h == INVALID_HANDLE_VALUE) {
                    loc_diag_.miss_io.fetch_add(1, std::memory_order_relaxed);
                    LOG_ERROR_SYS("打开文件失败 seq=%llu, file=%s",
                                  (unsigned long long)seq, seg->filename.c_str());
                    return false;
                }
                seg->io_fd = ::_open_osfhandle((intptr_t)h, _O_RDONLY);
                if (seg->io_fd == -1) {
                    loc_diag_.miss_io.fetch_add(1, std::memory_order_relaxed);
                    CloseHandle(h);
                    LOG_ERROR_SYS("转换句柄失败 seq=%llu", (unsigned long long)seq);
                    return false;
                }
#else
                seg->io_fd = ::open(seg->filename.c_str(), O_RDONLY);
                if (seg->io_fd < 0) {
                    loc_diag_.miss_io.fetch_add(1, std::memory_order_relaxed);
                    LOG_ERROR_SYS("打开文件失败 seq=%llu, file=%s",
                                  (unsigned long long)seq, seg->filename.c_str());
                    return false;
                }
#endif
            }
            fd = seg->io_fd;
        }
        if (fd < 0) {
            loc_diag_.miss_io.fetch_add(1, std::memory_order_relaxed);
            LOG_ERROR("io_fd 无效 seq=%llu", (unsigned long long)seq);
            return false;
        }
#if defined(_WIN32) || defined(_WIN64)
        OVERLAPPED ov = {0};
        ov.Offset = (DWORD)(header_offset & 0xFFFFFFFF);
        ov.OffsetHigh = (DWORD)(header_offset >> 32);
        DWORD read = 0;
        if (!ReadFile((HANDLE)_get_osfhandle(fd), header, 16, &read, &ov) || read != 16) {
            loc_diag_.miss_io.fetch_add(1, std::memory_order_relaxed);
            LOG_ERROR_SYS("ReadFile 头部失败 seq=%llu offset=%llu",
                          (unsigned long long)seq, (unsigned long long)header_offset);
            return false;
        }
#else
        ssize_t n = ::pread(fd, header, 16, header_offset);
        if (n != 16) {
            loc_diag_.miss_io.fetch_add(1, std::memory_order_relaxed);
            LOG_ERROR_SYS("pread 头部失败 seq=%llu offset=%llu, 期望 16, 实际 %zd",
                          (unsigned long long)seq, (unsigned long long)header_offset, n);
            return false;
        }
#endif
    }

    uint64_t seq_read;
    memcpy(&seq_read, header, 8);
    if (seq_read != seq) {
        // [DIAG-LOC] 出口3：头校验不符 (布局错位类) 
        loc_diag_.miss_mismatch.fetch_add(1, std::memory_order_relaxed);
        LOG_ERROR("seq 不匹配: 请求=%llu, 读到=%llu",
                  (unsigned long long)seq, (unsigned long long)seq_read);
        return false;
    }

    uint32_t packedLen, crc;
    memcpy(&packedLen, header + 8, 4);
    memcpy(&crc, header + 12, 4);
    const uint32_t len = packedLen & WAL_LEN_MASK;
    if (len > MAX_MSG_SIZE) {
        // [DIAG-LOC] 记录头损坏 (len 越界) ，语义上不是 IO 失败，单列一桶
        loc_diag_.miss_len_corrupt.fetch_add(1, std::memory_order_relaxed);
        LOG_ERROR("len=%u 超出 MAX_MSG_SIZE seq=%llu", len, (unsigned long long)seq);
        return false;
    }
    // [DIAG-LOC] 成功路径：区分"真数据"与"占位记录"
    loc_diag_.hit.fetch_add(1, std::memory_order_relaxed);
    if (len == 0) {
        loc_diag_.hit_placeholder.fetch_add(1, std::memory_order_relaxed);
    }

    if (mode_ == MODE_MMAP) {
        out_fd = seg->fd;
    } else {
        std::lock_guard<std::mutex> lk(seg->io_fd_mu);
        if (seg->io_fd < 0) {
            loc_diag_.miss_io.fetch_add(1, std::memory_order_relaxed);
            LOG_ERROR("io_fd 未打开 seq=%llu", (unsigned long long)seq);
            return false;
        }
        out_fd = seg->io_fd;
    }
    out_seg = seg;
    out_offset = payload_offset;
    out_len = len;
    out_crc = crc;
    out_state = static_cast<uint8_t>(packedLen >> WAL_STATE_SHIFT);
    return true;
}

bool WAL::probeRetransmitHit(uint64_t seq, ProbeReport& r) {
    r = ProbeReport{};
    r.seq = seq;

    // ---- ① 段定位 + 全局快照 (锁内只做拷贝)  ----
    std::shared_ptr<WALSegment> seg;
    {
        std::lock_guard<std::mutex> lk(segments_mu_);
        r.seg_count = segments_.size();
        if (!segments_.empty()) {
            r.first_start_seq = segments_.front()->start_seq;
            r.last_end_seq = segments_.back()->end_seq.load(std::memory_order_acquire);
        }
        // start_seq 升序线性扫 (诊断冷路径，不做二分) ：
        // 取最后一个 start_seq <= seq 的段为候选
        // 【新增】只按 start_seq 取段、不校验 end 覆盖：段间缝隙的 seq 会落到
        // 【新增】前一段身上，最终分类为 FALSE_INDEX (真实路径记 NO_SEG) ——
        // 【新增】断面里 seg range 与 seq 对比即可分辨缝隙。
        for (auto& s : segments_) {
            if (seq >= s->start_seq) { seg = s; } else { break; }
        }
    }   // ★ 必须先解锁：下面 getRecordLocation 会再拿 segments_mu_，
        //   非递归 std::mutex，嵌套持锁即死锁
    r.seg_found = (seg != nullptr);
    if (seg) {
        r.seg_id = seg->id;
        r.seg_start_seq = seg->start_seq;
        r.seg_end_seq = seg->end_seq.load(std::memory_order_acquire);
        r.seg_written = (seg->file_size.load(std::memory_order_acquire)
                         - sizeof(SegmentHeader)) / RECORD_SIZE;
        r.seg_active = seg->is_active.load(std::memory_order_acquire);
    }

    // ---- ② 全局窗口旁证 ----
    r.min_avail_seq = peekMinAvailableSeq();
    r.min_read_seq = min_read_seq_.load(std::memory_order_acquire);
    r.create_failed = segment_create_failed_.load(std::memory_order_acquire);
    r.append_failures = append_failures_.load(std::memory_order_relaxed);

    // ---- ③ 分类判定 ----
    if (r.seg_count == 0 || seq < r.first_start_seq) {
        r.cls = ProbeClass::PROBE_MISS_BEHIND;    // 真未命中：回收窗口之外
        return false;
    }
    if (seq > r.last_end_seq) {
        r.cls = ProbeClass::PROBE_MISS_AHEAD;     // 真未命中：尚未追加 (接收端超前请求) 
        return false;
    }
    // 走到这里 seq ≥ first_start 必有候选段 (首段即覆盖) ，seg 恒非空

    // ---- ④ 网格直查读回：错位在这一行现形 ----
    if (seq - r.seg_start_seq < r.seg_written) {
        r.grid_direct_idx = static_cast<int64_t>(seq - r.seg_start_seq);
        uint64_t s = 0;
        if (readSeqAt(*seg, static_cast<uint64_t>(r.grid_direct_idx), s)) {
            r.grid_direct_seq = s;
        }
    }

    // ---- ⑤ 定位：与真实服务路径同一函数 (防诊断逻辑漂移)  ----
    uint64_t idx = 0;
    if (!locateRecordIndex(seg, seq, idx)) {
        r.cls = ProbeClass::PROBE_FALSE_INDEX;    // 假未命中
        // 断面已带根因旁证：append_failures>0 → 写入时丢 (真丢) ；
        // =0 且 grid_direct_seq 错位 → 网格/段账本 bug (假丢) 
        return false;
    }
    r.grid_final_idx = static_cast<int64_t>(idx);

    // ---- ⑥ 终审交给 getRecordLocation 本尊 (不写第二套读取逻辑)  ----
    // 注意副作用：本尊会计入 loc_diag_ —— 探针复跑给同一事件多计一次。
    // 限流 1 次/秒/fd，污染可忽略；读 [DIAG-LOC] 计数时知悉即可。
    // 若未来要求计数纯净，再给 getRecordLocation 加不计数的诊断旁路开关。
    std::shared_ptr<WALSegment> hit_seg;
    int fd = -1; uint64_t off = 0; uint32_t len = 0, crc = 0; uint8_t st = 0xFF;
    if (!getRecordLocation(seq, hit_seg, fd, off, len, st, crc)) {
        r.cls = ProbeClass::PROBE_FALSE_IO;       // 定位到了却读不出：IO/头损坏
        return false;
    }
    r.rec_len = len; r.rec_frag = st;
    r.cls = (len == 0) ? ProbeClass::PROBE_PLACEHOLDER : ProbeClass::PROBE_HIT;
    return true;
}

std::string WAL::formatProbeReport(const ProbeReport& r) const {
    static const char* kCls[] = {
        "HIT", "PLACEHOLDER", "MISS_BEHIND[真]", "MISS_AHEAD[真]",
        "FALSE_INDEX[假]", "FALSE_IO[假]" };
    char buf[640];
    std::snprintf(buf, sizeof(buf),
        "[WAL-PROBE] seq=%llu cls=%s | 窗口: segs=%zu range=[%llu,%llu] "
        "min_avail=%llu min_read=%llu create_failed=%d append_fail=%llu | "
        "段: found=%d id=%u range=[%llu,%llu] written=%llu active=%d | "
        "网格: direct_idx=%lld direct_seq=%llu final_idx=%lld | 记录: len=%u frag=%u",
        (unsigned long long)r.seq, kCls[static_cast<size_t>(r.cls)],
        r.seg_count, (unsigned long long)r.first_start_seq,
        (unsigned long long)r.last_end_seq, (unsigned long long)r.min_avail_seq,
        (unsigned long long)r.min_read_seq, r.create_failed ? 1 : 0,
        (unsigned long long)r.append_failures,
        r.seg_found ? 1 : 0, r.seg_id,
        (unsigned long long)r.seg_start_seq, (unsigned long long)r.seg_end_seq,
        (unsigned long long)r.seg_written, r.seg_active ? 1 : 0,
        (long long)r.grid_direct_idx, (unsigned long long)r.grid_direct_seq,
        (long long)r.grid_final_idx, r.rec_len, (unsigned)r.rec_frag);
    return std::string(buf);
}

// ============================================================
// 私有辅助方法
// ============================================================
void WAL::createNewSegment() {
    std::lock_guard<std::mutex> lk(segments_mu_);
    uint32_t new_id = ++current_segment_id_;
    uint64_t new_start = segments_.empty()
        ? 0 : segments_.back()->end_seq.load(std::memory_order_acquire) + 1;

    // [修改点7] 优先从池里取段对象 (fd/mmap 保活，省去 open/mmap/页表建立) 
    std::shared_ptr<WALSegment> seg;
    bool reused = false;
#if !defined(_WIN32) && !defined(_WIN64)
    if (!segment_pool_.empty()) {
        seg = segment_pool_.back();
        segment_pool_.pop_back();
        reused = true;
    }
#endif
    if (!seg) seg = std::make_shared<WALSegment>();

    seg->id = new_id;
    seg->start_seq = new_start;
    seg->end_seq.store(new_start - 1, std::memory_order_release);
    seg->file_size.store(sizeof(SegmentHeader), std::memory_order_relaxed);
    seg->is_active.store(true, std::memory_order_relaxed);
    seg->marked_for_recycle.store(false, std::memory_order_relaxed);
    seg->dirty.store(false, std::memory_order_relaxed);

    char filename[512];
    const char* mode_suffix = (mode_ == MODE_MMAP) ? "mmap" : "fwrite";
    snprintf(filename, sizeof(filename), "%s_%s_%06u.wal",
             base_path_.c_str(), mode_suffix, new_id);

    if (reused) {
        // [修改点8] 复用路径：
        //  a) rename 到新 id 名——Linux 允许重命名已打开/已映射的文件，
        //     fd 与 mmap 指向 inode 不受影响，io_fd 也继续有效；
        //  b) 截断到 0 再扩回段大小，等价于 O_TRUNC 重建。
        //     必须做：pwritev 模式依赖"未写尾部读回零"的 POSIX 保证
        //      (P1-3 优化去掉了显式写零) ，复用文件不重置会残留上一轮数据。
        //     mmap 保持有效：截断丢弃旧页，扩回后访问缺页得到零页。
        //     此刻段尚未发布、use_count==1，无并发访问，安全。
        if (::rename(seg->filename.c_str(), filename) != 0) {
            LOG_WARN_SYS("段复用 rename 失败: %s", filename);
            ::remove(seg->filename.c_str());
            seg->close();
            seg = std::make_shared<WALSegment>();
            seg->id = new_id;
            seg->start_seq = new_start;
            seg->end_seq.store(new_start - 1, std::memory_order_release);
            seg->file_size.store(sizeof(SegmentHeader), std::memory_order_relaxed);
            seg->is_active.store(true, std::memory_order_relaxed);
            reused = false;
        }
        seg->filename = filename;
        if (::ftruncate(seg->fd, 0) != 0 ||
            ::ftruncate(seg->fd, static_cast<off_t>(segment_size_)) != 0) {
            // 重置失败 → 该段不可信，销毁后走新建路径兜底
            LOG_ERROR_SYS("段复用截断失败，降级新建: %s", filename);
            ::remove(seg->filename.c_str());
            seg->close();
            seg = std::make_shared<WALSegment>();
            seg->id = new_id;
            seg->start_seq = new_start;
            seg->end_seq.store(new_start - 1, std::memory_order_release);
            seg->file_size.store(sizeof(SegmentHeader), std::memory_order_relaxed);
            seg->is_active.store(true, std::memory_order_relaxed);
            reused = false;
        } else if (mode_ == MODE_MMAP && seg->mapped_base) {
            ::madvise(seg->mapped_base, segment_size_, MADV_SEQUENTIAL);
        }
    }

    if (!reused) {
        // ---- 新建路径 (与原实现一致) ----
        seg->filename = filename;
#if defined(_WIN32) || defined(_WIN64)
        seg->file_handle = CreateFileA(filename,
            GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE,
            NULL, CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, NULL);
        if (seg->file_handle == INVALID_HANDLE_VALUE) {
            LOG_ERROR_SYS("创建段文件失败: %s", filename);
            segment_create_failed_.store(true, std::memory_order_release);
            return;
        }
        LARGE_INTEGER sz; sz.QuadPart = segment_size_;
        SetFilePointerEx(seg->file_handle, sz, NULL, FILE_BEGIN);
        SetEndOfFile(seg->file_handle);
#else
        seg->fd = ::open(filename, O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (seg->fd < 0) {
            LOG_ERROR_SYS("创建段文件失败: %s", filename);
            segment_create_failed_.store(true, std::memory_order_release);
            return;
        }
        if (::ftruncate(seg->fd, static_cast<off_t>(segment_size_)) != 0) {
            segment_create_failed_.store(true, std::memory_order_release);
            LOG_ERROR_SYS("ftruncate 失败: %s", filename);
        }
#endif
        if (mode_ == MODE_MMAP) {
#if defined(_WIN32) || defined(_WIN64)
            seg->mapping_handle = CreateFileMappingA(seg->file_handle, NULL,
                PAGE_READWRITE, (DWORD)(segment_size_ >> 32),
                (DWORD)(segment_size_ & 0xFFFFFFFF), NULL);
            if (seg->mapping_handle) {
                seg->mapped_base = (char*)MapViewOfFile(seg->mapping_handle,
                    FILE_MAP_ALL_ACCESS, 0, 0, segment_size_);
            } else {
                LOG_ERROR_SYS("CreateFileMapping 失败: %s", filename);
            }
#else
            seg->mapped_base = (char*)::mmap(NULL, segment_size_,
                PROT_READ | PROT_WRITE, MAP_SHARED, seg->fd, 0);
            if (seg->mapped_base == MAP_FAILED) {
                seg->mapped_base = NULL;
                LOG_ERROR_SYS("mmap 失败: %s", filename);
            } else {
                ::madvise(seg->mapped_base, segment_size_, MADV_SEQUENTIAL);
            }
#endif
            seg->mapped_size = segment_size_;
        }
    }

    // ---- 写段头 (与原实现一致) ----
    SegmentHeader hdr;
    hdr.start_seq = seg->start_seq;
    hdr.end_seq = 0;
    hdr.record_count = 0;
    memset(hdr.reserved, 0, sizeof(hdr.reserved));
    if (mode_ == MODE_MMAP) {
        if (seg->mapped_base) {
            memcpy(seg->mapped_base, &hdr, sizeof(hdr));
        }
    } else {
#if defined(_WIN32) || defined(_WIN64)
        OVERLAPPED ov = {0}; DWORD written = 0;
        if (!WriteFile(seg->file_handle, &hdr, sizeof(hdr), &written, &ov) ||
            written != sizeof(hdr)) {
            LOG_ERROR_SYS("写入段头部失败: %s", seg->filename.c_str());
        }
#else
        ssize_t n = ::pwrite(seg->fd, &hdr, sizeof(hdr), 0);
        if (n != (ssize_t)sizeof(hdr)) {
            LOG_ERROR_SYS("pwrite 段头部失败: %s", seg->filename.c_str());
        }
#endif
    }

    segments_.push_back(seg);
    std::atomic_store(&active_cache_, seg);   // [修改点9]
    // [P1-C] 建段成功即解除熔断；无论此前是复用降级还是新建失败，
    // 只要走到这里就说明磁盘已恢复可写。
    if (segment_create_failed_.exchange(false, std::memory_order_acq_rel)) {
        LOG_INFO("[WAL] 段创建恢复，解除 append 熔断 (累计失败 %llu 次)",
                (unsigned long long)append_failures_.load(std::memory_order_relaxed));
    }
}

std::shared_ptr<WALSegment> WAL::getActiveSegment() {
    return std::atomic_load(&active_cache_);   // C++11 shared_ptr 原子操作
}

std::shared_ptr<WALSegment> WAL::findSegmentBySeq(uint64_t seq) {
    std::lock_guard<std::mutex> lk(segments_mu_);
    // [修改点2] 段按 start_seq 升序 (首尾相接追加) ，线性扫改二分。
    // 重传路径每条记录都调它。
    auto it = std::upper_bound(segments_.begin(), segments_.end(), seq,
        [](uint64_t s, const std::shared_ptr<WALSegment>& seg) {
            return s < seg->start_seq;
        });
    if (it == segments_.begin()) return nullptr;
    --it;
    if (seq <= (*it)->end_seq.load(std::memory_order_acquire)) return *it;
    return nullptr;
}

// ============================================================
// recycleLoop —— 段回收线程
// ============================================================
void WAL::recycleLoop() {
    auto pool = CorePlanner::instance().acquirePool(
        CoreRole::BACKGROUND_POOL, "wal-recycle");

    if (!pool.empty()) {
        pin_thread_to_core(pool[pool.size() - 1]);
    }

    while (running_.load()) {
        // [修改点3] 10s 裸 sleep → 500ms cv 等待。两个原委：
        //  a) 停机时 ~WAL() 的 notify 立即唤醒，不再干等最多 10 秒；
        //  b) 1M msg/s 每 0.246s 产出一个段，10s 节奏下一次 retire 约 40 个，
        //     池上限 4 根本供不上建段消耗；500ms 节奏下供需基本平衡，
        //     绝大多数建段能命中池。
        {
            std::unique_lock<std::mutex> lk(wake_mu_);
            wake_cv_.wait_for(lk, std::chrono::milliseconds(500),
                              [this] { return !running_.load(); });
        }
        if (!running_.load()) break;

        uint64_t min_seq = min_read_seq_.load(std::memory_order_acquire);

        // [修改点4] 锁内只做摘除，析构/入池/删文件全部移到锁外，
        // 不再与 append/fsync 抢 segments_mu_。
        std::vector<std::shared_ptr<WALSegment>> retired;
        {
            std::lock_guard<std::mutex> lk(segments_mu_);
            auto it = segments_.begin();
            while (it != segments_.end()) {
                auto& seg = *it;

                // [修改点5] 判定去掉 marked_for_recycle：该标志由 5s 周期的
                // updateMinReadSeq 置位，粒度太粗，会让回收变成 5s 一次的突发。
                // min_seq 本身每轮直读，条件已充分；标志保留仅作诊断。
                if (!seg->is_active.load(std::memory_order_acquire) &&
                    seg->end_seq.load(std::memory_order_acquire) + RETENTION_MARGIN < min_seq &&
                    seg.use_count() == 1) {
                    retired.push_back(std::move(*it));
                    it = segments_.erase(it);
                } else {
                    ++it;
                }
            }
        }

        // [修改点6] 出锁后分流：池未满 → 保活入池；否则 → 析构 + 删文件。
        // 注意：池化不是"不删文件"的借口——超出池容量的段必须删，
        // 否则窗口收缩时磁盘照样泄漏。
        std::vector<std::shared_ptr<WALSegment>> to_destroy;
        {
            std::lock_guard<std::mutex> lk(segments_mu_);
            for (auto& seg : retired) {
#if defined(_WIN32) || defined(_WIN64)
                // Windows：映射中的文件无法截断重置，池化退化为方案A
                to_destroy.push_back(std::move(seg));
#else
                if (segment_pool_.size() < SEGMENT_POOL_MAX && seg->fd >= 0) {
                    LOG_DEBUG("段 %u 入池复用 (pool=%llu)", seg->id,
                              (unsigned long long)(segment_pool_.size() + 1));
                    segment_pool_.push_back(std::move(seg));
                } else {
                    to_destroy.push_back(std::move(seg));
                }
#endif
            }
        }
        for (auto& seg : to_destroy) {
            std::string fname = seg->filename;
            seg.reset();                    // 析构：munmap + close 所有句柄
            if (::remove(fname.c_str()) != 0) {
                LOG_WARN_SYS("删除 WAL 段文件失败: %s", fname.c_str());
            }
        }
    }
}

// ============================================================
// fsyncLoop —— 异步刷盘线程
// ============================================================
void WAL::fsyncLoop() {
    auto pool = CorePlanner::instance().acquirePool(
        CoreRole::BACKGROUND_POOL, "wal-fsync");
    if (!pool.empty()) pin_thread_to_core(pool[0]);

    while (running_.load()) {
        std::this_thread::sleep_for(std::chrono::microseconds(100));

        // [修改点3] 临界区内只做快照，msync/fsync 移到锁外。
        // 原委：旧实现持 segments_mu_ 做 fsync，磁盘抖动几十毫秒就把
        // 所有 append 顶住，表现为周期性发布延迟尖刺。
        std::vector<std::pair<std::shared_ptr<WALSegment>, uint64_t>> targets;
        {
            std::lock_guard<std::mutex> lk(segments_mu_);
            for (auto& seg : segments_) {
                if (!seg->is_active.load(std::memory_order_acquire)) continue;
                // [修改点4] exchange 而非"sync 后 store(false)"：后者会清掉
                // sync 期间新写入置上的 dirty，漏刷一轮。exchange 先摘标志，
                // 期间新写入重新置 true，下轮补刷。
                if (seg->dirty.exchange(false, std::memory_order_acq_rel)) {
                    targets.emplace_back(seg,
                        seg->file_size.load(std::memory_order_relaxed));
                }
            }
        }

        for (auto& t : targets) {
            auto& seg = t.first;
            uint64_t sync_size = t.second;
            if (mode_ == MODE_MMAP && seg->mapped_base) {
#if defined(_WIN32) || defined(_WIN64)
                FlushViewOfFile(seg->mapped_base, sync_size);
#else
                ::msync(seg->mapped_base, sync_size, MS_ASYNC);
#endif
            } else {
#if defined(_WIN32) || defined(_WIN64)
                FlushFileBuffers(seg->file_handle);
#else
                ::fsync(seg->fd);
#endif
            }
        }

        if (++fsync_dump_tick_ >= 100000) {   // 100µs × 100000 ≈ 每 10 秒一次
            fsync_dump_tick_ = 0;
            loc_diag_.dump();
        }
    }
}

uint64_t WAL::peekLatestSeq() const {
    std::lock_guard<std::mutex> lk(segments_mu_);
    if (segments_.empty()) return 0;
    auto& last = segments_.back();
    if (last->file_size.load(std::memory_order_acquire)
            <= sizeof(SegmentHeader)) {
        return 0;
    }
    return last->end_seq.load(std::memory_order_acquire) + 1;
}

uint64_t WAL::peekMinAvailableSeq() const {
    // [FIX-P0] 不再返回消费水位 min_read_seq_——那是"允许回收的下界"，
    // 不是"实际还能服务的下界"。两者之间的灰色地带会让接收端请求
    // 注定失败的 seq。改为返回最老存活段的真实 start_seq：
    // 段在，就一定能服务；返回的数字与 getRecordLocation 的能力严格一致。
    std::lock_guard<std::mutex> lk(segments_mu_);
    if (segments_.empty()) return 0;
    return segments_.front()->start_seq;
}


// WAL.cxx 新增
bool WAL::readSeqAt(const WALSegment& seg, uint64_t idx, uint64_t& out_seq) {
    uint64_t offset = sizeof(SegmentHeader) + idx * RECORD_SIZE;
    uint8_t buf[8];
    if (mode_ == MODE_MMAP) {
        if (!seg.mapped_base) return false;
        std::memcpy(buf, seg.mapped_base + offset, 8);
    } else {
#if defined(_WIN32) || defined(_WIN64)
        OVERLAPPED ov = {0};
        ov.Offset = (DWORD)(offset & 0xFFFFFFFF);
        ov.OffsetHigh = (DWORD)(offset >> 32);
        DWORD read = 0;
        if (!ReadFile(seg.file_handle, buf, 8, &read, &ov) || read != 8) return false;
#else
        if (seg.fd < 0) return false;
        if (::pread(seg.fd, buf, 8, static_cast<off_t>(offset)) != 8) return false;
#endif
    }
    std::memcpy(&out_seq, buf, 8);
    return true;
}

bool WAL::locateRecordIndex(const std::shared_ptr<WALSegment>& seg,
                            uint64_t seq, uint64_t& out_idx) {
    uint64_t written = (seg->file_size.load(std::memory_order_acquire)
                        - sizeof(SegmentHeader)) / RECORD_SIZE;
    if (written == 0) return false;

    // 快路径：占位方案下绝大多数一次命中
    uint64_t idx = seq - seg->start_seq;   // seq < start_seq 时下溢为大数，被挡住
    if (idx < written) {
        uint64_t s = 0;
        if (readSeqAt(*seg, idx, s) && s == seq) {
            out_idx = idx;
            return true;
        }
    }

    // [修改点6] 回退：段内记录 seq 严格递增 (单写者按序追加) ，二分查找。
    // mmap 模式约 18 次内存读，代价可忽略。
    LOG_WARN(1000, "WAL 段 %u 连续性被破坏，seq=%llu 走二分回退",
             seg->id, (unsigned long long)seq);
    uint64_t lo = 0, hi = written;   // [lo, hi)
    while (lo < hi) {
        uint64_t mid = lo + (hi - lo) / 2;
        uint64_t s = 0;
        if (!readSeqAt(*seg, mid, s)) return false;
        if (s == seq) { out_idx = mid; return true; }
        if (s < seq) lo = mid + 1; else hi = mid;
    }
    return false;
}

// ============================================================
// [WAL-SERVE-BATCH] locateLowerBoundIdx —— 段内下界定位
// 直查命中 (stored==seq) → 直接返回；否则二分第一个 stored_seq >= seq。
// ============================================================
bool WAL::locateLowerBoundIdx(const std::shared_ptr<WALSegment>& seg, uint64_t seq, uint64_t& out_idx) {
    const uint64_t written = (seg->file_size.load(std::memory_order_acquire) - sizeof(SegmentHeader)) / RECORD_SIZE;
    out_idx = written;
    if (written == 0) return true;
    // 快路径：直查槽位命中 (占位方案下绝大多数一次命中) 
    if (seq >= seg->start_seq) {
        const uint64_t direct = seq - seg->start_seq;   // seq < start_seq 时下溢为大数，被挡住
        if (direct < written) {
            uint64_t s = 0;
            if (!readSeqAt(*seg, direct, s)) return false;
            if (s == seq) { out_idx = direct; return true; }
        }
    }
    // 二分下界：段内记录 seq 严格递增 (单写者按序追加) 
    uint64_t lo = 0, hi = written;   // [lo, hi)
    while (lo < hi) {
        const uint64_t mid = lo + (hi - lo) / 2;
        uint64_t s = 0;
        if (!readSeqAt(*seg, mid, s)) return false;
        if (s < seq) lo = mid + 1; else hi = mid;
    }
    out_idx = lo;
    return true;
}

// ============================================================
// [WAL-SERVE-BATCH] ensureIoFd —— 惰性打开只读 fd (FWRITE 模式) 
// 与 getRecordLocation 内联版本同逻辑；getRecordLocation 保持原样
// 不动 (probeRetransmitHit 仍在用) ，此处只服务批路径。
// ============================================================
int WAL::ensureIoFd(const std::shared_ptr<WALSegment>& seg) {
    std::lock_guard<std::mutex> lk(seg->io_fd_mu);
    if (seg->io_fd != -1) return seg->io_fd;
#if defined(_WIN32) || defined(_WIN64)
    HANDLE h = CreateFileA(seg->filename.c_str(), GENERIC_READ, FILE_SHARE_READ, NULL,
                          OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, NULL);
    if (h == INVALID_HANDLE_VALUE) {
        loc_diag_.miss_io.fetch_add(1, std::memory_order_relaxed);
        LOG_ERROR_SYS("打开文件失败 file=%s", seg->filename.c_str());
        return -1;
    }
    seg->io_fd = ::_open_osfhandle((intptr_t)h, _O_RDONLY);
    if (seg->io_fd == -1) {
        CloseHandle(h);
        loc_diag_.miss_io.fetch_add(1, std::memory_order_relaxed);
        LOG_ERROR_SYS("转换句柄失败 file=%s", seg->filename.c_str());
        return -1;
    }
#else
    seg->io_fd = ::open(seg->filename.c_str(), O_RDONLY);
    if (seg->io_fd < 0) {
        loc_diag_.miss_io.fetch_add(1, std::memory_order_relaxed);
        LOG_ERROR_SYS("打开文件失败 file=%s", seg->filename.c_str());
        return -1;
    }
#endif
    return seg->io_fd;
}

// ============================================================
// [WAL-SERVE-BATCH] serveRangeBatch —— 批量服务 [b, e)
// 流程 ("每轮至少推进一个 seq"是设计不变量，见 ★) ：
//   ① findSegmentBySeq(cur) (一次锁) → 无段：洞 + ++cur (出窗口/未写入) 
//   ② locateLowerBoundIdx → 游走起点 (cur 本身可以是洞) 
//   ③ 按块遍历：MMAP 直接映射游走 (零 syscall) ；FWRITE 一块一次 pread
//      每槽：stored > cur → [cur, stored) 全部上报洞；stored == cur → on_item
//   ④ 段游走耗尽仍无推进 (cur 是段尾跳号) → 洞 + ++cur (★ 防死循环) 
// 并发安全：只读 slots < written (file_size.store 在写入完成之后，
// acquire 读到即代表记录已完整) ；mmap 只读遍历与 append 的 memcpy
// 不相交；段生命周期由 shared_ptr 钉住 (与 recycleLoop use_count==1
// 退役检查同一机制) 。
// ============================================================
WAL::BatchServeStats WAL::serveRangeBatch(uint64_t b, uint64_t e,
                                          const BatchItemCb& on_item,
                                          const BatchHoleCb& on_hole) {
    BatchServeStats st;
    loc_diag_.serve_calls.fetch_add(1, std::memory_order_relaxed);
    if (b >= e) return st;
    // FWRITE 批缓冲：线程本地惰性分配 (MMAP 生产模式不触碰) 
    static thread_local std::vector<uint8_t> t_chunk;
    if (mode_ != MODE_MMAP &&
        t_chunk.size() < static_cast<size_t>(SERVE_CHUNK_RECORDS * RECORD_SIZE)) {
        t_chunk.resize(static_cast<size_t>(SERVE_CHUNK_RECORDS * RECORD_SIZE));
    }
    uint64_t cur = b;
    while (cur < e && !st.stopped) {
        std::shared_ptr<WALSegment> seg = findSegmentBySeq(cur);
        if (!seg) {
            // 出窗口 (已回收) 或尚未写入：与逐条路径 NO_SEGMENT 同语义
            loc_diag_.miss_no_segment.fetch_add(1, std::memory_order_relaxed);
            ++st.holes;
            if (!on_hole(cur)) { st.stopped = true; break; }
            ++cur;
            continue;
        }
        const uint64_t before = cur;
        uint64_t idx = 0;
        if (!locateLowerBoundIdx(seg, cur, idx)) {
            // 段内定位 IO 失败 (罕见) ：按洞推进，保证前进
            loc_diag_.miss_io.fetch_add(1, std::memory_order_relaxed);
            ++st.holes;
            if (!on_hole(cur)) { st.stopped = true; break; }
            ++cur;
            continue;
        }
        const uint64_t written =
            (seg->file_size.load(std::memory_order_acquire) - sizeof(SegmentHeader)) / RECORD_SIZE;
        // ---- 段内分块游走 ----
        while (idx < written && cur < e && !st.stopped) {
            const uint64_t chunk_end = std::min(written, idx + SERVE_CHUNK_RECORDS);
            const uint8_t* base = nullptr;      // 本块记录数据基址
            uint64_t base_idx = 0;               // base 对应的槽位 (MMAP=0；FWRITE=idx) 
            uint64_t valid_end = chunk_end;      // 实际可读到的槽位 (FWRITE 短读时 < chunk_end) 
            if (mode_ == MODE_MMAP) {
                if (!seg->mapped_base) {
                    // 防御：locateLowerBoundIdx 已挡住此情形 (readSeqAt 查基址) 
                    loc_diag_.miss_io.fetch_add(1, std::memory_order_relaxed);
                    LOG_ERROR("mmap 基址为空，段 %u 批读放弃", seg->id);
                    break;   // 跳出内层 → 外层 ★ 洞推进
                }
                base = reinterpret_cast<const uint8_t*>(seg->mapped_base) + sizeof(SegmentHeader);
                base_idx = 0;
            } else {
                int fd = ensureIoFd(seg);
                if (fd < 0) {
                    ++st.holes;
                    if (!on_hole(cur)) { st.stopped = true; break; }
                    ++cur;
                    break;   // cur 已推进，外层重新定位
                }
                const uint64_t byte_off = sizeof(SegmentHeader) + idx * RECORD_SIZE;
                const size_t want = static_cast<size_t>(chunk_end - idx) * RECORD_SIZE;
                const ssize_t n = ::pread(fd, t_chunk.data(), want, static_cast<off_t>(byte_off));
                if (n <= 0) {
                    LOG_ERROR_SYS("批读失败 seg=%u idx=%llu 期望 %zu 实际 %zd",
                                  seg->id, (unsigned long long)idx, want, n);
                    ++st.holes;
                    if (!on_hole(cur)) { st.stopped = true; break; }
                    ++cur;
                    break;
                }
                loc_diag_.serve_chunks.fetch_add(1, std::memory_order_relaxed);
                base = t_chunk.data();
                base_idx = idx;
                valid_end = idx + static_cast<uint64_t>(n) / RECORD_SIZE;   // 短读尾部按洞处理
            }
            for (uint64_t i = idx; i < valid_end && cur < e && !st.stopped; ++i) {
                const uint8_t* rec = base + static_cast<size_t>(i - base_idx) * RECORD_SIZE;
                uint64_t stored = 0;
                std::memcpy(&stored, rec, 8);
                if (stored < cur) continue;   // 防御：下界保证不应发生
                // ---- 槽位跳号：[cur, stored) 是从未 append 的 seq → 洞 ----
                while (stored > cur && cur < e && !st.stopped) {
                    loc_diag_.miss_index.fetch_add(1, std::memory_order_relaxed);
                    ++st.holes;
                    if (!on_hole(cur)) { st.stopped = true; break; }
                    ++cur;
                }
                if (st.stopped || cur >= e) break;
                // ---- 真实记录：解析头 ----
                uint32_t packedLen = 0, crc = 0;
                std::memcpy(&packedLen, rec + 8, 4);
                std::memcpy(&crc, rec + 12, 4);
                const uint32_t len = packedLen & WAL_LEN_MASK;   // [D] 必须掩码
                if (len > MAX_MSG_SIZE) {
                    loc_diag_.miss_len_corrupt.fetch_add(1, std::memory_order_relaxed);
                    LOG_ERROR("len=%u 超出 MAX_MSG_SIZE seq=%llu (批读) ",
                              len, (unsigned long long)cur);
                    ++st.holes;
                    if (!on_hole(cur)) { st.stopped = true; break; }
                    ++cur;
                    continue;
                }
                const uint8_t frag = static_cast<uint8_t>(packedLen >> WAL_STATE_SHIFT);
                loc_diag_.hit.fetch_add(1, std::memory_order_relaxed);
                if (len == 0) loc_diag_.hit_placeholder.fetch_add(1, std::memory_order_relaxed);
                // RETRY：调用方的令牌等待 (回调内 sleep) ，调用方保证终止
                BatchCtl ctl;
                do {
                    ctl = on_item(cur, rec + 16, len, frag, crc);
                } while (ctl == BatchCtl::RETRY);
                if (ctl == BatchCtl::STOP) { st.stopped = true; break; }
                ++st.items;
                cur = stored + 1;
            }
            idx = chunk_end;   // 下一块 (短读尾部由下一块重读或 ★ 洞推进兜底) 
        }
        // ---- ★ 段游走耗尽仍无推进：cur 是段尾跳号 (从未 append) → 洞 + 推进 ----
        if (cur == before && !st.stopped) {
            loc_diag_.miss_index.fetch_add(1, std::memory_order_relaxed);
            ++st.holes;
            if (!on_hole(cur)) { st.stopped = true; }
            else { ++cur; }
        }
    }
    return st;
}