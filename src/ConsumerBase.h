// ConsumerBase.h
#pragma once

#include <atomic>
#include <cstdint>
#include <cstddef>
#include <cstdio>
#include <functional>
#include <map>
#include <thread>
#include <chrono>
#include <exception>
#include <memory>
#include <vector>
#include <cstring>
#include "MsgCodec.h"
#include "Logger.h"
#include "NetMessage.h"
// ============================================================
// 1. ConsumerSlot —— 消费者进度槽位 (64 字节对齐) 
// ============================================================
struct alignas(64) ConsumerSlot {
    std::atomic<uint64_t> target_seq;   // 消费者已消费到的 seq
    std::atomic<uint8_t>  active{0};    // ★ 新增：0=未 start，1=运行中
    uint8_t padding[55];

    ConsumerSlot() : target_seq(0) {}
};
static_assert(sizeof(ConsumerSlot) == 64, "ConsumerSlot must be exactly 64 bytes");
// ============================================================
// 2. DedupGate —— 幂等去重层 (位图窗口) 
// ============================================================
class DedupGate {
public:
    enum class Verdict : uint8_t { ACCEPT = 0, DUPLICATE = 1, TOO_OLD = 2 };

    explicit DedupGate(size_t window = 1 << 20)
        : base_seq_(0), window_(window < 64 ? 64 : window),
          bitmap_(window_ / 64 + 1, 0) {}

    Verdict classify(uint64_t seq) {
        if (seq < base_seq_) return Verdict::TOO_OLD;   // 窗口外旧 seq：不再静默放行
        if (seq >= base_seq_ + window_) slide_to(seq - window_ / 2);
        uint64_t idx = seq - base_seq_;
        size_t word = idx / 64, bit = idx % 64;
        const uint64_t m = 1ULL << bit;
        if (bitmap_[word] & m) return Verdict::DUPLICATE;
        bitmap_[word] |= m;
        return Verdict::ACCEPT;
    }

    // 兼容旧调用语义 (仅内部统计用) ，主路径走 classify
    bool try_accept(uint64_t seq) { return classify(seq) == Verdict::ACCEPT; }

private:
    // 滑动窗口：new_base 为新窗口起点，按 64 位字整块裁剪 + 尾部残留位清理
    void slide_to(uint64_t new_base) {
        if (new_base <= base_seq_) return;
        uint64_t shift = new_base - base_seq_;
        size_t word_shift = shift / 64;

        if (word_shift >= bitmap_.size()) {
            // 大跳变：整窗作废，全部清零
            std::fill(bitmap_.begin(), bitmap_.end(), 0ULL);
        } else {
            for (size_t i = 0; i + word_shift < bitmap_.size(); ++i) {
                bitmap_[i] = bitmap_[i + word_shift];
            }
            for (size_t i = bitmap_.size() - word_shift; i < bitmap_.size(); ++i) {
                bitmap_[i] = 0;
            }
            // 尾部残留位：word_shift 块内低于 bit_shift 的位已不代表新窗口
            const uint32_t bit_shift = static_cast<uint32_t>(shift % 64);
            if (bit_shift > 0) {
                // [DEDUP-TAIL] 尾字：右移后高位自然补零，低位是有效数据 (旧尾字的 [bit_shift, 64) 位，
                // 对应窗口最末端 ≈ 当前流头)，不可再清——旧实现在此清低位，滑窗一次就忘掉流头前 ≤63 条的去重位
                for (size_t i = 0; i + 1 < bitmap_.size(); ++i) {
                    bitmap_[i] = (bitmap_[i] >> bit_shift)
                              | (bitmap_[i + 1] << (64 - bit_shift));
                }
                bitmap_.back() = (bitmap_.back() >> bit_shift);
            }
        }
        base_seq_ = new_base;
    }

    uint64_t base_seq_;
    size_t window_;
    std::vector<uint64_t> bitmap_;
};


// ============================================================
// 3. ReorderBuffer —— 乱序缓存 + 按序交付
// ============================================================
class ReorderBuffer {
public:
    explicit ReorderBuffer(size_t max_pending = 4096)
        : max_pending_(max_pending)
        , next_expected_(0)
        , initialized_(false) {}

    struct BufEntry {
        static constexpr uint32_t MAX_INLINE = MAX_MSG_SIZE;   // 与 ring 单片上限一致
        uint8_t  data[MAX_INLINE];
        uint32_t len;
    };

    void feed(uint64_t seq, const void* data, uint32_t len,
            std::function<void(uint64_t, const void*, uint32_t)> on_ordered)
    {
        if (!initialized_) { next_expected_ = seq; initialized_ = true; }
        // [FIX-RB-SKIP] 把头部推过 committer 已宣告跳过的区间，
        // 区间内已缓存的条目降级派发 (数据是真的，只是乱序交付) 
        uint64_t cto = committed_to_.load(std::memory_order_acquire);
        if (cto > next_expected_) {
            auto it = pending_.begin();
            while (it != pending_.end() && it->first < cto) {
                on_ordered(it->first, it->second.data, it->second.len);
                it = pending_.erase(it);
            }
            next_expected_ = cto;
            degraded_.store(true, std::memory_order_release);
        }

        if (seq < next_expected_) {
            if (degraded_.load(std::memory_order_acquire)) {
                too_late_count.fetch_add(1, std::memory_order_relaxed);
                on_ordered(seq, data, len);   // 降级模式下仍派发，留痕不吞
            }
            return;
        }

        if (seq == next_expected_) {
            on_ordered(seq, data, len);
            ++next_expected_;
            flush_consecutive(on_ordered);
            if (pending_.empty()) degraded_.store(false, std::memory_order_release);
        } else {
            BufEntry& e = pending_[seq];
            e.len = (len <= BufEntry::MAX_INLINE) ? len : BufEntry::MAX_INLINE;
            if (len > BufEntry::MAX_INLINE) {
                LOG_ERROR(1000, "[ReorderBuffer] seq=%llu len=%u 超过内联上限，截断",
                        (unsigned long long)seq, len);
            }
            std::memcpy(e.data, data, e.len);
            if (pending_.size() > max_pending_) {
                LOG_WARN(1000, "[ReorderBuffer] pending=%zu > max=%zu, force flush",
                        pending_.size(), max_pending_);
                force_flush(on_ordered);
            }
        }
    }

    uint64_t next_expected() const { return next_expected_; }
    size_t   pending_count() const { return pending_.size(); }

    // ReorderBuffer 公有区新增：
    std::atomic<uint64_t> force_flush_count{0};
    std::atomic<bool> degraded_{false};
    std::atomic<uint64_t> too_late_count{0};

    void force_flush(std::function<void(uint64_t, const void*, uint32_t)> on_ordered) {
        force_flush_count.fetch_add(1, std::memory_order_relaxed);
        degraded_.store(true, std::memory_order_release);
        LOG_WARN(1000, "[ReorderBuffer] force_flush：存在不可弥合空洞，降级派发 %zu 条",
                pending_.size());
        for (auto& kv : pending_) {
            on_ordered(kv.first, kv.second.data, kv.second.len);
            next_expected_ = kv.first + 1;
        }
        pending_.clear();
    }

    // ================================================================
    // [FIX-RB-SKIP] committer 推进 watermark 的登记
    // 语义：watermark 以下的所有 seq 已被提交侧宣告不会再送达
    //  (正常提交或 SKIP-WAL 跳过) 。feed() 收到后把 next_expected_
    // 推过 watermark，并将 pending_ 中落在区间内的条目降级派发。
    // 线程安全：committer 线程写、consumer 线程读，原子量。
    // ================================================================
    void markCommittedTo(uint64_t watermark) {
        uint64_t cur = committed_to_.load(std::memory_order_relaxed);
        while (watermark > cur &&
               !committed_to_.compare_exchange_weak(cur, watermark,
                   std::memory_order_release,
                   std::memory_order_relaxed)) {}
    }

private:
    // 已提交推进的最高边界 (不含) 
    std::atomic<uint64_t> committed_to_{0};

    void flush_consecutive(
        std::function<void(uint64_t, const void*, uint32_t)> on_ordered)
    {
        while (!pending_.empty()) {
            auto it = pending_.find(next_expected_);
            if (it == pending_.end()) break;
            on_ordered(it->first, it->second.data, it->second.len);
            pending_.erase(it);
            ++next_expected_;
        }
    }

    size_t   max_pending_;
    uint64_t next_expected_;
    bool     initialized_;
    std::map<uint64_t, BufEntry> pending_;
};

// ============================================================
// 4. ReliableConsumer —— 幂等、排序、重试、补偿
// ============================================================
class ReliableConsumer {
public:
    struct Config {
        size_t dedup_window = 1 << 20;
        size_t reorder_depth = 4096;
        int max_retry = 3;
        uint64_t retry_interval_ms = 100;
        bool enable_compensation = true;
        uint64_t retry_backoff_max_ms = 50;    // ★ 新增：退避封顶
    };

    struct Callbacks {
        std::function<void(uint64_t seq, const void* data, uint32_t len)> on_message;
        std::function<void(uint64_t seq, const void* data, uint32_t len)> on_compensate;
        std::function<void(uint64_t seq, int retry_count, const char* reason)> on_failure;
        std::function<void(uint64_t seq, const void* data, uint32_t len)> on_dead_letter;

        // [SER] TLV 字节 → 业务结构体。
        //   返回 false = 解析失败 / 类型不符，整条丢弃 (绝不把半解的数据交给业务) 。
        //   outData/outLen 指向 hook 自己持有的存储，必须活到 dispatch 返回之后；
        //   dispatch 是同步调用，用 thread_local 即可 (每 consumer 一个线程) 。
        //   为空时跳过解析，直接把原始 TLV 字节交给业务 (不静默丢，好排查) 。
        std::function<bool(const void* data, uint32_t len,
                           const void** outData, uint32_t* outLen)> on_decode;
    };

    // [MODIFIED] const& 入参。
    //   Callbacks 含 4 个 std::function，值传会触发一次深拷贝 (堆分配 + 捕获拷贝) 。
    //   调用点 MainReceiver.cxx 传 lvalue (rc_cfg / rc_cbs 都是栈变量) ，
    //   const& 入参省掉这次拷贝，只在成员初始化时拷贝一次。
    ReliableConsumer(const Config& cfg, 
                     const Callbacks& cbs)
        : cfg_(cfg)
        , cbs_(cbs)
        , dedup_(cfg.dedup_window)
        , reorder_(cfg.reorder_depth)
        , running_(true) {
        MsgCodec::reportConfig();      // 接收端单独跑时也要能看到状态；once 保护，不会重复打
#if ZSTD_ENABLE
        codec_.reset(new MsgCodec());
        if (!codec_->init(CODEC_DICT_PATH, CODEC_DICT_ID, CODEC_LEVEL)) {
            LOG_ERROR("[BOOT] ReliableConsumer 编解码层初始化失败，进程退出");
            std::exit(1);
        }
#endif
    }

    void handle(const MessageView& mv, bool is_replay) {
        if (!running_.load()) return;
        auto verdict = dedup_.classify(mv.seq);
        if (verdict == DedupGate::Verdict::DUPLICATE) {
            stats_.dedup_skipped.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        if (verdict == DedupGate::Verdict::TOO_OLD) {
            stats_.too_old.fetch_add(1, std::memory_order_relaxed);
            // 实时流与重放流一律丢弃，仅计数留痕 (可对账) ：
            // 喂给 reorder_ 也会被 seq < next_expected_ 丢弃，直接 return 省一次函数调用。
            return;
        }
        reorder_.feed(mv.seq, mv.data, mv.len,
            [this, is_replay](uint64_t s, const void* d, uint32_t l) {
                this->dispatch(s, d, l, is_replay);
            });
    }

    std::function<void(const MessageView&, bool)> get_handler() {
        return [this](const MessageView& mv, bool is_replay) {
            this->handle(mv, is_replay);
        };
    }

    void stop() { running_.store(false); }

    struct Stats {
        std::atomic<uint64_t> dedup_skipped{0};
        std::atomic<uint64_t> process_ok{0};
        std::atomic<uint64_t> process_fail{0};
        std::atomic<uint64_t> decode_fail{0};      // [CODEC] 解帧/解压失败，与业务失败分开
        std::atomic<uint64_t> parse_fail{0};       // [SER] TLV 结构坏 / 类型不符，与解压失败分开
        std::atomic<uint64_t> compensate_ok{0};
        std::atomic<uint64_t> dead_letter{0};
        std::atomic<uint64_t> business_consumed_seq{0};
        std::atomic<uint64_t> too_old{0};
    } stats_;

    inline ReorderBuffer& reorder() { return reorder_; }

private:
    void dispatch(uint64_t seq, const void* data, uint32_t len, bool is_replay) {
        // [CODEC] 必须在这里解，不能在 handle() 里：
        //   reorder_ 的 BufEntry 存裸指针并延迟派发，临时缓冲会悬空。
#if ZSTD_ENABLE
        if (codec_) {
            const uint8_t* out_ptr = nullptr;
            size_t         out_len = 0;
            if (!codec_->unpack(data, len, out_ptr, out_len, dbuf_)) {
                // 与业务异常分开计数：这里错在"解不出来"，不是业务处理失败
                stats_.decode_fail.fetch_add(1, std::memory_order_relaxed);
                const uint64_t c = stats_.decode_fail.load(std::memory_order_relaxed);
                if (c < 5 || c % 1000 == 0) {      // 与全仓其他错误日志同款节流
                    LOG_ERROR("[CODEC] seq=%llu 解码失败 len=%u (累计=%llu) ",
                              (unsigned long long)seq, len, (unsigned long long)c);
                }
                return;
            }
            data = out_ptr;
            len  = static_cast<uint32_t>(out_len);
        }
#endif

#if SERIALIZE_ENABLE
        // [SER] 必须先解压才知道 TLV 边界，所以这一段只能排在压缩段之后
        if (cbs_.on_decode) {
            const void* dec_ptr = nullptr;
            uint32_t    dec_len = 0;
            if (!cbs_.on_decode(data, len, &dec_ptr, &dec_len)) {
                // 与 decode_fail 分开：那是"解不出来"，这是"解出来了但不是这个格式"
                const uint64_t c = stats_.parse_fail.fetch_add(1, std::memory_order_relaxed);
                if (c < 5 || c % 1000 == 0) {          // 与全仓其他错误日志同款节流
                    LOG_ERROR("[SER] seq=%llu TLV 解析失败 (len=%u 累计=%llu) ",
                              (unsigned long long)seq, len, (unsigned long long)(c + 1));
                }
                return;
            }
            data = dec_ptr;
            len  = dec_len;
        }
#endif
        bool success = false;
        int attempt = 0;
        // 首次尝试的通道由 is_replay 决定；重试统一走 on_message (补偿回调可能带副作用，
        // 重放失败意味着补偿本身可能没做完，重试应走业务处理而非重复补偿) 。
        bool first_is_compensate = is_replay && cfg_.enable_compensation && (bool)cbs_.on_compensate;

        while (attempt <= cfg_.max_retry) {
            try {
                if (attempt == 0 && first_is_compensate) {
                    cbs_.on_compensate(seq, data, len);
                    stats_.compensate_ok.fetch_add(1, std::memory_order_relaxed);
                } else {
                    cbs_.on_message(seq, data, len);
                }
                success = true;
                stats_.process_ok.fetch_add(1, std::memory_order_relaxed);
                break;
            } catch (const std::exception& e) {
                ++attempt;
                stats_.process_fail.fetch_add(1, std::memory_order_relaxed);
                if (cbs_.on_failure) cbs_.on_failure(seq, attempt, e.what());
                uint64_t backoff_ms = std::min<uint64_t>(
                    cfg_.retry_interval_ms << attempt, cfg_.retry_backoff_max_ms);
                std::this_thread::sleep_for(std::chrono::milliseconds(backoff_ms));

            } catch (...) {
                ++attempt;
                stats_.process_fail.fetch_add(1, std::memory_order_relaxed);
                if (cbs_.on_failure) cbs_.on_failure(seq, attempt, "unknown exception");
                uint64_t backoff_ms = std::min<uint64_t>(
                    cfg_.retry_interval_ms << attempt, cfg_.retry_backoff_max_ms);
                std::this_thread::sleep_for(std::chrono::milliseconds(backoff_ms));
            }
        }

        if (!success) {
            stats_.dead_letter.fetch_add(1, std::memory_order_relaxed);
            if (cbs_.on_dead_letter) cbs_.on_dead_letter(seq, data, len);
            return;
        }

        uint64_t old = stats_.business_consumed_seq.load(std::memory_order_relaxed);
        while (old < seq) {
            if (stats_.business_consumed_seq.compare_exchange_weak(
                    old, seq, std::memory_order_relaxed)) {
                break;
            }
        }
    }

    Config cfg_;
    Callbacks cbs_;
    DedupGate dedup_;
    ReorderBuffer reorder_;
    std::atomic<bool> running_;

    // [CODEC] ZSTD_ENABLE=0 时恒为空指针；dbuf_ 每 consumer 一个
    std::unique_ptr<MsgCodec> codec_;
    std::vector<uint8_t>      dbuf_;
};