// LockFreeQueue.h
#pragma once

#include <atomic>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>

// ============================================================
// MPSCQueue —— 多生产者单消费者有界无锁环形队列
//   采用 Vyukov 风格：每个槽位内嵌一个 seq 序号, 
//   用它同步"生产者写完 value"和"消费者读到 value".
//   核心不变式：tail_ - head_ <= Capacity
//   Capacity 必须为 2 的幂.
// ============================================================
template <typename T, size_t Capacity = 8192>
class MPSCQueue {
    // 队列容量必须是2次幂
    // 在底层, 要把逻辑上的第 pos 个元素放进大小为 Capacity 的数组, 通常需要计算 pos % Capacity.
    // 在高频网络编程中, 取模指令 (div) 在 CPU 层面是非常昂贵的.
    // 如果 Capacity 是 2 的幂 (比如 8) , 取模运算就可以优化为位与运算：pos & (Capacity - 1).
    // 比如容量是 8 (二进制 1000) , 减 1 就是 0111.
    // 任何数字 & 0111, 就等价于对 8 取模.
    // 这是一种极致的底层性能优化.
    static_assert((Capacity & (Capacity - 1)) == 0,
                  "Capacity must be power of 2");

    struct Cell {
        std::atomic<size_t> seq;
        T                   value;
    };

public:
    MPSCQueue() : head_(0), tail_(0) {
        for (size_t i = 0; i < Capacity; ++i) {
            buffer_[i].seq.store(i, std::memory_order_relaxed);
        }
    }

    bool push(const T& value) { return push_impl(value); }
    bool push(T&& value)      { return push_impl(std::move(value)); }

    bool pop(T& value) {
        size_t pos = head_.load(std::memory_order_relaxed);
        while (true) {
            Cell* cell = &buffer_[pos & (Capacity - 1)];
            size_t seq = cell->seq.load(std::memory_order_acquire);
            intptr_t diff = static_cast<intptr_t>(seq)
                          - static_cast<intptr_t>(pos + 1);
            if (diff == 0) {
                if (head_.compare_exchange_weak(
                        pos, pos + 1,
                        std::memory_order_relaxed,
                        std::memory_order_relaxed)) {
                    value = std::move(cell->value);
                    cell->seq.store(pos + Capacity,
                                    std::memory_order_release);
                    return true;
                }
            } else if (diff < 0) {
                return false;               // 队列空
            } else {
                pos = head_.load(std::memory_order_relaxed);
            }
        }
    }

    size_t size() const {
        size_t t = tail_.load(std::memory_order_acquire);
        size_t h = head_.load(std::memory_order_acquire);
        return t - h;
    }

    bool empty() const {
        size_t t = tail_.load(std::memory_order_acquire);
        size_t h = head_.load(std::memory_order_acquire);
        return t == h;
    }

    void clear() {
        T dummy;
        while (pop(dummy)) {}
    }

private:
    template <typename U>
    bool push_impl(U&& value) {
        // 先向队列申请 pos
        size_t pos = tail_.load(std::memory_order_relaxed);
        while (true) {
            // 根据 pos 读取槽位
            Cell* cell = &buffer_[pos & (Capacity - 1)];
            // release 和 acquire 通常成对使用
            // 在内存序(涉及 CPU 指令重排)中保证:
            // acquire 之前的指令绝不会被重排到 acquire 之后
            // 即 acquire 看到的是 acquire 之前所有指令执行后的值
            // --------------------------------------------------
            // 拿到槽位上对应的 seq
            size_t seq = cell->seq.load(std::memory_order_acquire);
            // 用 diff 指示 seq 和 pos 的差值
            intptr_t diff = static_cast<intptr_t>(seq)
                          - static_cast<intptr_t>(pos);
            // seq 和 pos 指代同一位置
            // 代表该位置 pos 可以写入
            if (diff == 0) {
                // 位置 pos 可能被多个申请者抢占
                if (tail_.compare_exchange_weak(
                        pos, pos + 1,
                        std::memory_order_relaxed,
                        std::memory_order_relaxed)) {
                    cell->value = std::forward<U>(value);
                    // release 和 acquire 通常成对使用
                    // 在内存序(涉及 CPU 指令重排)中保证:
                    // release 之后的指令绝不会被重排到 release 之前
                    // 即 release 之后的所有指令看到的是 release 执行后的值
                    cell->seq.store(pos + 1,
                                    std::memory_order_release);
                    // 抢占成功并写入数据
                    return true;
                }
                // 抢占失败, pos 值已更新, 下次循环开始时直接移动 Cell 指针
            // 队列满
            } else if (diff < 0) {
                return false;               // 队列满
            // 
            } else {
                pos = tail_.load(std::memory_order_relaxed);
            }
        }
    }

    // tail_ 和 head_ 从来没有被重置过, 它们会一直加下去, 直到 size_t 溢出.
    // 为什么不写成 tail_ = (tail_ + 1) % Capacity？
    // 因为如果指针回绕, 我们就无法区分“队列是空还是满”.
    // 通过让指针无限递增, 队列满的条件就是 tail_ - head_ == Capacity, 队列空就是 tail_ == head_.
    // 而在实际存入数组时, 再用 pos & (Capacity - 1) 映射到物理内存下标.
    alignas(64) std::atomic<size_t> head_;
    alignas(64) std::atomic<size_t> tail_;
    Cell buffer_[Capacity];
};

// ============================================================
// SPSCQueue —— 单生产者单消费者无锁环形队列
//   - 无 CAS, 只有 load/store
//   - head_ 和 tail_ 分属不同 cache line, 无伪共享
//   - Capacity 必须是 2 的幂
// ============================================================
template <typename T, size_t Capacity>
class SPSCQueue {
    static_assert((Capacity & (Capacity - 1)) == 0,
                  "Capacity must be power of 2");

public:
    SPSCQueue() : head_(0), tail_(0) {
        buffer_.resize(Capacity);
    }

    bool push(const T& value) {
        size_t t = tail_.load(std::memory_order_relaxed);
        size_t h = head_.load(std::memory_order_acquire);
        // 队列满
        if (t - h >= Capacity) return false;
        buffer_[t & (Capacity - 1)] = value;
        tail_.store(t + 1, std::memory_order_release);
        return true;
    }

    bool push(T&& value) {
        size_t t = tail_.load(std::memory_order_relaxed);
        size_t h = head_.load(std::memory_order_acquire);
        // 队列满
        if (t - h >= Capacity) return false;
        buffer_[t & (Capacity - 1)] = std::move(value);
        tail_.store(t + 1, std::memory_order_release);
        return true;
    }

    bool pop(T& value) {
        size_t h = head_.load(std::memory_order_relaxed);
        size_t t = tail_.load(std::memory_order_acquire);
        // 队列空
        if (h == t) return false;
        value = std::move(buffer_[h & (Capacity - 1)]);
        head_.store(h + 1, std::memory_order_release);
        return true;
    }

    inline size_t size() const {
        size_t t = tail_.load(std::memory_order_relaxed);
        size_t h = head_.load(std::memory_order_acquire);
        return t - h;
    }

    inline bool empty() const {
        return tail_.load(std::memory_order_relaxed)
             == head_.load(std::memory_order_acquire);
    }
    // ============================================================
    // [SPSC-BATCH] 批量接口：一次发布/推进一次索引，head/tail 缓存行乒乓 ÷N。
    // pushBatch：返回实际入队条数 (容量不足时部分入队，调用方对剩余部分自旋重试) ；
    //           单生产者语义不变，tail 一次 release 覆盖前面所有槽位写。
    // popBatch：返回实际出队条数 (0 = 空) ；单消费者语义不变，tail 一次 acquire。
    // 索引单调不回绕，与 push/pop 同款 "t - h" 容量判据。
    // ============================================================
    int pushBatch(const T* items, int n) {
        size_t t = tail_.load(std::memory_order_relaxed);
        size_t h = head_.load(std::memory_order_acquire);
        int space = static_cast<int>(Capacity - (t - h));
        const int m = (n < space) ? n : space;
        if (m <= 0) return 0;
        for (int i = 0; i < m; ++i) buffer_[(t + i) & (Capacity - 1)] = items[i];
        tail_.store(t + m, std::memory_order_release);
        return m;
    }
    int popBatch(T* out, int max_n) {
        size_t h = head_.load(std::memory_order_relaxed);
        size_t t = tail_.load(std::memory_order_acquire);
        int avail = static_cast<int>(t - h);
        const int m = (max_n < avail) ? max_n : avail;
        if (m <= 0) return 0;
        for (int i = 0; i < m; ++i) out[i] = std::move(buffer_[(h + i) & (Capacity - 1)]);
        head_.store(h + m, std::memory_order_release);
        return m;
    }

private:
    // tail_ 和 head_ 从来没有被重置过, 它们会一直加下去, 直到 size_t 溢出.
    // 为什么不写成 tail_ = (tail_ + 1) % Capacity？
    // 因为如果指针回绕, 我们就无法区分“队列是空还是满”.
    // 通过让指针无限递增, 队列满的条件就是 tail_ - head_ == Capacity, 队列空就是 tail_ == head_.
    // 而在实际存入数组时, 再用 pos & (Capacity - 1) 映射到物理内存下标.
    alignas(64) std::atomic<size_t> head_;
    alignas(64) std::atomic<size_t> tail_;
    std::vector<T> buffer_;
};