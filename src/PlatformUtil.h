// PlatformUtil.h
#pragma once

#include <cstdint>
#include <cstddef>
#include <cstring>
#include <chrono>
// ============================================================
// 平台相关头文件
// ============================================================
#if defined(__linux__)
  #include <pthread.h>
  #include <sched.h>
  #include <linux/futex.h>
  #include <sys/syscall.h>
  #include <unistd.h>
  #include <stdint.h>
  #include <atomic>
  #include <pthread.h>
  #include <cstdio>
  #include <cstdarg>
#elif defined(_WIN32)
  #include <io.h>
  #include <stdint.h>
  #include <atomic>
#endif

// ============================================================
// CPU 暂停 / 绑核
// ============================================================
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__)
  #include <xmmintrin.h>
  #define CPU_PAUSE() _mm_pause()
#elif defined(__aarch64__)
  #define CPU_PAUSE() __asm__ volatile("yield" ::: "memory")
#else
  #include <thread>
  #define CPU_PAUSE() std::this_thread::yield()
#endif

static inline void pin_thread_to_core(int core) {
#if defined(__linux__)
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(core, &set);
    pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
#else
    (void)core;
#endif
}

// ============================================================
// futex 工具（Linux 进程内私有等待）
// ============================================================
static inline int futex_wait(std::atomic<uint32_t>* addr, uint32_t val) {
#if defined(__linux__)
    return syscall(SYS_futex, reinterpret_cast<volatile uint32_t*>(addr),
                   FUTEX_WAIT_PRIVATE, val, nullptr, nullptr, 0);
#else
    (void)addr; (void)val;
    return -1;
#endif
}

static inline int futex_wake(std::atomic<uint32_t>* addr, int count) {
#if defined(__linux__)
    return syscall(SYS_futex, reinterpret_cast<volatile uint32_t*>(addr),
                   FUTEX_WAKE_PRIVATE, count, nullptr, nullptr, 0);
#else
    (void)addr; (void)count;
    return -1;
#endif
}

// ============================================================
// fsync / fileno 跨平台
// ============================================================
#if defined(_WIN32)
  #define FSYNC_FD(fd) _commit(fd)
  #define FILENO(f)    _fileno(f)
#else
  #define FSYNC_FD(fd) fsync(fd)
  #define FILENO(f)    fileno(f)
#endif

// ============================================================
// CRC32
// ============================================================
// CRC32 实现选择
//   0 = BASIC    ：（查表版，CRC-32/ISO-HDLC，多项式 0xEDB88320）
//                  逐字节查表，1KB 表，代码简洁，作为兜底与参考
//   1 = SLICE8   ：slice-by-8，8KB 表，256B 输入下约 2-3x 吞吐
// ============================================================
#ifndef PLATFORM_CRC32_MODE
  #define PLATFORM_CRC32_MODE 1
#endif

static_assert(PLATFORM_CRC32_MODE == 0 || PLATFORM_CRC32_MODE == 1,
              "PLATFORM_CRC32_MODE must be 0 or 1");

// ---------- 公共 CRC-32/ISO-HDLC 多项式 0xEDB88320 ----------
// 两种实现必须使用相同多项式，输出 bit-for-bit 一致。
// 任何切换都不影响协议兼容性。

// ---------- BASIC：逐字节查表 ----------
inline uint32_t crc32_calc_basic(const void* data, size_t len) {
    static const uint32_t* table = [] {
        static uint32_t t[256];
        for (uint32_t i = 0; i < 256; ++i) {
            uint32_t c = i;
            for (int k = 0; k < 8; ++k)
                c = (c & 1) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
            t[i] = c;
        }
        return t;
    }();

    const uint8_t* p = static_cast<const uint8_t*>(data);
    uint32_t c = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; ++i)
        c = table[(c ^ p[i]) & 0xFF] ^ (c >> 8);
    return c ^ 0xFFFFFFFFu;
}

// ---------- SLICE8：slice-by-8 ----------
inline uint32_t crc32_calc_slice8(const void* data, size_t len) {
    static const uint32_t* tables = [] {
        static uint32_t t[8][256];
        // 第 0 张表与 BASIC 相同
        for (uint32_t i = 0; i < 256; ++i) {
            uint32_t c = i;
            for (int k = 0; k < 8; ++k)
                c = (c & 1) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
            t[0][i] = c;
        }
        // 第 s 张表由第 s-1 张递推
        for (int s = 1; s < 8; ++s) {
            for (uint32_t i = 0; i < 256; ++i) {
                uint32_t prev = t[s - 1][i];
                t[s][i] = t[0][prev & 0xFF] ^ (prev >> 8);
            }
        }
        return &t[0][0];
    }();

    const uint8_t* p = static_cast<const uint8_t*>(data);
    uint32_t c = 0xFFFFFFFFu;

    // 每次吃 8 字节，8 张表并行查找
    while (len >= 8) {
        uint64_t w;
        std::memcpy(&w, p, 8);      // 避免 UB：unaligned / strict-aliasing

        c ^= static_cast<uint32_t>(w);
        uint32_t hi = static_cast<uint32_t>(w >> 32);

        c = tables[7 * 256 + (c & 0xFF)]
          ^ tables[6 * 256 + ((c >> 8) & 0xFF)]
          ^ tables[5 * 256 + ((c >> 16) & 0xFF)]
          ^ tables[4 * 256 + ((c >> 24) & 0xFF)]
          ^ tables[3 * 256 + (hi & 0xFF)]
          ^ tables[2 * 256 + ((hi >> 8) & 0xFF)]
          ^ tables[1 * 256 + ((hi >> 16) & 0xFF)]
          ^ tables[0 * 256 + ((hi >> 24) & 0xFF)];

        p += 8;
        len -= 8;
    }

    // 尾部 < 8 字节退回逐字节
    while (len--) {
        c = tables[(c ^ *p++) & 0xFF] ^ (c >> 8);
    }

    return c ^ 0xFFFFFFFFu;
}

// ---------- 统一入口：编译期选择 ----------
inline uint32_t crc32_calc(const void* data, size_t len) {
#if PLATFORM_CRC32_MODE == 1
    return crc32_calc_slice8(data, len);
#else
    return crc32_calc_basic(data, len);
#endif
}

// ============================================================
// [RX-OBS] 线程命名（top -H / [RX-CPU] 按名字聚合，上限 15 字符）
// ============================================================
#if defined(__linux__)
inline void set_thread_name_v(pthread_t h, const char* fmt, va_list ap) {
    char buf[16];
    vsnprintf(buf, sizeof(buf), fmt, ap);
    (void)pthread_setname_np(h, buf);
}

inline void set_thread_name(pthread_t h, const char* fmt, ...) {
    va_list ap; va_start(ap, fmt); set_thread_name_v(h, fmt, ap); va_end(ap);
}

inline void set_thread_name_self(const char* fmt, ...) {
    va_list ap; va_start(ap, fmt); set_thread_name_v(pthread_self(), fmt, ap); va_end(ap);
}
#else
inline void set_thread_name(void*, const char*, ...) {}
inline void set_thread_name_self(const char*, ...) {}
#endif

// [RX-OBS] 轻量单调时钟（vDSO，自旋预算用）
static inline uint64_t now_steady_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}
