// Statistics.h
#pragma once

#include <cstdint>
#include <cstdio>
#include <atomic>
#include <map>
#include <vector>
#include <string>
#include <algorithm>
#include <thread>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cctype>

#include "Probe.h"
#include "Logger.h"
#include "PlatformUtil.h"

#if defined(__linux__)
  #include <dirent.h>
  #include <unistd.h>
  #include <string.h>
#elif defined(_WIN32)

#endif

struct Statistics {
    // 发送端
    uint64_t senderPublishCount = 0;
    uint64_t senderUdpSentSuccess = 0;

    // 接收端网络层
    uint64_t udpReceived = 0;
    uint64_t udpCrcFail = 0;
    uint64_t udpSimDropped = 0;
    uint64_t ringPublishedUdp = 0;
    uint64_t retransmitRequests = 0;
    uint64_t retransmitRequestedMsgs = 0;
    uint64_t retransmitMsgsReceived = 0;

    // 订阅者层
    uint64_t totalDelivered = 0;
    uint64_t totalLost = 0;
    uint64_t totalUpgrades = 0;
    uint64_t totalDowngrades = 0;

    // 业务层 (ReliableConsumer) 
    uint64_t maxBusinessConsumedSeq = 0;
    uint64_t totalDedupSkipped = 0;
    uint64_t totalProcessOk = 0;
    uint64_t totalProcessFail = 0;
    uint64_t totalCompensateOk = 0;
    uint64_t totalDeadLetter = 0;

    void dump() const {
        LOG_INFO("\n========== 完整统计 ==========");

        LOG_INFO("  ── 发送端 ──\n"
                 "  发布计数: %llu\n"
                 "  UDP 发送成功: %llu",
                 (unsigned long long)senderPublishCount,
                 (unsigned long long)senderUdpSentSuccess);

        LOG_INFO("  ── 接收端网络层 ──\n"
                 "  UDP 收到: %llu\n"
                 "  CRC 失败: %llu\n"
                 "  模拟丢包: %llu\n"
                 "  写 RingBuffer: %llu",
                 (unsigned long long)udpReceived,
                 (unsigned long long)udpCrcFail,
                 (unsigned long long)udpSimDropped,
                 (unsigned long long)ringPublishedUdp);

        LOG_INFO("  重传请求次数: %llu\n"
                 "  重传请求覆盖消息: %llu\n"
                 "  重传实际收到: %llu",
                 (unsigned long long)retransmitRequests,
                 (unsigned long long)retransmitRequestedMsgs,
                 (unsigned long long)retransmitMsgsReceived);

        LOG_INFO("  ── 订阅者层 ──\n"
                 "  总交付 (delivered): %llu\n"
                 "  总缺口 (lost): %llu\n"
                 "  总升档: %llu\n"
                 "  总降档: %llu",
                 (unsigned long long)totalDelivered,
                 (unsigned long long)totalLost,
                 (unsigned long long)totalUpgrades,
                 (unsigned long long)totalDowngrades);

        LOG_INFO("  ── 业务层 ──\n"
                 "  最大连续业务序号: %llu\n"
                 "  去重跳过: %llu\n"
                 "  处理成功: %llu\n"
                 "  处理失败: %llu\n"
                 "  补偿成功: %llu\n"
                 "  死信: %llu",
                 (unsigned long long)maxBusinessConsumedSeq,
                 (unsigned long long)totalDedupSkipped,
                 (unsigned long long)totalProcessOk,
                 (unsigned long long)totalProcessFail,
                 (unsigned long long)totalCompensateOk,
                 (unsigned long long)totalDeadLetter);

        LOG_INFO("================================");
    }
};

// ============================================================
// [RX-OBS] ThreadCpuMonitor —— 1Hz 每线程 CPU% (按线程名聚合) 
//   + 内核侧 UDP 丢包采样 (/proc/net/udp drops、/proc/net/snmp RcvbufErrors) 
//   这是"哪个阶段饱和"的唯一权威信号；1Hz 读 ~20 个小文件，开销可忽略。
// ============================================================
#if defined(__linux__)
class ThreadCpuMonitor {
public:
    // udp_port_lo/hi：监听该区间本地端口的内核丢包 (<0 关闭) 
    void start(uint32_t interval_ms = 1000, int udp_port_lo = -1, int udp_port_hi = -1) {
        interval_ms_ = interval_ms;
        port_lo_ = udp_port_lo; port_hi_ = udp_port_hi;
        bool exp = false;
        if (!run_.compare_exchange_strong(exp, true)) return;
        th_ = std::thread(&ThreadCpuMonitor::run, this);
    }
    void stop() {
        bool exp = true;
        if (!run_.compare_exchange_strong(exp, false)) return;
        if (th_.joinable()) th_.join();
    }
    ~ThreadCpuMonitor() { stop(); }
private:
    void sample_once(std::map<std::string, uint64_t>& out) {
        DIR* d = ::opendir("/proc/self/task");
        if (!d) return;
        struct dirent* de;
        while ((de = ::readdir(d)) != nullptr) {
            if (de->d_name[0] < '0' || de->d_name[0] > '9') continue;
            char path[96];
            // L141 (sample_once)  tid ≤ 10 位十进制；精度封顶消 -Wformat-truncation
            ::snprintf(path, sizeof(path), "/proc/self/task/%.10s/stat", de->d_name);
            FILE* f = ::fopen(path, "r");
            if (!f) continue;
            char buf[512];
            const bool got = (::fgets(buf, sizeof(buf), f) != nullptr);
            ::fclose(f);
            if (!got) continue;
            // stat: pid (comm) state ppid ... utime stime ...
            char* p1 = ::strchr(buf, '(');
            char* p2 = ::strrchr(buf, ')');
            if (!p1 || !p2 || p2 <= p1) continue;
            std::string name(p1 + 1, static_cast<size_t>(p2 - p1 - 1));
            unsigned long utime = 0, stime = 0;
            // ')' 之后：state + 10 个数值字段 + utime + stime
            if (::sscanf(p2 + 1,
                         " %*c %*d %*d %*d %*d %*d %*d %*d %*d %*d %*d %lu %lu",
                         &utime, &stime) != 2) continue;
            out[name] += utime + stime;
        }
        ::closedir(d);
    }
    // ============================================================
    // [RX-NET] kernel UDP drops —— 按本进程 socket inode 过滤
    // 原委：原按本地端口区间过滤 /proc/net/udp。而发送端 8 个 socket 的
    // 【源端口】正是同一区间 (NetSender 构造里 bind(mcast_port+i)) ，
    // 两进程同机 (loopback 测试模式) 时被一并计入：发送端 socket 的
    // drops 以发送包速增长 (500k 实测 ≈625k/s ≈ 500k×40/32) ，形成
    // 恒定假基线，三轮判读受扰——真实丢包只能"读数减基线"肉眼算。
    // 旁证：同期 rcvbuf_errors=0/s，说明这批 drops 不走 rcvbuf-full
    // 计数路径，但落在 sk_drops 列里——按 socket 归属过滤即可剔除。
    // 原理：/proc/self/fd/* 的 readlink 为 "socket:[inode]"——取本进程
    // 拥有的全部 socket inode 集合；/proc/net/udp 行 (第 10 列 inode) 
    // 在集合内才累加 drops。端口区间保留为廉价预筛。
    // 生命周期：本进程 UDP socket 仅构造期创建、进程存续期不变；
    // fd 表每次调用重扫 (1Hz、~20 项) ，TCP 等动态 fd 增减也正确。
    // 退化保护：fd 表读不到 (容器无 /proc 权限等) → own_inodes 为空
    // → 回退端口过滤 (旧行为) 并在日志里标 FALLBACK，不静默报 0。
    // ============================================================
    uint64_t read_udp_drops() {
        if (port_lo_ < 0) return 0;
        // ---- ① 本进程 socket inode 集合 ----
        std::vector<unsigned long> own_inodes;
        own_inodes.reserve(32);
        DIR* fd_dir = ::opendir("/proc/self/fd");
        if (fd_dir) {
            struct dirent* de;
            char path[64];
            char target[64];
            while ((de = ::readdir(fd_dir)) != nullptr) {
                if (de->d_name[0] < '0' || de->d_name[0] > '9') continue;
                // L191 (read_udp_drops)  fd 同理
                ::snprintf(path, sizeof(path), "/proc/self/fd/%.10s", de->d_name);
                const ssize_t n = ::readlink(path, target, sizeof(target) - 1);
                if (n <= 0) continue;
                target[n] = '\0';
                if (::strncmp(target, "socket:[", 8) != 0) continue;
                own_inodes.push_back(::strtoul(target + 8, nullptr, 10));
            }
            ::closedir(fd_dir);
        }
        std::sort(own_inodes.begin(), own_inodes.end());
        const bool have_inodes = !own_inodes.empty();
        inode_filter_ok_ = have_inodes;
        // ---- ② /proc/net/udp：端口预筛 → inode 精筛 → 累加 drops ----
        FILE* f = ::fopen("/proc/net/udp", "r");
        if (!f) { last_matched_ = 0; return 0; }
        char line[512];
        uint64_t sum = 0;
        size_t matched = 0;
        if (!::fgets(line, sizeof(line), f)) { // 表头
            ::fclose(f);
            last_matched_ = 0;
            return 0;
        }
        while (::fgets(line, sizeof(line), f)) {
            char* save = nullptr;
            char* tok = ::strtok_r(line, " \t\r\n", &save);
            int idx = 0;
            uint64_t drops = 0;
            unsigned long inode = 0;
            bool port_match = false;
            // 列序 (按空白切分，tx:rx / tr:when 各为单 token) ：
            //   sl(0) local_address(1) rem_address(2) st(3) tx:rx(4)
            //   tr:when(5) retrnsmt(6) uid(7) timeout(8) inode(9)
            //   ref(10) pointer(11) drops(12)
            while (tok) {
                if (idx == 1) { // local_address "XXXXXXXX:PORT"
                    const char* colon = ::strrchr(tok, ':');
                    if (colon) {
                        const unsigned port = (unsigned)::strtoul(colon + 1, nullptr, 16);
                        port_match = (port >= (unsigned)port_lo_ && port <= (unsigned)port_hi_);
                    }
                }
                if (idx == 9) inode = ::strtoul(tok, nullptr, 10);
                if (idx == 12) drops = ::strtoull(tok, nullptr, 10);
                tok = ::strtok_r(nullptr, " \t\r\n", &save);
                ++idx;
            }
            if (!port_match) continue;
            // inode 精筛：非本进程 socket (同端口的发送端源 socket) 剔除
            if (have_inodes && !std::binary_search(own_inodes.begin(), own_inodes.end(), inode)) continue;
            sum += drops;
            ++matched;
        }
        ::fclose(f);
        last_matched_ = matched;
        return sum;
    }
    // /proc/net/snmp: "Udp:" 头行 + 值行，取 RcvbufErrors 列
    uint64_t read_snmp_rcvbuf_errors() {
        FILE* f = ::fopen("/proc/net/snmp", "r");
        if (!f) return 0;
        char line[1024];
        // std::vector<std::string> header;
        uint64_t val = 0;
        bool have_header = false;
        while (::fgets(line, sizeof(line), f)) {
            if (::strncmp(line, "Udp:", 4) != 0) continue;
            std::vector<std::string> toks;
            char* save = nullptr;
            char* tok = ::strtok_r(line + 4, " \t\r\n", &save);
            while (tok) { toks.push_back(tok); tok = ::strtok_r(nullptr, " \t\r\n", &save); }
            if (!have_header) {
                for (size_t i = 0; i < toks.size(); ++i)
                    if (toks[i] == "RcvbufErrors") {
                        col_ = i; have_header = true; break;
                    }
                continue;   // 本行是头行，等下一行值行
            }
            if (have_header && col_ < toks.size())
                val = ::strtoull(toks[col_].c_str(), nullptr, 10);
            break;   // 取第一个 Udp 对即可
        }
        ::fclose(f);
        return val;
    }
    // ============================================================
    // [RX-SOFTNET] /proc/net/softnet_stat 逐行之和 (backlog 丢 / 时间挤压) 
    // 原委：loopback 下 1ms 级全流黑障 ([BLACKOUT-1MS]) 与流尾 28 块丢失
    //  ([TAIL-DRAIN]) 发生时 socket 级计数全零——丢点在 socket 队列之前。
    // backlog 溢出 (netdev_max_backlog，默认 1000/CPU) 计入第 2 列 dropped，
    // 处理预算耗尽计入第 3 列 time_squeeze；两者皆非 → 内核更深处无
    // 计数器的丢点。每 CPU 一行、11 个十六进制字段。
    // ============================================================
    uint64_t read_softnet(uint64_t& squeeze) {
        squeeze = 0;
        FILE* f = ::fopen("/proc/net/softnet_stat", "r");
        if (!f) return 0;
        char line[512];
        uint64_t dropped = 0;
        while (::fgets(line, sizeof(line), f)) {
            unsigned long long processed = 0, d = 0, s = 0;
            if (::sscanf(line, "%llx %llx %llx", &processed, &d, &s) < 3) continue;
            dropped += d;
            squeeze += s;
        }
        ::fclose(f);
        return dropped;
    }

    void run() {
        set_thread_name_self("cpu-mon");
        const long hz = ::sysconf(_SC_CLK_TCK);
        std::map<std::string, uint64_t> prev, cur;
        sample_once(prev);
        uint64_t prev_drops = read_udp_drops();
        uint64_t prev_rbe   = read_snmp_rcvbuf_errors();
        uint64_t prev_sq = 0;
        uint64_t prev_soft = read_softnet(prev_sq);
        auto last = std::chrono::steady_clock::now();
        while (run_.load(std::memory_order_relaxed)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(interval_ms_));
            const auto now = std::chrono::steady_clock::now();
            const double secs = std::chrono::duration<double>(now - last).count();
            last = now;
            sample_once(cur);
            // 组装 [RX-CPU] 行：按 delta 降序 top12 + 总和
            std::vector<std::pair<std::string, double>> rows;
            double total = 0;
            for (auto& kv : cur) {
                uint64_t p = 0;
                auto it = prev.find(kv.first);
                if (it != prev.end() && kv.second >= it->second) p = kv.second - it->second;
                const double pct = (hz > 0 && secs > 0)
                    ? p * 100.0 / (double(hz) * secs) : 0.0;
                total += pct;
                if (pct >= 1.0) rows.emplace_back(kv.first, pct);   // <1% 不刷屏
            }
            std::sort(rows.begin(), rows.end(),
                      [](const std::pair<std::string, double>& a,
                         const std::pair<std::string, double>& b)
                      { return a.second > b.second; });
            std::string line = "[RX-CPU] ";
            char buf[64];
            const size_t n = rows.size() < 12 ? rows.size() : 12;
            for (size_t i = 0; i < n; ++i) {
                ::snprintf(buf, sizeof(buf), "%s=%.0f%% ", rows[i].first.c_str(), rows[i].second);
                line += buf;
            }
            ::snprintf(buf, sizeof(buf), "| total=%.0f%%", total);
            line += buf;
            LOG_INFO("%s", line.c_str());
            // [RX-NET] 内核侧丢包 (WSL 下"软件不慢但吞吐低"的头号嫌疑) 
            const uint64_t drops = read_udp_drops();
            const uint64_t rbe = read_snmp_rcvbuf_errors();
            uint64_t sq = 0;
            const uint64_t soft = read_softnet(sq);
            if (port_lo_ >= 0) {
                // rcvbuf_errors 来自 /proc/net/snmp (系统级) ：loopback 测试模式下发送端源
                // socket 收到自身组播回环副本并丢弃，形成 ≈发送包速 的恒定基线 (≈625k/s
                // @500k) ；判读一律用 kernel_udp_drops (已按本进程 inode 过滤) 。
                LOG_INFO("[RX-NET] kernel_udp_drops=%llu/s rcvbuf_errors=%llu/s(系统级,含回环基线) (ports %d..%d, own_sockets=%zu%s)",
                    (unsigned long long)(drops >= prev_drops ? drops - prev_drops : 0),
                    (unsigned long long)(rbe >= prev_rbe ? rbe - prev_rbe : 0),
                    port_lo_, port_hi_, last_matched_, inode_filter_ok_ ? "" : " FALLBACK");
                // [RX-SOFTNET] backlog 丢/挤每秒增量 (见 read_softnet 注释) 
                LOG_INFO("[RX-SOFTNET] backlog_dropped=%llu/s time_squeeze=%llu/s",
                    (unsigned long long)(soft >= prev_soft ? soft - prev_soft : 0),
                    (unsigned long long)(sq >= prev_sq ? sq - prev_sq : 0));
            }
            prev_drops = drops;
            prev_rbe = rbe;
            prev_soft = soft;
            prev_sq = sq;
            // [RX-LAT] 三个直方图的 1s 差分；全零则整行跳过，不刷屏
            {
                const auto bl = probe_lat(LAT_CONS_BACKLOG).delta();
                const auto cb = probe_lat(LAT_COMMIT_BATCH_US).delta();
                const auto e2 = probe_lat(LAT_E2E_MS).delta();
                char s0[96] = "", s1[96] = "", s2[96] = "";
                if (bl.count > 0)
                    ::snprintf(s0, sizeof(s0), " backlog p50=%llu p90=%llu p99=%llu max=%llu 条(n=%llu)",
                               (unsigned long long)bl.p50, (unsigned long long)bl.p90,
                               (unsigned long long)bl.p99, (unsigned long long)bl.max,
                               (unsigned long long)bl.count);
                if (cb.count > 0)
                    ::snprintf(s1, sizeof(s1), " commit p50=%llu p99=%llu max=%llu us",
                               (unsigned long long)cb.p50, (unsigned long long)cb.p99,
                               (unsigned long long)cb.max);
                if (e2.count > 0)
                    ::snprintf(s2, sizeof(s2), " e2e p50=%llu p99=%llu max=%llu ms",
                               (unsigned long long)e2.p50, (unsigned long long)e2.p99,
                               (unsigned long long)e2.max);
                if (s0[0] || s1[0] || s2[0])
                    LOG_INFO("[RX-LAT]%s%s%s", s0, s1, s2);
            }

            prev.swap(cur);
            cur.clear();
        }
    }
    std::thread th_;
    std::atomic<bool> run_{false};
    uint32_t interval_ms_ = 1000;
    int port_lo_ = -1,
        port_hi_ = -1;
    size_t col_ = 0;
    size_t last_matched_ = 0;      // [RX-NET] 本次采样命中的本进程 socket 行数 (应为 NET_UDP_RX_LANES) 
    bool inode_filter_ok_ = false; // [RX-NET] inode 过滤是否生效 (false = 回退端口过滤) 
};
#endif // __linux__