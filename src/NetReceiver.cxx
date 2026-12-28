// NetReceiver.cxx
#include "NetReceiver.h"
#include "MultiTierRingBuffer.h"
#include "Logger.h"
#include "PlatformUtil.h"
#include <cstring>
#include <cstdio>
#include <thread>
#include <chrono>
#include <netinet/tcp.h>   // TCP_NODELAY ([FIX-THRU-2]) 

// ============================================================
// [AUD] 文件内单调毫秒时钟
// 原委：工程没有全局 nowMs() (各处取时间都是内联 chrono) ，
// 审计汇总需要一个毫秒节拍，就地补一个文件内 helper。
// 原理：steady_clock 单调不受系统时间跳变影响；无锁无状态，
// 任意线程可调。
// ============================================================
static inline uint64_t audNowMs() {
    return (uint64_t)std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}

#ifdef _WIN32
  #pragma comment(lib, "ws2_32.lib")
  static void winsockInit() {
      static bool inited = false;
      if (!inited) {
          WSADATA wsa;
          WSAStartup(MAKEWORD(2, 2), &wsa);
          inited = true;
      }
  }
#endif

// ============================================================
// 构造
// ============================================================
NetReceiver::NetReceiver(const std::string& group, uint16_t mcast_port,
                         const std::string& sender_host, uint16_t tcp_port,
                         MultiTierRingBuffer& ring)
    : sender_host_(sender_host), sender_tcp_port_(tcp_port),
      ring_(ring), running_(false), tcp_fd_(INVALID_SOCK), tcp_connected_(false) {
#ifdef _WIN32
    winsockInit();
#endif

    // ★ 多组播流：建 NET_UDP_RX_LANES 个 socket，各绑不同端口
    for (int i = 0; i < NET_UDP_RX_LANES; ++i) {
        udp_socks_[i] = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
        if (udp_socks_[i] == INVALID_SOCK) {
            LOG_ERROR_SYS("socket[%d] creation failed", i);
            exit(1);
        }
        int reuse = 1;
        setsockopt(udp_socks_[i], SOL_SOCKET, SO_REUSEADDR,
                   reinterpret_cast<const char*>(&reuse), sizeof(reuse));
        // ★ 不需要 SO_REUSEPORT：8 个 socket bind 8 个不同端口

        struct sockaddr_in bind_addr;
        std::memset(&bind_addr, 0, sizeof(bind_addr));
        bind_addr.sin_family = AF_INET;
        bind_addr.sin_port   = htons(mcast_port + i);   // ★ 关键
        bind_addr.sin_addr.s_addr = INADDR_ANY;
        if (bind(udp_socks_[i], (struct sockaddr*)&bind_addr,
                 sizeof(bind_addr)) < 0) {
            LOG_ERROR_SYS("bind port %u failed", (unsigned)(mcast_port + i));
            exit(1);
        }

        struct in_addr addr;
        inet_pton(AF_INET, group.c_str(), &addr);
        uint32_t ip = ntohl(addr.s_addr);
        bool is_multicast = (ip >= 0xE0000000 && ip <= 0xEFFFFFFF);
        if (is_multicast) {
            struct ip_mreq mreq;
            inet_pton(AF_INET, group.c_str(), &mreq.imr_multiaddr);
            // [FIX-MCAST-LO] 成员加入接口 —— 仅编译期测试开关
            if (MCAST_FORCE_LO_ENABLED) {
                mreq.imr_interface.s_addr = htonl(INADDR_LOOPBACK);
            } else {
                mreq.imr_interface.s_addr = INADDR_ANY;
            }
            if (setsockopt(udp_socks_[i], IPPROTO_IP, IP_ADD_MEMBERSHIP,
                           reinterpret_cast<const char*>(&mreq), sizeof(mreq)) < 0) {
                LOG_WARN_SYS("socket[%d] IP_ADD_MEMBERSHIP failed", i);
            } else if (MCAST_FORCE_LO_ENABLED) {
                LOG_WARN("socket[%d] [测试模式] 组播成员加入 loopback ✓ "
                         "(MCAST_FORCE_LO=1，真实部署禁止开启)", i);
            }
        }

        // ★ 每个 socket rcvbuf 32MB (8 个合起来 256MB，与原来单 socket 相当) 
        int rcvbuf = RCV_BUF_BYTES;
        setsockopt(udp_socks_[i], SOL_SOCKET, SO_RCVBUFFORCE,
                   &rcvbuf, sizeof(rcvbuf));

        int actual_rcvbuf = 0;
        socklen_t optlen = sizeof(actual_rcvbuf);
        if (getsockopt(udp_socks_[i], SOL_SOCKET, SO_RCVBUF,
                       reinterpret_cast<char*>(&actual_rcvbuf), &optlen) == 0) {
            if (actual_rcvbuf < rcvbuf) {
                LOG_WARN("[NetReceiver] socket[%d] SO_RCVBUF 被内核截断："
                         "请求 %d 字节，实际 %d 字节。"
                         "修复: sudo sysctl -w net.core.rmem_max=67108864",
                         i, rcvbuf, actual_rcvbuf);
            } else {
                LOG_INFO("[NetReceiver] socket[%d] SO_RCVBUF = %d 字节 (%.1f MB) ✓",
                         i, actual_rcvbuf, actual_rcvbuf / 1024.0 / 1024.0);
            }
        }
    }

    // 模式提示
    {
        struct in_addr addr;
        inet_pton(AF_INET, group.c_str(), &addr);
        uint32_t ip = ntohl(addr.s_addr);
        bool is_multicast = (ip >= 0xE0000000 && ip <= 0xEFFFFFFF);
        if (is_multicast) {
            LOG_INFO("多组播流模式：%d 个 socket 绑定端口 %u~%u，加入组播 %s",
                     NET_UDP_RX_LANES, mcast_port, mcast_port + NET_UDP_RX_LANES - 1,
                     group.c_str());
        } else {
            LOG_INFO("多单播流模式：%d 个 socket 绑定端口 %u~%u",
                     NET_UDP_RX_LANES, mcast_port, mcast_port + NET_UDP_RX_LANES - 1);
        }
    }

    // ============================================================
    // [P1-2b] 初始化每对的 UDPLaneBatch 池
    //   池大小 8：收包线程最多持 1 个 (在 recvmmsg 中) + 处理线程
    //   最多持 1 个 (在 onBatchReceived 中) + 冗余 6 个覆盖突发。
    //   队列容量 16 > 池大小 8，work_queue 和 free_list 永远不会满。
    // ============================================================
    for (int i = 0; i < NET_UDP_RX_LANES; ++i) {
        for (int j = 0; j < 8; ++j) {
            pipelines_[i].pool[j].reset(new UDPLaneBatch());
            const bool ok = pipelines_[i].free_list.push(pipelines_[i].pool[j].get());
            if (!ok) {
                LOG_ERROR("[P1-2b] socket[%d] free_list push 失败 (初始 %d/8，容量 16) ",
                          i, j);
                exit(1);
            }
        }
    }

    // ★ FIX: 上轮改写多 socket 时漏掉了这一行。
    //   少了它 fec_manager_ 是空的，后续 fecManager()->setCommitNotifier()
    //   会在 nullptr 上调 operator= → segfault。
    fec_manager_.reset(new fec::FECBlockManager(&ring_));

    LOG_INFO("NetReceiver 初始化完成，FEC已启用 (K=%d, M=%d)",
             FECConfig::DATA_K, FECConfig::REDUNDANT_M);
}

NetReceiver::~NetReceiver() { stop(); }

// ============================================================
// 生命周期
// ============================================================
void NetReceiver::start() {
    running_.store(true);
    fec_manager_->startCommitter();
    fec_manager_->startPhysicalExecutor();
    tcp_connected_.store(false);

    // ★ 4 个 recv 线程，每个绑不同 tag 拿不同核
    for (int i = 0; i < NET_UDP_RX_LANES; ++i) {
        udp_threads_[i] = std::thread(&NetReceiver::UDPSwiftRXLane, this, i);
        set_thread_name(udp_threads_[i].native_handle(), "rx-udp%d", i);
    }

    // ============================================================
    // [P1-2b] 8 个处理线程 (与 8 个收包线程 1:1 配对) 
    //   启动时序：先收包线程，后处理线程。处理线程启动略慢，但收包
    //   线程 push 到 work_queue 后不阻塞 (队列空着就能 push) ，
    //   没有"处理线程没启动"的问题。
    // ============================================================
    processor_running_.store(true);
    for (int i = 0; i < NET_UDP_RX_LANES; ++i) {
        pipelines_[i].processor_thread = std::thread(&NetReceiver::udpProcessorLoop, this, i);
        set_thread_name(pipelines_[i].processor_thread.native_handle(), "rx-proc%d", i);
    }

    retransmit_running_.store(true);
    retransmit_thread_ = std::thread(&NetReceiver::retransmitWorker, this);
    set_thread_name(retransmit_thread_.native_handle(), "rx-retwk");
    retransmit_sender_running_.store(true);
    retransmit_sender_thread_ = std::thread(&NetReceiver::retransmitSenderLoop, this);
    set_thread_name(retransmit_sender_thread_.native_handle(), "rx-retsnd");
}

void NetReceiver::stop() {
    bool expected = true;
    if (!running_.compare_exchange_strong(expected, false)) return;

    // ★ shutdown 所有 socket，唤醒所有 recvmmsg
    for (int i = 0; i < NET_UDP_RX_LANES; ++i) {
        if (udp_socks_[i] != INVALID_SOCK) {
            ::shutdown(udp_socks_[i], SHUT_RDWR);
        }
    }

    // ============================================================
    // [P1-2b] 退出时序：
    //   1. 收包线程先 join (recvmmsg 被 shutdown 唤醒后退出循环) 
    //   2. 再通知处理线程退出 (processor_running_ = false) 
    //   3. 处理线程看到 processor_running_==false && work_queue 空
    //      → 退出循环 (会 drain 队列里剩余的工作) 
    // ============================================================

    // 1. 收包线程先退出
    for (int i = 0; i < NET_UDP_RX_LANES; ++i) {
        if (udp_threads_[i].joinable()) udp_threads_[i].join();
    }

    // 2. 通知处理线程退出
    processor_running_.store(false);

    // [IDLE-PARK-①] 唤醒可能停车中的处理线程：seq++ 令 futex 值校验
    // 必不匹配 (等待者即刻 EAGAIN 返回) + 显式 wake 双保险
    for (int i = 0; i < NET_UDP_RX_LANES; ++i) {
        pipelines_[i].park_seq.fetch_add(1, std::memory_order_release);
        futex_wake(&pipelines_[i].park_seq, INT32_MAX);
    }

    // 3. join 处理线程 (处理线程会 drain work_queue 后退出) 
    for (int i = 0; i < NET_UDP_RX_LANES; ++i) {
        if (pipelines_[i].processor_thread.joinable()) {
            pipelines_[i].processor_thread.join();
        }
    }

    retransmit_sender_running_.store(false);
    rq_cv_.notify_all();   // [IDLE-PARK-②] 唤醒等待中的 retsnd，join 不挂

    if (retransmit_sender_thread_.joinable()) retransmit_sender_thread_.join();

    retransmit_running_.store(false);
    rq_cv_.notify_all();
    if (retransmit_thread_.joinable()) retransmit_thread_.join();

    closeTcpConnection();

    // ★ 关闭 4 个 socket
    for (int i = 0; i < NET_UDP_RX_LANES; ++i) {
        if (udp_socks_[i] != INVALID_SOCK) {
            CLOSE_SOCKET(udp_socks_[i]);
            udp_socks_[i] = INVALID_SOCK;
        }
    }
}

// ============================================================
// TCP 连接管理
// ============================================================
bool NetReceiver::ensureTcpConnection() {
    std::lock_guard<std::mutex> lk(tcp_mu_);
    if (tcp_connected_.load() && tcp_fd_ != INVALID_SOCK) return true;

    rd_conn_attempts_.fetch_add(1, std::memory_order_relaxed);

    if (tcp_fd_ != INVALID_SOCK) {
        CLOSE_SOCKET(tcp_fd_);
        tcp_fd_ = INVALID_SOCK;
        rd_conn_closed_.fetch_add(1, std::memory_order_relaxed);
    }

    tcp_fd_ = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (tcp_fd_ == INVALID_SOCK) {
        LOG_ERROR_SYS("TCP socket creation failed");
        rd_conn_fails_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(sender_tcp_port_);
    if (inet_pton(AF_INET, sender_host_.c_str(), &addr.sin_addr) <= 0) {
        LOG_ERROR("inet_pton failed");
        CLOSE_SOCKET(tcp_fd_);
        tcp_fd_ = INVALID_SOCK;
        rd_conn_fails_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    if (connect(tcp_fd_, (struct sockaddr*)&addr, sizeof(addr)) != 0) {
        LOG_WARN(1000, "[RETRANS] connect failed: %s", strerror(errno));   // [CONN-SPAM] 1s 节流
        CLOSE_SOCKET(tcp_fd_);
        tcp_fd_ = INVALID_SOCK;
        rd_conn_fails_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    // ============================================================
    // [B-RETRANS-2] TCP_NODELAY——关闭 Nagle
    // 原委：[AUD-头] 单请求耗时 0-136ms 大方差，40/80/120ms
    // 附近的采样符合 Nagle×delayed-ACK 40ms 量子化指纹。
    // 请求-响应式单连接是 Nagle 最差场景 (小请求等 ACK) 。
    // 原理：NODELAY 让 REQ 立即上路、响应尾包不被扣留——
    // 纯延迟修复，吞吐无损 (TCP 写侧本以大包为主) 。
    // 失败非致命：只影响延迟不影响正确性，不升级为错误。
    // ============================================================
    {
        int nodelay = 1;
        if (setsockopt(tcp_fd_, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay)) != 0) {
            // 保底：Nagle 残留仅增延迟，不破坏语义
        }
    }

    // [FIX-THRU-3] 与发送端 SNDBUF 对称：接收缓冲 4MB，避免对端
    // 发送窗口被接收缓冲反向限死。
    int buf = 4 * 1024 * 1024;
    setsockopt(tcp_fd_, SOL_SOCKET, SO_RCVBUF, &buf, sizeof(buf));

    // 设置收发超时，避免 recv 永久阻塞
    struct timeval tv;
    tv.tv_sec  = 2;
    tv.tv_usec = 0;
    setsockopt(tcp_fd_, SOL_SOCKET, SO_RCVTIMEO,
               reinterpret_cast<const char*>(&tv), sizeof(tv));
    setsockopt(tcp_fd_, SOL_SOCKET, SO_SNDTIMEO,
               reinterpret_cast<const char*>(&tv), sizeof(tv));

    rd_conn_ok_.fetch_add(1, std::memory_order_relaxed);
    tcp_connected_.store(true);
    return true;
}

void NetReceiver::closeTcpConnection() {
    std::lock_guard<std::mutex> lk(tcp_mu_);
    if (tcp_fd_ != INVALID_SOCK) {
        CLOSE_SOCKET(tcp_fd_);
        tcp_fd_ = INVALID_SOCK;
        rd_conn_closed_.fetch_add(1, std::memory_order_relaxed);
    }
    tcp_connected_.store(false);
}

// ============================================================
// ★ P0-4: 插入区间并合并重叠/相邻项
//   合并规则：
//     - 相邻 (prev.end == begin 或 next.begin == end) 也合并
//     - 重叠合并
//   map 天然按 begin 有序，合并后同一缺口不会在队列里出现两次
// ============================================================
void NetReceiver::insertRangeLocked(uint64_t begin, uint64_t end) {
    if (begin >= end) return;

    auto it = rq_map_.lower_bound(begin);

    // 检查前驱是否与 [begin, end) 相邻或重叠
    if (it != rq_map_.begin()) {
        auto prev = std::prev(it);
        if (prev->second >= begin) {
            if (prev->first < begin) begin = prev->first;
            if (prev->second > end)  end   = prev->second;
            it = rq_map_.erase(prev);   // C++11 起返回下一个迭代器
        }
    }

    // 合并后续所有与 [begin, end) 相邻或重叠的区间
    while (it != rq_map_.end() && it->first <= end) {
        if (it->second > end) end = it->second;
        it = rq_map_.erase(it);
    }

    rq_map_[begin] = end;
}

void NetReceiver::requestRetransmitNet(uint64_t begin, uint64_t end, RetransReqSrc src) {
    if (begin >= end) return;
    if (fec_manager_) {
        uint64_t next_exp = fec_manager_->nextExpectedSeq();
        if (end <= next_exp) {
            static std::atomic<uint64_t> net_stale_drops{0};
            uint64_t c = net_stale_drops.fetch_add(1, std::memory_order_relaxed);
            if (c < 5 || c % 500 == 0) {
                LOG_DEBUG("[REQ-STALE-DROP] begin=%llu end=%llu next_exp=%llu (count=%llu)",
                    (unsigned long long)begin, (unsigned long long)end,
                    (unsigned long long)next_exp, (unsigned long long)(c + 1));
            }
            return;
        }
        // ============================================================
        // [C2] stale 半边钳制 —— [AUD-NR3] 销账
        // 原委：原实现只丢 end<=next_exp 的"整段陈旧"；begin<next_exp<end
        // 的半陈旧区间原样入队——已提交前缀被反复请求，白占响应窗口。
        // 原理：请求区间与 [next_exp, ∞) 求交。正确性无损：receivedMask
        // 去重兜底，这里纯粹是不浪费请求预算。
        // ============================================================
        if (begin < next_exp) begin = next_exp;
    }
    retrans_reqs_.fetch_add(1, std::memory_order_relaxed);
    retrans_requested_msgs_.fetch_add(end - begin, std::memory_order_relaxed);
    std::lock_guard<std::mutex> lk(rq_mu_);
    // ---- [P0-E] 高水位保护 (深度上限保留 256) ----
    //   原委：TCP 响应慢于请求产生时 rq_map_ 无限膨胀，最旧请求落到
    //   WAL floor 之下 (发送端查不到，只回 hole) ，白白占响应窗口。
    //   原理：深度超 256 时丢最旧 1/4 (begin 最小) 。丢弃的 seq 后续
    //   会被 gap 事件重新触发，是"降优先级"不是"永久丢失"。
    // ---- [P0-E]/[C3] ++dropped 修复 ----
    constexpr size_t RQ_DEPTH_CAP = 256;
    if (rq_map_.size() >= RQ_DEPTH_CAP) {
        const size_t to_drop = rq_map_.size() / 4;
        size_t dropped = 0;
        uint64_t dropped_msgs = 0;
        // [C3] 溢出方向修正：丢最旧 → 丢最新 ([AUD-NR5]/[FIX-R4] 销账) 
        // 原委：rq_map_ 按 begin 升序，begin() = 头部区域——正是 committer
        // 卡住的洞、WAL 最先过期的数据。500k 事故回放：丢掉头部区间，
        // 洞永远补不上。
        // 原理：丢最新 (end 端) ——新缺口每秒被 gap 事件重新生成，丢了便宜；
        // 头部区间保留优先得到服务。
        auto it = rq_map_.end();
        while (it != rq_map_.begin() && dropped < to_drop) {
            --it;
            dropped_msgs += (it->second - it->first);
            it = rq_map_.erase(it);
            ++dropped;   // ★ [C3-修] 上一版规格笔误漏掉此行：
                         // dropped 恒 0 → 条件永真 → 删到 map 为空，
                         // 恰好把本改造要保护的头部区间也清掉。
                         // erase 末元素返回 end()，--it 继续取新末元素，
                         // 无迭代器失效。
        }
        static std::atomic<uint64_t> rq_overflow_drops{0};
        const uint64_t c = rq_overflow_drops.fetch_add(dropped, std::memory_order_relaxed);
        if (c < 10 || c % 100 == 0) {
            LOG_WARN(1000, "[RQ-OVERFLOW] 深度超限 %zu，丢弃最新 %zu 区间 "
                "(%llu 条 seq)，累计丢弃 %llu 区间",
                RQ_DEPTH_CAP, dropped, (unsigned long long)dropped_msgs,
                (unsigned long long)(c + dropped));
        }
    }
    // [AUD-1] 请求源审计 (无宏常开：后续排查还要用) 
    aud_src_cnt_[(int)src].fetch_add(1, std::memory_order_relaxed);
    aud_src_msgs_[(int)src].fetch_add(end - begin, std::memory_order_relaxed);
    insertRangeLocked(begin, end);

    rd_rq_depth_.store(rq_map_.size(), std::memory_order_relaxed);
    rq_cv_.notify_one();
}

void NetReceiver::UDPSwiftRXLane(int idx) {
    // ★ 关键：每个线程用不同 tag。CorePlanner::acquireExclusive 按 tag 幂等，
    //   若 4 个线程都用同一个 tag 会返回同一个 core，等于没分摊。
    std::string tag = "net-receiver-udp-" + std::to_string(idx);
    int core = CorePlanner::instance().acquireExclusive(CoreRole::UDP_RECV, tag);
    if (core >= 0) pin_thread_to_core(core);
    LOG_INFO("UDPSwiftRXLane[%d] bound to core %d", idx, core);

    socket_t my_sock = udp_socks_[idx];
    auto& pipe = pipelines_[idx];

#ifdef __linux__
    // ============================================================
    // [P1-2b] 收包线程只做 recvmmsg + 入队
    //   原架构里 onBatchReceived/detectGapsInBatch 同步执行，任何
    //   抖动都会反压 recvmmsg。现在投递到 work_queue，由处理线程
    //   异步消费。
    // ============================================================
    bool should_exit = false;

    while (!should_exit && running_.load(std::memory_order_relaxed)) {
        // ---- 1. 从池取 buffer ----
        UDPLaneBatch* buf = nullptr;
        while (!pipe.free_list.pop(buf)) {
            if (!running_.load(std::memory_order_relaxed)) {
                should_exit = true;
                break;
            }
            std::this_thread::yield();
        }
        if (should_exit) break;

        // ---- 2. recvmmsg ----
        buf->prepareIovec(FECConfig::UDP_RECV_BATCH_SIZE);

        int ret = recvmmsg(my_sock, buf->msgs,
                           FECConfig::UDP_RECV_BATCH_SIZE,
                           0,
                           nullptr);
        if (ret <= 0) {
            // 失败或 0：归还 buffer
            pipe.free_list.push(buf);

            if (ret < 0) {
                if (errno == EINTR) continue;
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    std::this_thread::yield();
                    continue;
                }
                if (errno == EMSGSIZE) continue;
                LOG_ERROR_SYS("recvmmsg failed on socket[%d]", idx);
                break;
            }
            // ret == 0：重试
            continue;
        }

        udp_recv_.fetch_add(ret, std::memory_order_relaxed);
        // ---- 3. PROBE_RECORD 在这里做 ----
        //   刚 recvmmsg 完，buf 的内容在收包线程 L1 cache，
        //   读 minSeq 是零成本。放处理线程会变成 L2/L3 命中。
        PROBE_RECORD(PROBE_NET_RECV, buf->getHeader(0)->minSeq, ret);
        // ---- 4. 入队到处理线程 ----
        //   队列容量 16 > 池大小 8 → 理论上永不失败。
        //   仅在 running_==false 的退出竞态下可能失败 (此时丢弃这个 batch) 。
        BatchWork work{buf, ret};
        bool pushed = false;
        while (!pushed) {
            pushed = pipe.work_queue.push(work);
            if (!pushed) {
                if (!running_.load(std::memory_order_relaxed)) {
                    // 退出竞态：收包线程已停但队列仍满 → 丢弃此 batch
                    //  (只在进程退出时发生，数据丢失可接受) 
                    pipe.free_list.push(buf);
                    should_exit = true;
                    break;
                }
                std::this_thread::yield();
            }
        }
        // push 成功 → buffer 归处理线程管，收包线程不再碰
        // ============================================================
        // [IDLE-PARK-①] 唤醒停车中的处理线程 (协议见 UdpPipeline 注释) 。
        // ★ 序不可换：先 seq++ 再查 parked——消费者的 futex 值校验
        //   依赖"seq++ 先于 parked 判定" (无丢唤醒证明的前提) 。
        // 无人停车时成本 = 一次 fetch_add + 一次 load (~20ns/批) 。
        // ============================================================
        if (!should_exit) {
            pipe.park_seq.fetch_add(1, std::memory_order_release);
            if (pipe.parked.load(std::memory_order_acquire)) {
                futex_wake(&pipe.park_seq, 1);
            }
        }
    }
#else
    // ============================================================
    // Windows 分支：保持原样同步处理 (单播回退，性能压力小，
    //   pipeline 化收益不明显) 
    // ============================================================
    uint8_t buf[sizeof(PacketHeader) + FECConfig::SYMBOL_SIZE];
    while (running_.load(std::memory_order_relaxed)) {
        ssize_t n = recvfrom(my_sock, reinterpret_cast<char*>(buf), sizeof(buf),
                             0, NULL, NULL);
        if (n <= (ssize_t)sizeof(PacketHeader)) {
            if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
                LOG_ERROR_SYS("recvfrom failed on socket[%d]", idx);
                break;
            }
            continue;
        }

        udp_recv_.fetch_add(1, std::memory_order_relaxed);

        PacketHeader* hdr = reinterpret_cast<PacketHeader*>(buf);
        uint8_t* payload = buf + sizeof(PacketHeader);

        UDPLaneBatch local_batch;
        local_batch.count = 1;
        PacketHeader* hdr_ptr = local_batch.getHeader(0);
        *hdr_ptr = *hdr;
        const size_t effLen = static_cast<size_t>(n) - sizeof(PacketHeader);
        if (effLen > 0 && effLen <= FECConfig::SYMBOL_SIZE) {
            memcpy(local_batch.getPayload(0), payload, effLen);
        }
        local_batch.msgs[0].msg_len = static_cast<uint32_t>(n);
        fec_manager_->onBatchReceived(local_batch, 1);
        detectGapsInBatch(idx, local_batch, 1);
    }
#endif
    LOG_INFO("UDPSwiftRXLane[%d] 退出", idx);
}

// ============================================================
// [P1-2b] 处理线程：从 work_queue 消费 batch → onBatchReceived
//   + detectGapsInBatch → 归还 buffer 到池
//
//   与原架构 UDPSwiftRXLane 里同步执行的逻辑等价，只是线程分离。
//   顺序保证：每对 SPSC 队列 FIFO → gap_last_block_end_[idx] 状态
//   顺序与原架构一致 (同一 socket 的 batch 按收到顺序处理) 。
// ============================================================
void NetReceiver::udpProcessorLoop(int idx) {
    // 绑核：与收包线程用不同 tag (避免共用核) 
    // 处理也是收包关键路径，用 UDP_RECV 角色 (高优先级) 。
    // 核不足时退化为 unbound，不影响功能。
    std::string tag = "net-receiver-udp-proc-" + std::to_string(idx);
    int core = CorePlanner::instance().acquireExclusive(CoreRole::UDP_RECV, tag);
    if (core >= 0) pin_thread_to_core(core);
    LOG_INFO("udpProcessorLoop[%d] bound to core %d", idx, core);
    auto& pipe = pipelines_[idx];
    // ============================================================
    // [IDLE-PARK-①] 队列空：自旋 → 停车 (futex) 
    // 原委：原实现队列空即 yield 自旋。空闲期 (启动等待 sender、
    // sender 退出后) proc×8 各烧 ~97% = 空烧 ~8 核；风暴期收包线程
    // 96% 时 proc 饿死 (4-5%) 却仍在自旋，与同物理核 SMT 兄弟的
    // rx-udp 抢流水线 (RX 域 8-15/24-31 按 SMT 配对) ，排水余量被吃。
    // 原理：先自旋 PARK_AFTER_SPINS 轮 (覆盖批间 µs 级间隙——热路径
    // 队列几乎不空，零开销) ，仍空则停车：
    //   parked=true → 读 park_seq → 再试 pop (堵住"读序号后 push
    //   已到"的窗口) → futex_wait(park_seq)
    //   唤醒来自 UDPSwiftRXLane push 后的 futex_wake，或 stop() 全唤醒。
    // 无丢唤醒证明：生产者序 [push→seq++→查 parked]；消费者序
    // [parked=true→读 seq→pop→wait]。生产者看到 parked=false 只可能
    // 其 seq++ 早于消费者读 seq → 消费者读到的必是新值 → pop 成功
    // 或 futex_wait 立即 EAGAIN (值不等) → 必不挂死。
    // 延迟账：批 256 @78k 包/s/线程 ≈ 3.3ms/批；停车唤醒 ≤50µs，
    // 占比 ~1.5%，远小于 e2e p50 预算；热路径 (队列非空) 不停车。
    // 退出：pop 失败且 processor_running_==false → 退出 (先 drain
    // 队列剩余，与原契约一致) ；stop() 全唤醒保证 join 不挂。
    // ============================================================
    constexpr int PARK_AFTER_SPINS = 64;
    int idle_spins = 0;
    while (true) {
        BatchWork work;
        if (!pipe.work_queue.pop(work)) {
            if (!processor_running_.load(std::memory_order_relaxed)) {
                // 收包线程已停 + 队列空 → 退出
                break;
            }
            if (idle_spins < PARK_AFTER_SPINS) {
                ++idle_spins;
                std::this_thread::yield();
                continue;
            }
            // ---- 停车 ----
            pipe.parked.store(true, std::memory_order_release);
            const uint32_t cur = pipe.park_seq.load(std::memory_order_acquire);
            if (pipe.work_queue.pop(work)) {
                // 二次检查命中 (读序号后 push 已到) 
                pipe.parked.store(false, std::memory_order_release);
                idle_spins = 0;
            } else {
                futex_wait(&pipe.park_seq, cur);
                // 返回 = 被 wake / 值不等 EAGAIN / EINTR，统一回循环重检
                pipe.parked.store(false, std::memory_order_release);
                idle_spins = 0;
                continue;
            }
        } else {
            idle_spins = 0;
        }
        // ---- 处理 batch (与原 UDPSwiftRXLane 里同步执行的部分一致)  ----
        if (work.count > 0) {
            fec_manager_->onBatchReceived(*work.buf, work.count);
            detectGapsInBatch(idx, *work.buf, work.count);
        }
        // ---- 归还 buffer 到池 ----
        // free_list 容量 16 > 池大小 8 → 理论永不失败
        while (!pipe.free_list.push(work.buf)) {
            std::this_thread::yield();
        }
    }
    LOG_INFO("udpProcessorLoop[%d] 退出", idx);
}

void NetReceiver::retransmitWorker() {
    while (retransmit_running_.load(std::memory_order_relaxed)) {
        // [GAP-TRACKER] 泵：消费缺口事件 → requestRetransmitNet。
        // 复用本线程 1ms 轮询节奏，不新增线程；事件消费与请求汇入同线程，
        // rq_map_ 的 insertRangeLocked 区间合并会自动归并本泵与
        // committer (F5-3 兜底) 产出的重叠区间，下游零感知。
        gapPump();   // 内部 requestRetransmitNet 走默认 src=GAP
        auto requests = fec_manager_->collectRetransmitRequests();
        for (const auto& req : requests) {
            // [AUD-1] committer F5-3 兜底 + checkTimeouts 重试，统一标 COMMITTER
            requestRetransmitNet(req.begin, req.end, RetransReqSrc::COMMITTER);
        }
        // [AUD-1/AUD-2] 每秒汇总 (你已应用的部分原样保留) 
        const uint64_t now_aud = audNowMs();   // 原来写的 nowMs() 不存在
        if (now_aud - aud_last_ms_ >= 1000) {
            aud_last_ms_ = now_aud;
            uint64_t gc = aud_src_cnt_[0].exchange(0, std::memory_order_relaxed);
            uint64_t gm = aud_src_msgs_[0].exchange(0, std::memory_order_relaxed);
            uint64_t cc = aud_src_cnt_[1].exchange(0, std::memory_order_relaxed);
            uint64_t cm = aud_src_msgs_[1].exchange(0, std::memory_order_relaxed);
            uint64_t rc = aud_src_cnt_[2].exchange(0, std::memory_order_relaxed);
            uint64_t rm = aud_src_msgs_[2].exchange(0, std::memory_order_relaxed);
            uint64_t out = aud_req_out_.exchange(0, std::memory_order_relaxed);
            uint64_t ge = aud_gap_evt_.exchange(0, std::memory_order_relaxed);
            uint64_t gm2 = aud_gap_evt_msgs_.exchange(0, std::memory_order_relaxed);
            uint64_t tail = aud_gap_tail_.exchange(0, std::memory_order_relaxed);
            uint64_t w1 = aud_gap_w1_.exchange(0), w32 = aud_gap_w32_.exchange(0),
                     w128 = aud_gap_w128_.exchange(0), wbig = aud_gap_wbig_.exchange(0);
            const uint64_t gcancel = aud_gap_cancel_.exchange(0);
            if (gc + cc + rc + ge + out + gcancel > 0) {
                LOG_INFO("[AUD-源] 插入: gap %llu次/%llu条 committer %llu/%llu 回队 %llu/%llu | 实发REQ %llu",
                         (unsigned long long)gc, (unsigned long long)gm,
                         (unsigned long long)cc, (unsigned long long)cm,
                         (unsigned long long)rc, (unsigned long long)rm,
                         (unsigned long long)out);
                LOG_INFO("[AUD-gap] 事件 %llu次/%llu条 | 块尾对齐 %llu (%.0f%%) | 宽度 ≤4:%llu ≤32:%llu ≤128:%llu >128:%llu | 撤销(乱序) %llu",
                         (unsigned long long)ge, (unsigned long long)gm2,
                         (unsigned long long)tail,
                         ge ? 100.0 * tail / ge : 0.0,
                         (unsigned long long)w1, (unsigned long long)w32,
                         (unsigned long long)w128, (unsigned long long)wbig,
                         (unsigned long long)gcancel);
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

void NetReceiver::retransmitSenderLoop() {
    // ============================================================
    // [P0-F] 绑核
    //   原委：原 retransmitSenderLoop 未绑核，与 Publisher / NetSender
    //   共享物理核。重传压力大时 (丢包场景) 与发送端主干路径互相拖累。
    //   原理：CorePlanner::acquireExclusive 按 tag 幂等，新 tag
    //   "net-receiver-tcp-retrans" 分到独立核。核不足返回 -1，
    //   退化为不绑，不影响功能正确性。
    // ============================================================
    {
        std::string tag = "net-receiver-tcp-retrans";
        int core = CorePlanner::instance().acquireExclusive(
            CoreRole::SENDER, tag);
        if (core >= 0) {
            pin_thread_to_core(core);
            LOG_INFO("[RETRANS] 线程绑核 %d", core);
        } else {
            LOG_WARN("[RETRANS] 未绑核 (核不足) ");
        }
    }
    // ============================================================
    // [PROTO-RANGES] 请求区间数上限：手拍 16 退役，引用 NetMessage.h 单点真源
    // 原委：与 NetSender::RETRANS_MAX_RANGES 原是两侧各自手拍的隐式耦合
    // (range_count > 发送端上限 → 发送端判 malformed 断连) ，与
    // [B-RETRANS-4] 同病。线路协议常量归 NetMessage.h 所有。
    // ★ 改 RETRANS_PROTO_MAX_RANGES 一处，两侧自动一致。
    // ============================================================
    static constexpr int MAX_RANGES = RETRANS_PROTO_MAX_RANGES;
    // ============================================================
    // [B-RETRANS-1→4] 单次请求切片上限：手拍 3072/8192 退役，改为派生
    // 原委：切片与发送端响应上限 (TCP_RETRANS_RESP_MAX) 必须满足
    // "一次请求 ≈ 一次完整响应"，手拍值在 RESP_MAX 变动时静默失配
    //  (截断+resume 空转，[C1] 当年消灭的病) 。
    // 原理：RETRANS_REQ_SLICE_CAP 由 RESP_MAX 单点派生
    //  (定义与原委注释见 NetMessage.h 的 [B-RETRANS-4]) ——
    // ★ 改 RESP_MAX 一处，本值与 RESP_BUF_SIZE 全部自动跟随，
    //   本文件零改动。
    // 历史原委 (3072 时代) ：修复带宽 ≈ 13-20 REQ/s × 3072
    // ≈ 6 万条/s，只有缺口速率的 ~30%；pm 积压 21 万块即其投影。
    // ============================================================
    constexpr uint64_t REQ_SLICE_CAP = RETRANS_REQ_SLICE_CAP;
    LOG_INFO("[RETRANS] 切片上限 REQ_SLICE_CAP=%llu (由 TCP_RETRANS_RESP_MAX=%zu 派生) ",
             (unsigned long long)REQ_SLICE_CAP, TCP_RETRANS_RESP_MAX);

    int epoll_fd = ::epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd < 0) {
        LOG_ERROR_SYS("[RETRANS] epoll_create1 failed");
        return;
    }

    int registered_fd = -1;
    // ============================================================
    // [P0-F] 响应读缓冲 (复用，整个线程生命周期一份) 
    // 原代码 recv(MSG_WAITALL) 逐条读：1MB 响应 ≈ 3900 items →
    // ~7800 次 syscall，响应处理时间几十 ms，超过 FEC 块生命线上限。
    // 这里用 1MB + 64KB 的累积 buffer，状态机从 buffer 里切帧，
    // syscall 数降到 1~2 次 (每次 recv 尽可能多读) 。
    // 容量 = TCP_RETRANS_RESP_MAX + 64KB (随 RESP_MAX 派生，当前 4MB+64KB) 。
    // ============================================================
    constexpr size_t RESP_BUF_SIZE = TCP_RETRANS_RESP_MAX + 64 * 1024;
    std::vector<uint8_t> resp_buf(RESP_BUF_SIZE);
    // ============================================================
    // [P0-F] 批量注入累积器
    //
    //   原代码每条 item 调一次 injectRetransmittedPacket，
    //   每次抢 shard.mutex (1MB 响应 = 3900 次锁竞争) 。
    //   攒 64 条 (或响应结束 / buffer compact 前) 一次调
    //   injectRetransmittedPacketBatch (改动 3) 。
    //
    //   payload 指针直接指向 resp_buf 中的位置，零拷贝。
    //   在 memmove / recv 之前必须 flush，避免指针失效。
    // ============================================================
    constexpr size_t INJECT_BATCH = 64;
    std::vector<RetransInjectItem> inject_batch;
    inject_batch.reserve(INJECT_BATCH);

    struct epoll_event events[1];

    while (retransmit_sender_running_.load(std::memory_order_relaxed)) {
        // ============================================================
        // [HB-STALE] 每轮先排空管道里的心跳帧
        // 原委：心跳只在下一次请求的解析循环里被消费 (ST_DISPATCH) ，发送端每 500ms
        // 一帧全堆在 TCP 流里；500k 实测退出时 floor 陈旧 26s、sender_wm 陈旧 5s (连接
        // 全程存活) 。后果：F5-2 的 WAL 边界依据滞后、tail_confirmed 不可信。
        // 原理：两请求之间流里只可能是整帧心跳 (响应已消费完；aborted 时连接已关闭) 。
        // MSG_PEEK 看够一帧且类型为心跳才消费——绝不部分读，防流错位；非心跳字节留给
        // 下一次请求的解析循环。只有 retsnd 线程碰 tcp_fd_。
        // ============================================================
        if (tcp_connected_.load(std::memory_order_relaxed) && tcp_fd_ != INVALID_SOCK) {
            uint8_t hbbuf[sizeof(TCPHeartbeat)];
            for (int guard = 0; guard < 64; ++guard) {
                ssize_t p = ::recv(tcp_fd_, hbbuf, sizeof(hbbuf), MSG_PEEK | MSG_DONTWAIT);
                if (p < (ssize_t)sizeof(TCPHeartbeat) || hbbuf[0] != TCP_HEARTBEAT) break;
                ssize_t c = ::recv(tcp_fd_, hbbuf, sizeof(hbbuf), MSG_DONTWAIT);
                if (c != (ssize_t)sizeof(TCPHeartbeat)) break;
                TCPHeartbeat hb; std::memcpy(&hb, hbbuf, sizeof(hb));
                fec_manager_->updateSenderWatermark(hb.max_sent_seq);
                fec_manager_->updateMinAvailableSeq(hb.min_available_seq);
            }
        }
        // ---------- 1. 抓区间 ----------
        // ============================================================
        // [C1] 出口切片 + 头块优先 —— [AUD-NR6] 正式修复
        // 原委：原实现按 map 条目整段取走：insertRangeLocked 合并出的
        // 巨区间 (300k 实测 REQ total_count=210,536/ranges=1) 原样上路，
        // 响应被 1MB(≈3925 条) 截断后 resume 回队，同一巨区间反复
        // "请求-截断-回队"：resume 推到 14.7M、发送端压制 72 条/s、
        // rx-retwk 92% CPU 烧在巨区间上，而 99.9% 的数据早已在 ring 里。
        // 原理：① 单次请求 total_count ≤ REQ_SLICE_CAP——一次请求 ≈
        // 一次完整响应，resume 空转消失；② 头块优先：先取覆盖 head_exp
        // 的区间并钳到 head_exp——committer 卡住的洞第一轮响应就补上，
        // F5-3 每秒重发的头部区间立刻得到服务；③ 跨界区间切两段，
        // 后半段回队复用合并。迭代器纪律：先 erase 再 insert——
        // insertRangeLocked 的 prev 合并分支会把 remainder 并回原区间。
        // ============================================================
        std::vector<ReqRange> batch;
        batch.reserve(MAX_RANGES);
        const uint64_t head_exp = fec_manager_->nextExpectedSeq();
        {
            std::lock_guard<std::mutex> lk(rq_mu_);
            uint64_t budget = REQ_SLICE_CAP;
            // ---- ① 头块优先：upper_bound(head_exp) 的前驱是唯一可能
            //      覆盖 head_exp 的区间 (begin <= head_exp < end) ----
            auto ub = rq_map_.upper_bound(head_exp);
            if (ub != rq_map_.begin()) {
                auto cand = std::prev(ub);
                if (cand->second > head_exp) {
                    const uint64_t b = head_exp;              // 钳到头 (不请求已提交前缀) 
                    const uint64_t e = std::min(cand->second, b + budget);
                    const uint64_t rest_end = cand->second;  // erase 前保存
                    rq_map_.erase(cand);
                    batch.push_back({b, e});

                    // [AUD-5] 头请求时效链起点
                    aud_head_.begin = b;
                    aud_head_.send_us = std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now().time_since_epoch()).count();
                    aud_head_.active = true;

                    budget -= (e - b);
                    if (e < rest_end) {
                        insertRangeLocked(e, rest_end);      // 后半段回队 (merge 复用) 
                    }
                }
            }
            // ---- ② 其余按 begin 升序补位，预算耗尽即停 ----
            // 切剩的后半段至多一个 (预算恰在此耗尽即停) ，延迟到循环外
            // 插回——避免 insertRangeLocked 合并相邻条目使迭代器失效。
            uint64_t rem_begin = 0, rem_end = 0;
            bool has_rem = false;
            auto it = rq_map_.begin();
            while ((int)batch.size() < MAX_RANGES && budget > 0 && it != rq_map_.end()) {
                const uint64_t b = it->first;
                const uint64_t e = it->second;
                it = rq_map_.erase(it);
                if (e - b > budget) {
                    const uint64_t cut = b + budget;
                    batch.push_back({b, cut});
                    rem_begin = cut; rem_end = e; has_rem = true;
                    budget = 0;
                } else {
                    batch.push_back({b, e});
                    budget -= (e - b);
                }
            }
            if (has_rem) insertRangeLocked(rem_begin, rem_end);

            rd_rq_depth_.store(rq_map_.size(), std::memory_order_relaxed);
        }

        // ---------- 2. 过滤过期 + WAL floor 裁剪 ----------
        uint64_t next_exp = fec_manager_->nextExpectedSeq();
        const uint64_t wal_floor = fec_manager_->minAvailableSeq();
        std::vector<ReqRange> fresh;
        fresh.reserve(batch.size());
        for (auto& r : batch) {
            if (r.end <= next_exp) continue;
            if (r.begin < wal_floor) {
                r.begin = wal_floor;
                if (r.begin >= r.end) continue;
            }
            fresh.push_back(r);
        }

        if (fresh.empty()) {
            // ============================================================
            // [IDLE-PARK-②] 无可发请求：紧自旋 → 条件变量等待
            // 原委：原实现 fresh 为空即 continue，循环体"锁→取区间→
            // 解锁→过滤"空转——rx-retsnd 空闲期 95-97% CPU 实锤
            // (启动期 sender 未起 / sender 退出后 / 无缺口期) 。
            // 原理：复用 rq_cv_——requestRetransmitNet 入队时 notify_one，
            // 此前无人等待，机制一直是半成品。wait_for 带谓词：
            //   - 谓词 rq_map_ 非空 → 新请求即醒，取批零延迟；
            //   - 100ms 超时兜底 → 覆盖错过 notify / 全部 stale 过滤 /
            //     停机 join，与原 CONNECT_FAIL 的 100ms 节奏同量级；
            //   - 醒后仍过 next_exp/floor 过滤，语义不变。
            // 停机：stop() 置 retransmit_sender_running_=false 后
            // notify_all (修改 4b) → 立即醒、见标志退出。
            // ============================================================
            std::unique_lock<std::mutex> lk(rq_mu_);
            rq_cv_.wait_for(lk, std::chrono::milliseconds(100),
                            [this] { return !rq_map_.empty(); });
            continue;
        }
        // ---------- 3. 诊断记录 ----------
        auto req_start = std::chrono::steady_clock::now();
        rd_req_started_.fetch_add(1, std::memory_order_relaxed);
        rd_cur_begin_.store(fresh.front().begin, std::memory_order_relaxed);
        rd_cur_end_.store(fresh.back().end, std::memory_order_relaxed);
        rd_cur_got_.store(0, std::memory_order_relaxed);
        rd_cur_start_us_.store(
            std::chrono::duration_cast<std::chrono::microseconds>(
                req_start.time_since_epoch()).count(),
            std::memory_order_relaxed);

        LOG_WARN(500, "[RETRANS] REQ_BEGIN ranges=%zu total_count=%llu",
                 fresh.size(),
                 ([&]{ uint64_t s = 0;
                       for (auto& r : fresh) s += (r.end - r.begin);
                       return s; })());

        // ---------- 4. 连接 ----------
        if (!ensureTcpConnection()) {
            LOG_WARN(1000, "[RETRANS] CONNECT_FAIL ranges=%zu (requeue)",
                     fresh.size());
            {
                std::lock_guard<std::mutex> lk(rq_mu_);
                for (const auto& r : fresh) {
                    insertRangeLocked(r.begin, r.end);
                }
                // [AUD-1] 回队计入 REQUEUE 源 (整批 fresh 全放回：
                // 段数=fresh.size()，条数=各段宽度之和——就地算，无占位符) 
                {
                    uint64_t rq_cnt = 0, rq_msgs = 0;
                    for (const auto& r : fresh) { ++rq_cnt; rq_msgs += (r.end - r.begin); }
                    aud_src_cnt_[2].fetch_add(rq_cnt, std::memory_order_relaxed);
                    aud_src_msgs_[2].fetch_add(rq_msgs, std::memory_order_relaxed);
                }
                rd_rq_depth_.store(rq_map_.size(), std::memory_order_relaxed);
            }
            rd_req_timed_out_.fetch_add(1, std::memory_order_relaxed);
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }

        // ---------- 5. epoll 注册 ----------
        if (registered_fd != tcp_fd_) {
            if (registered_fd >= 0) registered_fd = -1;
            struct epoll_event ev;
            ev.events = EPOLLIN;
            ev.data.fd = tcp_fd_;
            if (::epoll_ctl(epoll_fd, EPOLL_CTL_ADD, tcp_fd_, &ev) < 0 &&
                errno != EEXIST) {
                LOG_WARN_SYS("[RETRANS] epoll_ctl ADD failed");
                closeTcpConnection();
                registered_fd = -1;
                std::lock_guard<std::mutex> lk(rq_mu_);
                for (const auto& r : fresh) {
                    insertRangeLocked(r.begin, r.end);
                }
                // [AUD-1] 回队计入 REQUEUE 源 (整批 fresh 全放回：
                // 段数=fresh.size()，条数=各段宽度之和——就地算，无占位符) 
                {
                    uint64_t rq_cnt = 0, rq_msgs = 0;
                    for (const auto& r : fresh) { ++rq_cnt; rq_msgs += (r.end - r.begin); }
                    aud_src_cnt_[2].fetch_add(rq_cnt, std::memory_order_relaxed);
                    aud_src_msgs_[2].fetch_add(rq_msgs, std::memory_order_relaxed);
                }
                rd_rq_depth_.store(rq_map_.size(), std::memory_order_relaxed);

                rd_req_timed_out_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
            registered_fd = tcp_fd_;
        }

        // ---------- 6. 发送请求 ----------
        TCPRetransmitReqHeader req_hdr{};
        req_hdr.type = TCP_RETRANSMIT_REQ_MULTI;
        req_hdr.range_count = (uint16_t)fresh.size();
        req_hdr.reserved = 0;
        req_hdr.skipped_msgs_delta = fec_manager_->consumeSkipDelta();
        req_hdr.last_skip_min = fec_manager_->lastSkipMin();
        req_hdr.last_skip_max = fec_manager_->lastSkipMax();

        std::vector<TCPRetransmitRange> wire_ranges(fresh.size());
        for (size_t i = 0; i < fresh.size(); ++i) {
            wire_ranges[i].begin = fresh[i].begin;
            wire_ranges[i].end   = fresh[i].end;
        }

        struct iovec iov[2];
        iov[0].iov_base = &req_hdr;
        iov[0].iov_len  = sizeof(req_hdr);
        iov[1].iov_base = wire_ranges.data();
        iov[1].iov_len  = wire_ranges.size() * sizeof(TCPRetransmitRange);

        ssize_t w = ::writev(tcp_fd_, iov, 2);
        if (w != (ssize_t)(sizeof(req_hdr) +
                            wire_ranges.size() * sizeof(TCPRetransmitRange))) {
            LOG_WARN(1000, "[RETRANS] SEND_REQ_FAIL ranges=%zu", fresh.size());
            closeTcpConnection();
            registered_fd = -1;
            std::lock_guard<std::mutex> lk(rq_mu_);
            for (const auto& r : fresh) {
                insertRangeLocked(r.begin, r.end);
            }
            // [AUD-1] 回队计入 REQUEUE 源 (整批 fresh 全放回：
            // 段数=fresh.size()，条数=各段宽度之和——就地算，无占位符) 
            {
                uint64_t rq_cnt = 0, rq_msgs = 0;
                for (const auto& r : fresh) { ++rq_cnt; rq_msgs += (r.end - r.begin); }
                aud_src_cnt_[2].fetch_add(rq_cnt, std::memory_order_relaxed);
                aud_src_msgs_[2].fetch_add(rq_msgs, std::memory_order_relaxed);
            }
            rd_rq_depth_.store(rq_map_.size(), std::memory_order_relaxed);

            rd_req_timed_out_.fetch_add(1, std::memory_order_relaxed);
            continue;
        }

        aud_req_out_.fetch_add(1, std::memory_order_relaxed);   // [AUD-1] 实发计数

        const uint64_t total_end = fresh.back().end;
        (void)total_end;   // 保留语义对照；实际回队按 fresh 逐段计算

        // ============================================================
        // 7. 流式解析响应 (核心改动) 
        //
        //   状态机 (每收到任意长度字节都可推进，不依赖完整帧) ：
        //     ST_DISPATCH      → 首字节判断心跳/响应头
        //     ST_HEARTBEAT     → 读心跳体 → 回到 DISPATCH
        //     ST_RESP_HDR      → 读响应头 → 进入 ITEM_HDR / HOLES / 完成
        //     ST_ITEM_HDR      → 读 item 头 → 有 payload 则进 PAYLOAD，否则直接入 batch
        //     ST_ITEM_PAYLOAD  → 读 payload → 入 batch
        //     ST_HOLES         → 读 hole 列表 → 完成
        //
        //   关键不变量：
        //     ① payload 指针指向 resp_buf 中的位置 (零拷贝) 。任何
        //        memmove/recv 之前必须 flush inject_batch，否则指针悬空。
        //     ② 心跳不会插入响应帧中间 (发送端协议约定) 。ST_DISPATCH
        //        只在响应完成 / 心跳处理后进入——原代码同语义。
        //     ③ aborted 时放弃所有未消费的字节；下一轮外层循环 filled
        //        重新从 0 开始 (局部变量) ，buffer 自动清空。
        // ============================================================
        enum ParseState {
            ST_DISPATCH = 0,
            ST_HEARTBEAT,
            ST_RESP_HDR,
            ST_ITEM_HDR,
            ST_ITEM_PAYLOAD,
            ST_HOLES,
        };

        ParseState state = ST_DISPATCH;
        size_t filled = 0;      // resp_buf 中已收到的有效字节数
        size_t consumed = 0;    // 已消费偏移 (consume 后要 compact) 

        uint64_t got = 0;
        uint64_t resume_seq = 0;
        TCPRetransmitBatchHeader resp_hdr{};
        uint32_t items_remaining = 0;
        uint32_t holes_remaining = 0;
        uint64_t cur_item_seq = 0;
        uint32_t cur_item_len = 0;
        uint8_t  cur_item_fragstate = 0;

        bool aborted = false;
        bool parse_done = false;
        // ============================================================
        // [RET-STALL] 响应进度时钟：最后一次"有字节到达"的时刻
        // 原委：7c 的 epoll 500ms 超时后 continue 永不 abort——对端冻结
        // (半开连接/SIGSTOP/WAL 卡死) 时 retsnd 永挂，全部重传停摆；
        // SO_RCVTIMEO 只约束 recv() 本身，epoll 不返回就永不 recv。
        // 原理：从请求发出起算，任何 recv>0 刷新；超过 RESP_STALL_US
        // 无字节 → 判死：abort + 整批回队 (既有 aborted 语义) 。
        // 口径用"字节"而非"条目"：发送端 worker 单线程按"收请求→
        // 构造→发送"串行，响应流式发送中不夹心跳，半开/冻结的表现
        // 就是字节断流；令牌桶 RETRY 最长 1s (bw_retry 上限) ，
        // 5s 阈值留足余量。rd_recv_timeouts_ 自此为活计数器。
        // ============================================================
        uint64_t last_progress_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
        constexpr uint64_t RESP_STALL_US = 5 * 1000 * 1000ULL;
        // ============================================================
        // [AUD-头-分段] 三段计时：首字节 / 消费(解析+注入) / 其中注入
        // 原委：[AUD-头] 17µs/条 是端到端口径，无法归因——WAL 批读已把
        // 读路径清零 (DIAG-LOC chunks=0) 而比值不动，瓶颈在构造/传输/
        // 解析注入三者之间未分。原理：
        //   first_byte_us  首次 recv>0 的时刻 → 首字节 = 它 − send_us
        //                   (含发送端 worker 唤醒 + 构造 + TCP 起步) 
        //   consume_us      7a 内层消费循环墙钟累计 (解析 + 注入) 
        //   inject_us       其中 injectRetransmittedPacketBatch 的墙钟累计
        //   recv_calls      recv 次数 (分片数：判断 syscall/调度开销) 
        // 余项 = 耗时 − 首字节 − 消费 ≈ epoll/recv/compact/调度 (SMT 半核) 
        // 成本：每注入批 2 次、每消费轮 2 次、每 recv 2 次 chrono，可忽略。
        // ============================================================
        uint64_t first_byte_us = 0;
        uint64_t inject_us = 0;
        uint64_t consume_us = 0;
        uint32_t recv_calls = 0;
        auto flush_inject = [&](bool force) {
            if (inject_batch.empty()) return;
            if (!force && inject_batch.size() < INJECT_BATCH) return;
            const auto t0 = std::chrono::steady_clock::now();
            fec_manager_->injectRetransmittedPacketBatch(inject_batch);
            inject_us += static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0).count());
            inject_batch.clear();
        };

        while (!parse_done && !aborted) {
            // ---------- 7a. 从 buffer 消费 ----------
            bool need_more = false;
            const auto consume_t0 = std::chrono::steady_clock::now();   // [AUD-头-分段]
            while (consumed < filled && !aborted && !parse_done && !need_more) {
                const size_t avail = filled - consumed;
                const uint8_t* p = resp_buf.data() + consumed;

                switch (state) {
                case ST_DISPATCH: {
                    if (avail < 1) { need_more = true; break; }
                    state = (p[0] == TCP_HEARTBEAT) ? ST_HEARTBEAT
                                                     : ST_RESP_HDR;
                    break;
                }
                case ST_HEARTBEAT: {
                    if (avail < sizeof(TCPHeartbeat)) {
                        need_more = true; break;
                    }
                    TCPHeartbeat hb;
                    std::memcpy(&hb, p, sizeof(hb));
                    consumed += sizeof(hb);
                    fec_manager_->updateSenderWatermark(hb.max_sent_seq);
                    fec_manager_->updateMinAvailableSeq(hb.min_available_seq);
                    state = ST_DISPATCH;
                    break;
                }
                case ST_RESP_HDR: {
                    if (avail < sizeof(TCPRetransmitBatchHeader)) {
                        need_more = true; break;
                    }
                    std::memcpy(&resp_hdr, p, sizeof(resp_hdr));
                    consumed += sizeof(resp_hdr);

                    if (resp_hdr.type != TCP_RETRANSMIT_BATCH) {
                        LOG_WARN(1000, "[RETRANS] RECV_BAD_TYPE type=%u",
                                 resp_hdr.type);
                        aborted = true;
                        break;
                    }
                    if (resp_hdr.count >
                            (uint32_t)(TCP_RETRANS_RESP_MAX /
                                       sizeof(TCPRetransmitBatchItem)) ||
                        resp_hdr.hole_count > RETRANS_MAX_HOLE) {
                        LOG_WARN(1000, "[RETRANS] RECV_BAD_COUNT "
                                 "count=%u holes=%u (cap=%u)",
                                 resp_hdr.count, resp_hdr.hole_count,
                                 (unsigned)(TCP_RETRANS_RESP_MAX /
                                            sizeof(TCPRetransmitBatchItem)));
                        aborted = true;
                        break;
                    }

                    fec_manager_->updateSenderWatermark(resp_hdr.max_sent_seq);
                    resume_seq = resp_hdr.resume_seq;
                    items_remaining = resp_hdr.count;
                    holes_remaining = resp_hdr.hole_count;

                    if (items_remaining > 0) {
                        state = ST_ITEM_HDR;
                    } else if (holes_remaining > 0) {
                        state = ST_HOLES;
                    } else {
                        parse_done = true;
                    }
                    break;
                }
                case ST_ITEM_HDR: {
                    if (avail < sizeof(TCPRetransmitBatchItem)) {
                        need_more = true; break;
                    }
                    TCPRetransmitBatchItem item;
                    std::memcpy(&item, p, sizeof(item));
                    consumed += sizeof(item);

                    if (item.len > MAX_MSG_SIZE) {
                        LOG_WARN(1000, "[RETRANS] 超长补包 len=%u seq=%llu",
                                 item.len, (unsigned long long)item.seq);
                        aborted = true;
                        break;
                    }

                    cur_item_seq = item.seq;
                    cur_item_len = item.len;
                    cur_item_fragstate = item.fragState;

                    if (item.len > 0) {
                        state = ST_ITEM_PAYLOAD;
                    } else {
                        // [INJECT-EMPTY-ITEM] len=0 的 item 是 WAL 占位记录 (发送端从未有此数据) ：
                        // 走 hole 语义 (markEmptyIfVacant：槽位已有真数据则保留) 。原实现作为空槽
                        // writeAt 覆盖——会把 UDP 已先到的同 seq 真数据抹掉。
                        fec_manager_->onHoleSeq(item.seq);
                        ++got;
                        rd_cur_got_.store(got, std::memory_order_relaxed);
                        retrans_msgs_.fetch_add(1, std::memory_order_relaxed);

                        flush_inject(false);   // [AUD-头-分段] 满 64 条才注入

                        --items_remaining;
                        if (items_remaining > 0) {
                            state = ST_ITEM_HDR;
                        } else if (holes_remaining > 0) {
                            state = ST_HOLES;
                        } else {
                            parse_done = true;
                        }
                    }
                    break;
                }
                case ST_ITEM_PAYLOAD: {
                    if (avail < cur_item_len) {
                        need_more = true; break;
                    }
                    // 指针直接指向 buffer 数据，零拷贝
                    inject_batch.push_back({
                        cur_item_seq, p, cur_item_len, cur_item_fragstate
                    });
                    consumed += cur_item_len;

                    ++got;
                    rd_cur_got_.store(got, std::memory_order_relaxed);
                    retrans_msgs_.fetch_add(1, std::memory_order_relaxed);

                    flush_inject(false);   // [AUD-头-分段] 满 64 条才注入

                    --items_remaining;
                    if (items_remaining > 0) {
                        state = ST_ITEM_HDR;
                    } else if (holes_remaining > 0) {
                        state = ST_HOLES;
                    } else {
                        parse_done = true;
                    }
                    break;
                }
                case ST_HOLES: {
                    if (avail < sizeof(uint64_t)) {
                        need_more = true; break;
                    }
                    uint64_t hole_seq;
                    std::memcpy(&hole_seq, p, sizeof(hole_seq));
                    consumed += sizeof(hole_seq);
                    fec_manager_->onHoleSeq(hole_seq);
                    retrans_holes_.fetch_add(1, std::memory_order_relaxed);

                    --holes_remaining;
                    if (holes_remaining == 0) {
                        parse_done = true;
                    }
                    break;
                }
                }  // switch
            }  // inner while
            consume_us += static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - consume_t0).count());   // [AUD-头-分段]

            if (parse_done || aborted) break;

            // ---------- 7b. 需要更多数据：先 flush batch，再 compact ----------
            //   关键：inject_batch 里的 payload 指针指向 resp_buf，
            //   memmove 会让它们悬空。所以必须在 memmove 前 flush。
            flush_inject(true);   // [AUD-头-分段]

            if (consumed > 0) {
                const size_t remaining = filled - consumed;
                if (remaining > 0) {
                    std::memmove(resp_buf.data(),
                                 resp_buf.data() + consumed,
                                 remaining);
                }
                filled = remaining;
                consumed = 0;
            }

            if (filled >= RESP_BUF_SIZE) {
                LOG_WARN(1000, "[RETRANS] 响应超 buffer 容量 (%zu)",
                         RESP_BUF_SIZE);
                aborted = true;
                break;
            }

            // ---------- 7c. epoll 等待 + recv ----------
            int n = ::epoll_wait(epoll_fd, events, 1, 500);
            if (n < 0) {
                if (errno == EINTR) continue;
                LOG_WARN_SYS("[RETRANS] epoll_wait failed");
                aborted = true;
                break;
            }

            if (n == 0) {
                // 500ms 超时：[RET-STALL] 无进展判定
                const uint64_t now_us = std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now().time_since_epoch()).count();
                if (now_us - last_progress_us > RESP_STALL_US) {
                    rd_recv_timeouts_.fetch_add(1, std::memory_order_relaxed);
                    LOG_WARN(1000, "[RETRANS] 响应无进展 %llu ms，中止并回队 (got=%llu filled=%zu) ",
                            (unsigned long long)((now_us - last_progress_us) / 1000),
                            (unsigned long long)got, filled);
                    aborted = true;
                    break;
                }
                continue;
            }

            ssize_t r = ::recv(tcp_fd_,
                               resp_buf.data() + filled,
                               RESP_BUF_SIZE - filled, 0);
            if (r <= 0) {
                if (r < 0 && errno == EINTR) continue;
                LOG_WARN(1000, "[RETRANS] peer closed during wait");
                aborted = true;
                break;
            }
            filled += static_cast<size_t>(r);
            // [RET-STALL] 有字节到达即刷新进度时钟；[AUD-头-分段] 首字节时刻 / recv 计数
            ++recv_calls;
            {
                const uint64_t now_us = std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now().time_since_epoch()).count();
                last_progress_us = now_us;
                if (first_byte_us == 0) first_byte_us = now_us;
            }
        }  // while (!parse_done && !aborted)

        // ---------- 7d. flush 剩余 batch ----------
        flush_inject(true);   // [AUD-头-分段]

        if (aborted) {
            closeTcpConnection();
            registered_fd = -1;
            // 注：下一轮外层循环 filled 从 0 重新开始 (局部变量) ，
            // buffer 里残存的旧字节自然丢弃，不会误当作新响应解析。
        }
        // [AUD-5] 头请求时效：响应是否及时回来、带回多少条
        if (aud_head_.active) {
            // [AUD-头-分段] 耗时拆三段：首字节 / 消费(解析+注入，含注入) / 余项
            const uint64_t now_us = std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now().time_since_epoch()).count();
            const uint64_t total_us = now_us - aud_head_.send_us;
            const uint64_t ttfb_us = (first_byte_us != 0) ? (first_byte_us - aud_head_.send_us) : 0;
            const uint64_t rest_us = (total_us > ttfb_us + consume_us) ? total_us - ttfb_us - consume_us : 0;
            LOG_INFO("[AUD-头] 头请求 begin=%llu 响应 %llu 条 耗时 %llu ms = 首字节 %llu + 消费 %llu(注入 %llu, %llu ns/条) + 余 %llu | recv %u 次 %s",
                (unsigned long long)aud_head_.begin, (unsigned long long)got,
                (unsigned long long)(total_us / 1000),
                (unsigned long long)(ttfb_us / 1000),
                (unsigned long long)(consume_us / 1000),
                (unsigned long long)(inject_us / 1000),
                (unsigned long long)(got > 0 ? inject_us * 1000 / got : 0),
                (unsigned long long)(rest_us / 1000),
                (unsigned)recv_calls,
                aborted ? " (中止) " : "");
            aud_head_.active = false;
        }
        // ============================================================
        // 8. 统一回队
        //   原代码在 6 处 abort 分支各写一遍 insertRangeLocked，
        //   唯独 epoll/recv 失败这几条路径漏了回灌——那几条路径下整批请求
        //   直接蒸发。现在收敛为一处：
        //     - aborted：整批原样回队
        //     - 正常但被截断：按 fresh 逐段与 resume_seq 求交回队
        // ============================================================
        {
            std::lock_guard<std::mutex> lk(rq_mu_);
            uint64_t rq_cnt = 0, rq_msgs = 0;   // [AUD-1] 逐段累计实际回队量
            if (aborted) {
                for (const auto& r : fresh) {
                    insertRangeLocked(r.begin, r.end);
                    ++rq_cnt;
                    rq_msgs += (r.end - r.begin);
                }
            } else {
                // [B-4] 逐段求交：fresh 不连续时，单一 [resume_seq, total_end)
                // 会把从未请求过的中间段也算进去
                // [TAIL-REQUEUE-CLAMP] 响应头 (ST_RESP_HDR) 刚刷新的 sender_wm 是新鲜的
                // 已发布上界：起点已越过上界的段只剩 hole，不再续请。流尾 2048 宽探测实测
                // 1152 条 hole → 17 次回队、18 轮往返、发送端 18 条"响应受限"。
                // 接收端只能请求它见过的 seq，正常请求不会被误裁；aborted 分支不裁 (wm 可能陈旧) 。
                const uint64_t swm_now = fec_manager_->senderWatermark();
                for (const auto& r : fresh) {
                    const uint64_t b = std::max(r.begin, resume_seq);
                    if (swm_now > 0 && b >= swm_now) continue;   // [TAIL-REQUEUE-CLAMP]
                    if (b < r.end) {
                        insertRangeLocked(b, r.end);
                        ++rq_cnt;
                        rq_msgs += (r.end - b);
                    }
                }
            }
            // [AUD-1] 回队计入 REQUEUE 源 (按实际放回的段数/条数) 
            aud_src_cnt_[2].fetch_add(rq_cnt, std::memory_order_relaxed);
            aud_src_msgs_[2].fetch_add(rq_msgs, std::memory_order_relaxed);
            rd_rq_depth_.store(rq_map_.size(), std::memory_order_relaxed);
        }
        // ============================================================
        // 9. 收尾
        // ============================================================
        auto req_end = std::chrono::steady_clock::now();
        auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            req_end - req_start).count();

        if (aborted) {
            rd_req_timed_out_.fetch_add(1, std::memory_order_relaxed);
            LOG_WARN(1000, "[RETRANS] REQ_ABORTED ranges=%zu got=%llu "
                     "elapsed=%lldms",
                     fresh.size(), (unsigned long long)got,
                     (long long)elapsed_ms);
        } else {
            rd_req_completed_.fetch_add(1, std::memory_order_relaxed);
            LOG_DEBUG(5000, "[RETRANS] REQ_DONE ranges=%zu got=%llu holes=%u "
                      "resume=%llu elapsed=%lldms",
                      fresh.size(), (unsigned long long)got,
                      resp_hdr.hole_count,
                      (unsigned long long)resume_seq,
                      (long long)elapsed_ms);
        }

        rd_cur_begin_.store(0, std::memory_order_relaxed);
        rd_cur_end_.store(0, std::memory_order_relaxed);
    }

    ::close(epoll_fd);
}

NetReceiver::RetransDiag NetReceiver::retransDiag() const {
    RetransDiag d{};
    d.conn_attempts   = rd_conn_attempts_.load(std::memory_order_relaxed);
    d.conn_fails      = rd_conn_fails_.load(std::memory_order_relaxed);
    d.conn_ok         = rd_conn_ok_.load(std::memory_order_relaxed);
    d.recv_timeouts   = rd_recv_timeouts_.load(std::memory_order_relaxed);
    d.end_received    = rd_end_received_.load(std::memory_order_relaxed);
    d.conn_closed     = rd_conn_closed_.load(std::memory_order_relaxed);
    d.req_started     = rd_req_started_.load(std::memory_order_relaxed);
    d.req_completed   = rd_req_completed_.load(std::memory_order_relaxed);
    d.req_timed_out   = rd_req_timed_out_.load(std::memory_order_relaxed);

    d.rq_depth = rd_rq_depth_.load(std::memory_order_relaxed);

    // [B-6] hole 名单条数进诊断快照，否则 retrans_holes_ 是个没人读的原子量
    d.holes    = retrans_holes_.load(std::memory_order_relaxed);

    d.cur_begin = rd_cur_begin_.load(std::memory_order_relaxed);
    d.cur_end   = rd_cur_end_.load(std::memory_order_relaxed);
    d.cur_got   = rd_cur_got_.load(std::memory_order_relaxed);

    uint64_t start_us = rd_cur_start_us_.load(std::memory_order_relaxed);
    if (start_us != 0) {
        uint64_t now_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
        d.cur_elapsed_ms = (now_us - start_us) / 1000;
    } else {
        d.cur_elapsed_ms = 0;
    }
    return d;
}