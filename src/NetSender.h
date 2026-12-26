// NetSender.h
#pragma once

#include <atomic>
#include <string>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <deque>
#include <vector>
#include <chrono>
#include <cstdio>
#include <array>
#include <memory>
#include "NetMessage.h"
#include "WAL.h"
#include "ZeroCopySend.h"
#include "FECConfig.h"
#include "FECCommon.h"
#include "LockFreeQueue.h"
#include "Probe.h"
#include "CorePlanner.h"
#include "ShortRS.h"
#include "PlatformUtil.h"
#include "GlobalConfig.h"
#include "MultiTierRingBuffer.h"
#include "Broker.h"
#include "DataFetcher.h"

#if defined(_WIN32)
  #include <winsock2.h>
  #include <ws2tcpip.h>
  typedef SOCKET socket_t;
  #define INVALID_SOCK INVALID_SOCKET
  #define CLOSE_SOCKET closesocket
#else
  #include <sys/epoll.h>
  #include <sys/eventfd.h>
  #include <arpa/inet.h>
  #include <netinet/in.h>
  #include <sys/socket.h>
  #include <sys/select.h>
  #include <sys/types.h>
  typedef int socket_t;
  #define INVALID_SOCK (-1)
  #define CLOSE_SOCKET ::close
#endif

// ============================================================
// SenderDataItem —— 推送给 NetSender 的数据项
// ============================================================
// [MODIFIED] P0-2: payload 从内嵌 256B 改为裸指针，消除 pushData 的 memcpy。
//
//   生命周期约定：
//     payload 指向 MultiTierRingBuffer slot 的 payload 区域（256B）。
//     从 pushData 到 processorLoop pop 的窗口内，ring 水位最多领先
//     input_queue_ 深度（8192）条 + encode/send 队列 ≈ 10k 条，
//     而 ring 容量 MAX_CAP = 1M，留有 ~100x 安全余量，slot 不会被覆盖。
//     该指针仅在 NetSender 内部传递，不跨函数返回、不跨线程长期持有。
// ============================================================
struct SenderDataItem {
    uint64_t seq;
    uint32_t len;
    const uint8_t* payload;
    uint8_t  fragState;       // [B-2] 分片状态，来自 Slot.fragState
};

// ============================================================
// NetSender —— 工作流管道化设计
//   阶段 1: processor_loop  单线程组 FEC 块
//   阶段 2: encoder_loop    N 线程并行 ShortRS 编码
//   阶段 3: sender_loop     N socket + N 线程 sendmmsg
//   旁路:   retransmit_loop TCP 补包服务
// ============================================================
class NetSender {
public:
    // [PIPE-2] 引擎配置：对外构造参数
    struct SenderConfig {
        std::string wal_path    = "sender_wal.bin";
        std::string mcast_group = "239.1.1.1";
        uint16_t    mcast_port  = 5000;
        uint16_t    tcp_port     = 6000;
    };

    explicit NetSender(const SenderConfig& cfg);
    ~NetSender();

    // [B-2] 末参默认 0（= FRAG_SINGLE）：老调用点无需改动，语义也正好正确
    void pushData(uint64_t seq, 
                  const void* data, 
                  uint32_t len,
                  uint8_t fragState = FRAG_SINGLE);

    void start();
    void stop();

    // ---- 统计查询 ----
    inline uint64_t udpSentCount() const {
        return udp_sent_.load(std::memory_order_relaxed);
    }
    inline uint64_t retransmitRequests() const {
        return retransmit_reqs_.load(std::memory_order_relaxed);
    }
    inline uint64_t retransmitMsgsSent() const {
        return retransmit_msgs_.load(std::memory_order_relaxed);
    }
    inline const FECStatistics& fecStats() const { return fec_stats_; }

    // [ADD] Step 6: 接收端上报的跳过统计
    inline uint64_t receiverSkippedMsgs() const {
        return receiver_skipped_msgs_.load(std::memory_order_relaxed);
    }
    inline uint64_t receiverSkippedLastMin() const {
        return receiver_skipped_last_min_.load(std::memory_order_relaxed);
    }
    inline uint64_t receiverSkippedLastMax() const {
        return receiver_skipped_last_max_.load(std::memory_order_relaxed);
    }

    // ---- 队列深度查询（调试用，非 const） ----
    inline size_t inputQueueSize() {
        return input_queue_.size();
    }
    inline size_t encodeQueueSize() {
        std::lock_guard<std::mutex> lk(encode_mu_);
        return encode_queue_.size();
    }
    inline size_t sendQueueSize() {
        size_t total = 0;
        for (auto& q : send_queues_) total += q->size();
        return total;
    }

    // ---------- [PIPE-2] 用户面：应用层只认识 NetSender ----------
    uint64_t publish(const void* data, uint32_t len) {   // 转发 broker
        return broker_.publish(data, len);
    }
    Broker&              broker()   { return broker_; }
    MultiTierRingBuffer& ring()     { return ring_; }
    DataFetcher&         fetcher()  { return fetcher_; }
    bool healthy() { return wal_.healthy(); }   // [WAL-1] 原 broker_.getWAL().healthy()

private:
    void startSenderThreads();   // [PIPE-2] 原 start() 函数体整体搬入
    void stopSenderThreads();    // [PIPE-2] 原 stop() 函数体整体搬入

    // ============================================================
    // 多 sender 分片配置
    // ============================================================
    static constexpr int    NUM_SENDERS = UDP_STREAMS;
    // [PIPE-2] 编码线程数。与 CorePlanner cfg.encoder_pool_size 对齐
    // （mainsender: encoder_pool_size=2）。若工程已有同名常量，替换之。
    static constexpr int    NUM_ENCODERS = 2;
    static constexpr size_t PER_SENDER_QUEUE_CAP = 512;
    static constexpr int    SND_BUF_BYTES = 64 * 1024 * 1024;   // [审计-NS1] 请求与验真同源
    // [MODIFIED] 编码队列背压高水位。
    //   encoder 跟不上时，processorLoop 在此阈值处阻塞，
    //   防止 encode_queue_ 无界增长（每 FECBlock ≈ 10.7KB，8K 块 ≈ 87MB）。
    //   阻塞向上游传导，配合 Broker::publish 的 DataFetcher 背压，
    //   最终让 Publisher 减速。
    static constexpr size_t ENCODE_QUEUE_HIGH_WATERMARK = 8192;
    static_assert((PER_SENDER_QUEUE_CAP & (PER_SENDER_QUEUE_CAP - 1)) == 0,
                  "PER_SENDER_QUEUE_CAP must be power of 2");

    // 按 blockId 分发到对应 sender
    inline int routeBlock(const FECBlock* block) const {
        return static_cast<int>(block->blockId % NUM_SENDERS);
    }

    // ---- 管道阶段 1：数据处理器（单线程） ----
    void processorLoop();
    // [MODIFIED] P1-5: input_queue_ 从 MPSC 改 SPSC。
    //   唯一生产者：DataFetcher::run（单线程）
    //   唯一消费者：NetSender::processorLoop（单线程）
    //   SPSCQueue 无 CAS，push/pop 只需 load/store，1M msg/s 下省 ~20 cycles/次。
    SPSCQueue<SenderDataItem, 8192> input_queue_;
    std::thread processor_thread_;
    std::atomic<bool> processor_running_{false};

    // ---- 管道阶段 2：编码线程池 ----
    void FECBlockEncoderLoop();
    std::mutex encode_mu_;
    std::deque<FECBlock*> encode_queue_;
    std::vector<std::thread> encoder_threads_;
    std::atomic<bool> encoder_running_{false};

    // ---- 管道阶段 3：N sender ----
    void senderLoop(int idx);
    std::vector<std::unique_ptr<MPSCQueue<FECBlock*, PER_SENDER_QUEUE_CAP>>> send_queues_;
    std::vector<std::thread> sender_threads_;
    std::atomic<bool> sender_running_{false};

    // ============================================================
    // [P1-4] 令牌桶：TCP 重传带宽限流
    //
    //   原委：故障接收端可疯狂请求，无限制下发送端 WAL pread + socket send
    //   无上限，挤占 UDP 发送和 WAL 写入的 CPU/带宽。
    //
    //   原理：
    //     - 稳态 100 MB/s、突发 20 MB
    //     - 1% 丢包 @ 1M msg/s 场景总需求 ≈ 2.7 MB/s，不会触发
    //     - 故障接收端会触发截断，通过 resume_seq 分批，靠"每次响应至少
    //       1 条 item"的保底机制避免无进展循环
    //     - 全局单桶（不是每 worker 一个桶）—— 总资源限制才对
    //
    //   [修复] 去掉全部 const：
    //     项目约定禁用 mutable。refillLocked 修改 tokens_/last_，
    //     available 调用 refillLocked，两者都不是只读操作——原本
    //     就不该声明为 const。当前使用点 buildRetransmitResponse 是
    //     非 const 成员，不需要 const 上下文。
    // ============================================================
    class TokenBucket {
    public:
        TokenBucket(double rate_bytes_per_sec, double burst_bytes);
        bool tryConsume(double n);
        void setRate(double bytes_per_sec, double burst_bytes);
        double available();
    private:
        std::mutex mu_;
        double rate_, burst_, tokens_;
        std::chrono::steady_clock::time_point last_;
        void refillLocked();
    };

    TokenBucket retrans_bw_bucket_{
        100.0 * 1024 * 1024,   // 100 MB/s 稳态
        20.0 * 1024 * 1024     // 20 MB 突发
    };

    // [P1-4] worker 绑核用：单调递增的 worker_id
    //   比 slot 分配更均匀（slot 释放后重用会导致同一核反复分配）
    std::atomic<uint32_t> next_worker_id_{0};

    // ---- 独立重传服务（acceptor + thread-per-connection） ----
    // [MODIFIED] 从"单线程阻塞 select/accept + 串行处理" 改为
    //   "epoll acceptor + 每连接一个 worker 线程"。
    //   - acceptor 单线程：epoll_wait(listen_sock, shutdown_eventfd)
    //   - worker：每连接一个，阻塞 recv，无 epoll
    //   - 连接与 worker 一一对应，生命周期绑定
    //   - worker 上限 RETRANS_MAX_WORKERS，超限直接拒绝
    static constexpr int    RETRANS_MAX_WORKERS = 256;
    // ★ P1-3: 区间上限 64 → 16，单响应 64KB → 128KB。
    //   原因：单区间最多 512 项（128KB / 266B），
    //        16 个区间 × 32 = 512，刚好覆盖。
    //   内存开销：256 worker × 128KB = 32MB（可接受）。
    //   副作用：单次请求能携带的"分散区间"更少，但区间已由
    //        NetReceiver::insertRangeLocked 合并，实际 requests 数量很小。
    static constexpr int    RETRANS_MAX_RANGES  = 16;

    void tcpAcceptorLoop();
    void tcpClientLoop(socket_t fd, int slot);
    void waitAllWorkersExit();

    // ================================================================
    // [PIPE-2] 管线内嵌：NetSender = 发送端引擎（组合根）。
    // 原委：装配知识（构造序/依赖注入/生命周期/核预留）此前泄漏给
    // MainSender（第 2 站清单⑥）；独立 SenderPipeline 文件被否——
    // 管线没有独立存在的意义，它就是 NetSender 的身体。
    // 声明序 = 构造序（编译器强制）：cores_ 预留 → ring_ → broker_
    // （构造即起 writer/wal 线程，预留必须先行）→ fetcher_。
    // 析构逆序：fetcher_ 先亡，它引用的三件都还活着。
    // ================================================================
    struct ReservedCores {
        ReservedCores() {
            CorePlanner::instance().acquirePool(
                CoreRole::ENCODER_POOL, "net-sender-encoder");
            CorePlanner::instance().acquireExclusive(
                CoreRole::DATAFETCHER, "datafetcher");
            CorePlanner::instance().acquireExclusive(
                CoreRole::PROCESSOR, "net-sender-processor");
            for (int i = 0; i < 4; ++i) {   // 4 = UDP_STREAMS
                CorePlanner::instance().acquireExclusive(
                    CoreRole::SENDER, "net-sender-sender-" + std::to_string(i));
            }
            CorePlanner::instance().acquireExclusive(
                CoreRole::WRITER, "broker-writer");
            CorePlanner::instance().acquireExclusive(
                CoreRole::WAL, "broker-wal");
            CorePlanner::instance().acquirePool(
                CoreRole::BACKGROUND_POOL, "wal-background");
        }
    };
    // ================================================================
    // [PIPE-2] 管线内嵌：NetSender = 发送端引擎（组合根）。
    // [WAL-1] WAL 一等化后声明序 = 构造序（编译器强制）：
    //   cores_ 预留 → wal_owner_（WAL 构造要用 background 池，预留先行）
    //   → ring_ → broker_(注入 wal_owner_.get()) → fetcher_ → wal_(引用绑定)
    // 析构逆序：fetcher_ → broker_（join+排水 append）→ ring_ → wal_owner_
    // （WAL 收尾 flush）——Broker 的全部 WAL 写入完成后 WAL 才析构。
    // ================================================================
    ReservedCores            cores_;      // ① 核预留
    std::unique_ptr<WAL>     wal_owner_;  // ② [WAL-1] WAL 一等成员：拥有者
    MultiTierRingBuffer      ring_;       // ③
    Broker                   broker_;     // ④ 依赖 ring_ + wal_owner_
    DataFetcher              fetcher_;   // ⑤ 依赖 ring_ / *this
    // ★ 以上五个成员放在成员列表最顶部（wal_ 等既有成员之前）
    WAL&                     wal_;       // [WAL-1] 重传读用引用，绑定 *wal_owner_

    socket_t tcp_listen_sock_;
    int      tcp_epoll_fd_;
    int      tcp_shutdown_eventfd_;
    std::thread tcp_acceptor_thread_;
    std::atomic<bool> retransmit_running_{false};

    // worker 槽位与计数：acceptor 分配，worker 退出时释放
    std::atomic<socket_t> worker_slots_[RETRANS_MAX_WORKERS];
    std::atomic<int>      worker_count_{0};
    // futex 等待地址：最后一个 worker 退出时 +1 唤醒 stop()
    std::atomic<uint32_t> stop_epoch_{0};

    std::atomic<bool>     retransmit_shutdown_{false};
    std::atomic<uint64_t> retransmit_shutdown_time_us_{0};
    std::atomic<uint64_t> retransmit_last_activity_us_{0};
    // [MODIFIED] P0-1: stop() 幂等守卫。
    //   main() 显式调用 stop() 后，~NetSender 会再调一次。
    //   第二次进入时 socket 已关闭，可能误关复用 fd。
    std::atomic<bool> stopped_{false};

    // ---- FEC 公共资源 ----
    std::unique_ptr<shortrs::ShortRS> rs_encoder_;
    std::atomic<uint16_t> fec_block_id_counter_{0};
    FECStatistics fec_stats_;

    // ---- 网络资源 ----
    std::array<socket_t, NUM_SENDERS> udp_socks_;
    // ★ 多组播流：4 个 sender 各发往不同端口 (mcast_port + i)
    //   原单地址 mcast_addr_ 改为按 sender 索引的数组
    std::array<struct sockaddr_in, NUM_SENDERS> mcast_addrs_;

    // ---- 统计 ----
    std::atomic<uint64_t> udp_sent_{0};
    std::atomic<uint64_t> retransmit_reqs_{0};
    std::atomic<uint64_t> retransmit_msgs_{0};
    // [ADD] Step 6: 接收端上报
    std::atomic<uint64_t> receiver_skipped_msgs_{0};
    std::atomic<uint64_t> receiver_skipped_last_min_{0};
    std::atomic<uint64_t> receiver_skipped_last_max_{0};
    std::atomic<uint64_t> rd_accept_count_{0};
    std::atomic<uint64_t> rd_req_count_{0};
    std::atomic<uint64_t> rd_send_fail_{0};
    std::atomic<int>      bound_sockets_{0};
    std::atomic<uint64_t> processed_count_{0};
    std::atomic<uint64_t> encoded_count_{0};

    // ---- 套接字缓冲区自检 ----
    static void checkSocketBuffers(socket_t sock, const char* tag);
    // [F6-5] 重传响应构造（含 resume_seq / hole 上报）
    bool buildRetransmitResponse(int fd,
                                 const TCPRetransmitRange* ranges,
                                 uint16_t rc,
                                 std::vector<uint8_t>& buf,
                                 size_t& used,
                                 uint64_t& resume_seq);
};