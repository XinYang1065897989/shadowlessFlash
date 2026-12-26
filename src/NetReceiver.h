// NetReceiver.h
#pragma once

#include <atomic>
#include <string>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <deque>
#include <map> 
#include <array>          // ★ 多 socket 用
#include <vector>
#include <memory>
#include <chrono>
#include "NetMessage.h"
#include "WAL.h"
#include "PlatformUtil.h"
#include "MultiTierRingBuffer.h"
#include "FECConfig.h"
#include "FECCommon.h"
#include "FECBlockManager.h"
#include "Probe.h"
#include "CorePlanner.h"
#include "Logger.h"
#include "GlobalConfig.h"
#include "LockFreeQueue.h"   // MPSCQueue（已确认：满时 push 返回 false，永不阻塞）

#if defined(_WIN32)
  #include <winsock2.h>
  #include <ws2tcpip.h>
  typedef SOCKET socket_t;
  #define INVALID_SOCK INVALID_SOCKET
  #define CLOSE_SOCKET closesocket
#else
  #include <sys/epoll.h>
  #include <arpa/inet.h>
  #include <netinet/in.h>
  #include <sys/socket.h>
  #include <sys/types.h>
  #include <sys/uio.h>
  #include <unistd.h>
  #include <errno.h>
  typedef int socket_t;
  #define INVALID_SOCK (-1)
  #define CLOSE_SOCKET ::close
#endif

// ============================================================
// NetReceiver —— UDP 接收 + FEC 解码 + TCP 补包请求
//   - udpRecvLoop:          recvmmsg 批量收包 → FECBlockManager
//   - retransmitWorker:     收集缺口 → 请求队列
//   - retransmitSenderLoop: TCP 请求 → 注入补包
// ============================================================
class NetReceiver {
public:
    // ============================================================
    // [AUD-1] 请求源标签（必须在 requestRetransmitNet 声明之前可见——
    // 参数类型查找发生在声明点，不属于"完整类上下文"，放类尾编译不过）
    // ============================================================
    enum class RetransReqSrc : int { GAP = 0, COMMITTER = 1, REQUEUE = 2 };

    NetReceiver(const std::string& multicast_group, uint16_t mcast_port,
                const std::string& sender_host, uint16_t tcp_port,
                MultiTierRingBuffer& ring);
    ~NetReceiver();

    void start();
    void stop();

    void requestRetransmitNet(uint64_t begin, 
                              uint64_t end,
                              RetransReqSrc src = RetransReqSrc::GAP);

    // ---- 统计查询 ----
    uint64_t udpReceived() const {
        return udp_recv_.load(std::memory_order_relaxed);
    }
    uint64_t udpCrcFail() const {
        return crc_fail_.load(std::memory_order_relaxed);
    }
    uint64_t udpSimDropped() const {
        return sim_dropped_.load(std::memory_order_relaxed);
    }
    uint64_t ringPublishedUdp() const {
        return fec_manager_ ? fec_manager_->getWriteCount() : 0;
    }
    uint64_t retransmitRequested() const {
        return retrans_reqs_.load(std::memory_order_relaxed);
    }
    uint64_t retransmitMsgsReceived() const {
        return retrans_msgs_.load(std::memory_order_relaxed);
    }
    uint64_t retransmitRequestedMsgs() const {
        return retrans_requested_msgs_.load(std::memory_order_relaxed);
    }

    // ---------------- 重传链路诊断快照 ----------------
    struct RetransDiag {
        uint64_t conn_attempts;
        uint64_t conn_fails;
        uint64_t conn_ok;
        uint64_t recv_timeouts;
        uint64_t end_received;
        uint64_t conn_closed;
        uint64_t req_started;
        uint64_t req_completed;
        uint64_t req_timed_out;
        size_t   rq_depth;
        uint64_t cur_begin;
        uint64_t cur_end;
        uint64_t cur_got;
        uint64_t cur_elapsed_ms;
        uint64_t recv_shorts;
        uint64_t recv_closed;
        uint64_t conn_fail_dropped;
        uint64_t holes;             // [B-6] 发送端明确上报"已出 WAL 窗口"的 seq 条数
    };
    RetransDiag retransDiag() const;

    // ---- FEC 统计 ----
    const FECStatistics& fecStats() const { return fec_manager_->getStats(); }
    fec::FECBlockManager* fecManager() { return fec_manager_.get(); }

private:
    // ---- 多组播流接收 ----
    // ★ UDP_STREAMS 个 UDP socket 各绑不同端口 (mcast_port + i)，
    //   每个 socket 一个 recvmmsg 线程，各自独立接收队列。
    //   发送端按 blockId % NUM_SENDERS 分流，同一 FEC 块整体走同一流，
    //   接收端天然按流分开，无需 IP_MULTICAST_ALL / REUSEPORT。
    static constexpr int NUM_UDP_SOCKS = UDP_STREAMS;
    std::array<socket_t, NUM_UDP_SOCKS> udp_socks_;
    std::array<std::thread, NUM_UDP_SOCKS> udp_threads_;
    // [Bug-D 修正] 检测粒度改为"本流块序列"。原委：发送端按 blockId %
    // NUM_SENDERS 分流，同一流看到的 seq 在块间跳 NUM_SENDERS×DATA_K，
    // 逐包 seq 连续性不成立——seq 粒度版每收到一个块就误报一次覆盖
    // 其他流健康块的缺口，重传请求洪水。改为块粒度：组播流内按发送序
    // 到达 ⇒ 本流上一个块之后、本块之前的本流块必缺（INV-E1 证据内建：
    // 事件上界=刚收到的块，发送端确实已发）。
    // 仅本流收包线程读写自己的槽位，无需原子。
    // 语义：该流最近一次见到的块的 end（= blockMin + DATA_K）；0=尚未见块。
    std::array<uint64_t, NUM_UDP_SOCKS> gap_last_block_end_{};

    std::atomic<uint64_t> gap_evt_dropped_{0};

    // ============================================================
    // [P1-2b] 三段 pipeline 化：收包 / 处理解耦
    //
    //   原架构：udpRecvLoop 里同步做 recvmmsg → onBatchReceived
    //          → detectGapsInBatch。FEC 处理的任何抖动（CRC 慢、
    //          shard.mutex 竞争、ring 写满）都会反压 recvmmsg，
    //          导致 kernel buffer 溢出丢包。
    //
    //   新架构：4 收包线程 + 4 处理线程，1:1 配对
    //     收包线程：recvmmsg → push work_queue（重路径只 2 步）
    //     处理线程：pop work_queue → onBatchReceived + detectGaps
    //             → 归还 buffer 到池
    //
    //   设计约束：
    //     ① 每对的 SPSC 队列 FIFO，detectGapsInBatch 的
    //        gap_last_block_end_[idx] 状态顺序与原架构一致
    //     ② 池大小 8 < 队列容量 16，work_queue 永远不会满
    //        （最多 8 个 buffer 在飞）
    //     ③ BatchBuffer 复用时旧数据留存，但 onBatchReceived
    //        只读 [0, packetCount) 范围内、msg_len 指定的长度，
    //        旧数据不影响正确性（与原架构一致）
    //     ④ PROBE_RECORD 移到收包线程（刚 recvmmsg 完，buffer
    //        在收包线程 L1 cache，读 minSeq 零成本）
    // ============================================================

    // 收包 → 处理队列元素
    struct BatchWork {
        BatchBuffer* buf;
        int count;      // recvmmsg 返回值（实际收到的包数，<= UDP_RECV_BATCH_SIZE）
    };

    // 每对 socket 的 pipeline 资源
    struct UdpPipeline {
        // work_queue: 收包线程 push，处理线程 pop（SPSC）
        SPSCQueue<BatchWork, 16> work_queue;

        // free_list: 处理线程 push（归还），收包线程 pop（取用）
        //   SPSCQueue 的语义是"单生产者单消费者"，这里处理线程 = 生产者，
        //   收包线程 = 消费者，方向正确
        SPSCQueue<BatchBuffer*, 16> free_list;

        // 池存储（预分配，避免热路径 malloc）
        //   大小 8 = 每个收包线程最多持有 1 个 + 每处理线程最多持有 1 个
        //         + 冗余 6 个覆盖突发
        std::array<std::unique_ptr<BatchBuffer>, 8> pool;

        // 处理线程（无绑核时留空）
        std::thread processor_thread;
    };

    std::array<UdpPipeline, NUM_UDP_SOCKS> pipelines_;

    // [P1-2b] 处理线程运行标志（与 running_ 分离：收包线程停后处理线程
    //   还要 drain 队列里的工作）
    std::atomic<bool> processor_running_{false};

    // [P1-2b] 处理线程主循环
    void udpProcessorLoop(int idx);

    // [GAP-TRACKER] 收包侧缺口检测（v3：minSeq/maxSeq 直读版）。
    // 原委链：v1(seq粒度) 误报洪水 → v2(块粒度) 依赖 blockIdx=minSeq/K
    // 与发送端 blockId 对齐，但发送端 blockId 是不跳号的 uint16 计数器
    // 且存在部分块（FLUSH_TIMEOUT/FLUSH_GAP/FLUSH_EOF），两者永久发散
    // → v3 放弃块号换算，直接用包头 minSeq/maxSeq：流内按发送序到达，
    // 本流下一块的 minSeq 即上一块 maxSeq+1，中间的 [lastEnd, minSeq)
    // 已发未达（INV-E1：minSeq 到包即证据）。分流由端口隔离天然保证
    // （socket idx 只收端口 mcast_port+idx 的包，NetSender.cxx routeBlock
    // 已确认方向一致），无需任何取模校验，也不依赖 K 恒定。
    // 已知代价：缺口区间含其他流健康块，连带重传由 receivedMask 去重
    // 丢弃——放大 4 倍且仅真实丢包时发生，正确性无损。
    void detectGapsInBatch(int idx, const BatchBuffer& batch, int packetCount) {
        uint64_t& lastEnd = gap_last_block_end_[idx];
        // ============================================================
        // [FIX-GAPV3.1] 正常跨块间距守卫 —— "疯狂重传"根因修复
        // 原委：v3 对 [lastEnd, bmin) 全区间产事件，但本流相邻两块之间
        // 恒隔着其余 (NUM_UDP_SOCKS-1) 个流的块——间距恒 ~96 条，
        // 每个块边界都产一个 96 条宽的假缺口。562k 块/轮 → 56 万次假事件，
        // ~24.6 万次逃过 stale 过滤 → 245,929 次区间插入、553 万条补包、
        // rx-retwk 92% CPU 的全部来源（v3 注释"仅真实丢包时发生"判断有误）。
        // 原理：正常间距 ≤ (NUM_UDP_SOCKS-1)*DATA_K——部分块只会让间距
        // 更窄（lastEnd 取实际 maxSeq+1，间距随之收缩），绝不会更宽。
        // 间距超过它 ⇔ 本流确有整块丢失。事件区间仍报 [lastEnd, bmin)：
        // 真实丢包时多请求的 ≤96 条由 receivedMask 去重，正确性无损。
        // ============================================================
        const uint64_t NORMAL_SPACING =
            static_cast<uint64_t>(NUM_UDP_SOCKS - 1) * FECConfig::DATA_K;
        for (int i = 0; i < packetCount; ++i) {
            const PacketHeader* h = batch.getHeader(i);
            if (h->version != FECConfig::PROTOCOL_VERSION) continue;
            if (h->packetIndex >= FECConfig::ACTUAL_N) continue;
            const uint64_t bmin = h->minSeq;
            const uint64_t bend = h->maxSeq + 1;   // 部分块也正确
            if (bend <= lastEnd) continue;         // 同块重复包/迟到旧块
            if (lastEnd != 0 && bmin > lastEnd + NORMAL_SPACING) {
                // [AUD-2] gap 事件形态审计（守卫过滤后的真实事件，无宏常开）
                const uint64_t w = bmin - lastEnd;
                aud_gap_evt_.fetch_add(1, std::memory_order_relaxed);
                aud_gap_evt_msgs_.fetch_add(w, std::memory_order_relaxed);
                if (bmin % 32 == 0) aud_gap_tail_.fetch_add(1, std::memory_order_relaxed);
                if (w <= 4)        aud_gap_w1_.fetch_add(1, std::memory_order_relaxed);
                else if (w <= 32)  aud_gap_w32_.fetch_add(1, std::memory_order_relaxed);
                else if (w <= 128) aud_gap_w128_.fetch_add(1, std::memory_order_relaxed);
                else               aud_gap_wbig_.fetch_add(1, std::memory_order_relaxed);
                GapEvent ev{lastEnd, bmin};
                if (!gap_event_queue_.push(ev))
                    gap_evt_dropped_.fetch_add(1, std::memory_order_relaxed);
            }
            // lastEnd==0 时（首包/中途入流）直接对齐，不回溯历史：
            // 中途入流的既往缺口归 TAIL-PROBE/F5-3 兜底
            lastEnd = bend;
        }
    }

    void udpRecvLoop(int idx);
    void retransmitWorker();
    bool ensureTcpConnection();
    void closeTcpConnection();
    void retransmitSenderLoop();

    // ---- 成员变量 ----
    std::string sender_host_;
    uint16_t sender_tcp_port_;
    MultiTierRingBuffer& ring_;

    std::atomic<bool> running_;
    std::thread retransmit_thread_;

    std::mutex rq_mu_;
    std::condition_variable rq_cv_;

    // ============================================================================
    // [GAP-TRACKER] 数据面缺口检测（INV-E1 / INV-E3 实现）
    //
    // 修改原委：
    //   1) 上轮 500k 测试 585 万条被跳过。根因：缺口在收包瞬间即可判定
    //      （组播按序发，收到 seq=S 即证明 [next_expected, S) 已发未达），
    //      但现有请求路径全部在消费者侧（committerLoop 停滞 200ms 后才触发，
    //      F5-3 还要等块走完 收包→建块→解码→commit_queue 全管线）。
    //      补洞速率被人为限流，追不上入流 → pending 积压 → ring 写穿。
    //   2) F5-7 的守卫 `cur_max+1 > expected` 在零数据时 1>0 恒成立，
    //      启动期误判 [0,1) 空洞 → connect refused 风暴（INV-E1 违例）。
    //
    // 原理：
    //   INV-E3（检测即时性）：缺口在暴露瞬间检测——收包线程逐包还原 seq
    //     （seq = minSeq + packetIndex），检出 S > expected 即产事件。
    //   INV-E1（断言合法性）：请求 [begin,end) 的上界 end 必须有"发送端已发"的
    //     证据。事件的上界本身就是刚收到的 seq——证据内建，零数据时无事件
    //     无请求，启动风暴从根上消失（取代 F5-7 的全部职责）。
    //
    // 解耦契约（对齐全链路队列解耦风格，不用回调）：
    //   - 事件方向：收包线程 --try_push--> gap_event_queue_（MPSC，满则丢+计数，
    //     任何方向零阻塞；丢事件不破坏正确性——后续事件或 F5-3 兜底仍会覆盖）；
    //   - 请求方向：gap_pump() --调用--> requestRetransmitNet()（现成接口，
    //     内建区间合并/stale过滤/失败回队重试，本组件不做任何生命周期管理）；
    //   - 无状态：不 hold RingBuffer/pending_map/committer 的任何引用，
    //     可独立实例化测试（喂事件序列，断言 requestRetransmitNet 调用序列）。
    //
    // FILLED/SKIPPED 回环确认不需要：
    //   - 重传填洞/跳过后 committer 推进 next_expected_seq_，requestRetransmitNet
    //     入口的 stale 过滤（end <= next_exp 即丢）+ retransmitSenderLoop 取批时
    //     的 floor 裁剪（[FIX-H3]）天然淘汰已失效区间，rq_map_ [F6-7] 回队
    //     机制承担全部重试节奏—— GapTracker 不需要感知"洞填好了没有"。
    // ============================================================================
    struct GapEvent {
        uint64_t begin;   // 缺口起点（收包线程当时的 per-stream expected）
        uint64_t end;     // 缺口上界（= 刚收到的 seq，即 E1 证据本身）
    };

    // [P0-D] gapPump 单次消费上限
    //   原委：队列满时全消费一次成本 >6ms，卡 retransmitWorker 1ms 轮询节拍。
    //   原理：单次消费上限 2048 事件（足以覆盖 ~50ms 的 1% 丢包产生量），
    //   剩余留到下一轮。retransmitWorker 的 collectRetransmitRequests 不会被
    //   饿死，FEC 重试节奏保持稳定。
    static constexpr size_t GAP_PUMP_MAX_PER_CALL = 2048;

    // [P0-D] 单次缺口请求的 seq 上限
    //   原委：原 2048 意味着单次 TCP 响应可达 2048 × 268B ≈ 550KB，
    //   解析 2048 条 item 的成本（即使批量注入后）约 3~5ms，超过 FEC
    //   RETRY_INTERVAL_US(50ms) 的 1/10，多个并发请求会互相拖累。
    //   原理：512 条 ≈ 137KB 响应，解析时间 <1ms，能更频繁地发新请求
    //   且不挤占其他请求的完成。合并区间机制（insertRangeLocked）会
    //   把相邻请求合并，所以多拆几次不增加总请求量。
    static constexpr uint64_t GAP_REQ_CAP = 512;

    // [GAP-TRACKER] 泵：消费事件队列 → E1 分片 → requestRetransmitNet。
    // 由 retransmitWorker 每 1ms 轮询调用（复用现有线程，不新增线程）。
    // 单消费者：只有 retransmitWorker 调用。
    void gapPump() {
        GapEvent ev;
        size_t consumed = 0;

        while (consumed < GAP_PUMP_MAX_PER_CALL && gap_event_queue_.pop(ev)) {
            ++consumed;
            const uint64_t total = ev.end - ev.begin;
            if (total == 0) continue;

            uint64_t b = ev.begin;
            while (b < ev.end) {
                const uint64_t e = std::min<uint64_t>(b + GAP_REQ_CAP, ev.end);
                requestRetransmitNet(b, e);
                b = e;
            }
        }

        if (gap_evt_dropped_.load(std::memory_order_relaxed) > 0) {
            LOG_WARN(1000, "[GAP-TRACKER] 事件队列溢出，累计丢弃 %llu 个缺口事件",
                    (unsigned long long)gap_evt_dropped_.exchange(0));
        }
    }

    // 事件队列容量：2 的幂（MPSCQueue 模板约束）。
    // 65536 = 40 包/批 × 1638 批 ≈ 单流 65ms 的最坏积压余量，远超需求；
    // 满则丢事件+计数（丢的是"最旧缺口"，下一批事件的 expected 推进
    // 会自然把被丢区间吞进新的更大缺口里，不漏报）。
    static constexpr size_t GAP_EVENT_QUEUE_CAP = 65536;

    // 事件队列（收包线程 ×4 生产 → retransmitWorker 单消费）
    MPSCQueue<GapEvent, GAP_EVENT_QUEUE_CAP> gap_event_queue_;

    struct ReqRange {
        uint64_t begin;
        uint64_t end;
    };

    // ★ P0-4: rq_ 从 deque 改成 map<begin, end>：
    //   - 入队时 O(log n) 合并重叠/相邻区间，同一缺口不会重复排队
    //   - 出队时 map 天然按 begin 有序
    //   - 区间是半开区间 [begin, end)
    std::map<uint64_t, uint64_t> rq_map_;

    // ★ P0-4: 插入并合并区间，调用者必须持有 rq_mu_
    void insertRangeLocked(uint64_t begin, uint64_t end);

    // ---- 统计 ----
    std::atomic<uint64_t> udp_recv_{0};
    std::atomic<uint64_t> crc_fail_{0};
    std::atomic<uint64_t> sim_dropped_{0};
    std::atomic<uint64_t> retrans_reqs_{0};
    std::atomic<uint64_t> retrans_msgs_{0};
    std::atomic<uint64_t> retrans_requested_msgs_{0};

    // ---- 重传链路诊断计数 ----
    std::atomic<uint64_t> rd_conn_attempts_{0};
    std::atomic<uint64_t> rd_conn_fails_{0};
    std::atomic<uint64_t> rd_conn_ok_{0};
    std::atomic<uint64_t> rd_recv_timeouts_{0};
    std::atomic<uint64_t> rd_end_received_{0};
    std::atomic<uint64_t> rd_conn_closed_{0};
    std::atomic<uint64_t> rd_req_started_{0};
    std::atomic<uint64_t> rd_req_completed_{0};
    std::atomic<uint64_t> rd_req_timed_out_{0};

    std::atomic<size_t>   rd_rq_depth_{0};

    std::atomic<uint64_t> rd_cur_begin_{0};
    std::atomic<uint64_t> rd_cur_end_{0};
    std::atomic<uint64_t> rd_cur_got_{0};
    std::atomic<uint64_t> rd_cur_start_us_{0};

    // ---- TCP 连接 ----
    socket_t tcp_fd_;
    std::mutex tcp_mu_;
    std::atomic<bool> tcp_connected_;

    // ---- FEC 模块 ----
    std::unique_ptr<fec::FECBlockManager> fec_manager_;
    std::atomic<bool> retransmit_running_{false};

    // ---- 批量接收缓冲区 ----
    std::thread retransmit_sender_thread_;
    std::atomic<bool> retransmit_sender_running_{false};
    // [F6-10] hole 计数（可选，仅用于诊断）
    std::atomic<uint64_t> retrans_holes_{0};

    // ============================================================
    // [AUD-1] 补包请求源审计
    // 原委：本轮 245,929 次区间插入 vs 真实缺口 394 条（1.4 万倍放大），
    // 必须先按来源分解才能定位。三个真实插入点：gapPump（gap 检测）、
    // collectRetransmitRequests（committer F5-3）、requeue（ABORT/连接失败/
    // 响应截断回队）。
    // ============================================================
    // [AUD-5] 头请求时效链：retsnd 线程私有
    struct { uint64_t begin = 0; uint64_t send_us = 0; bool active = false; } aud_head_;

    std::atomic<uint64_t> aud_src_cnt_[3]{{0},{0},{0}};
    std::atomic<uint64_t> aud_src_msgs_[3]{{0},{0},{0}};
    std::atomic<uint64_t> aud_req_out_{0};        // 实发 TCP REQ 数
    // [AUD-2] gap 事件形态
    std::atomic<uint64_t> aud_gap_evt_{0}, aud_gap_evt_msgs_{0}, aud_gap_tail_{0};
    std::atomic<uint64_t> aud_gap_w1_{0}, aud_gap_w32_{0}, aud_gap_w128_{0}, aud_gap_wbig_{0};

    uint64_t aud_last_ms_ = 0;
};