// DataFetcher.cxx
#include "DataFetcher.h"
#include "Logger.h"
#include "NetSender.h"
#include <chrono>

DataFetcher::DataFetcher(MultiTierRingBuffer& ring, 
                         NetSender& sender)
    : ring_(ring)
    , sender_(sender) {}

// [修改点6] 进度镜像到 Broker 侧；fetcher 停止/析构后该值仍有效 (冻结在最后进度) 
DataFetcher::~DataFetcher() {
    stop();
}

void DataFetcher::start() {
    if (running_.exchange(true)) return;
    thread_ = std::thread(&DataFetcher::run, this);
    LOG_INFO("DataFetcher 启动");
}

void DataFetcher::stop() {
    if (!running_.exchange(false)) return;
    if (thread_.joinable()) thread_.join();
    LOG_INFO("DataFetcher 停止");
}

// ============================================================
// DataFetcher 主循环(待更名) -> DataForwarder (更名后)
// - 短自旋捕获突发，长时间 yield 让出 CPU
// - 数据路径：Broker 提交 → ring_.writeSeq() 前进 → spin 立刻捕获
// - 发送端 broker 的消费者
// ============================================================
void DataFetcher::run() {
    int core = CorePlanner::instance().acquireExclusive(
        CoreRole::DATAFETCHER, "datafetcher");
    if (core >= 0) {
        pin_thread_to_core(core);
        LOG_INFO("DataFetcher bound to core %d", core);
    }

    LOG_INFO("DataFetcher 线程开始运行");

    uint64_t total_pushed = 0;
    // [SPSC-BATCH] 本地攒批：读环本就是成批 drain，这里把"每条一次 push"改成
    // "攒满 SENDER_PROCESSOR_BATCH 或攒批超 16µs 或 drain 见底再一次 pushDataBatch"。
    // 槽位稳定性不变式不变：items 持有环槽裸指针，领先量仍受 CONSUME_LAG_LIMIT(256k) ≪ MAX_CAP(1M) 保护；
    // 进度镜像 (read_seq_/reportRead) 仍逐步执行，背压与分层的观测粒度不变。
    SenderDataItem items[SENDER_PROCESSOR_BATCH];
    int n_items = 0;
    uint64_t batch_start_us = 0;
    auto now_us = []() { return std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count(); };
    // [HOLE-HEAL] 环覆盖占位计数 (含自愈与 WAL 未命中) 
    uint64_t total_holes_seen = 0;   
    auto flush_items = [&]() {
        if (n_items == 0) return;
        sender_.pushDataBatch(items, n_items);
        n_items = 0;
        batch_start_us = 0;
    };

    while (true) {
        // [写]水位线[只读]
        uint64_t wseq = ring_.writeSeq();
        // [读]水位线
        uint64_t rseq = read_seq_.load(std::memory_order_relaxed);

        while (rseq < wseq) {
            // ================================================================
            // [RC-2] 读游标服务：三分支决策收编到 ring ([F3-2] 语义的
            // 唯一实现处，本文件不再持有任何槽位章/空洞/覆盖逻辑) 。
            //
            // 本端选 FORWARD_HOLES：len==0 的回填空洞也作为 DATA 交付——发送端据此触发 [HOLE-HEAL] (从 WAL 取回原文) ；
            // WAL 未命中才跳过，由 processor 的 [B-3] 切块、接收端缺口事件补。
            // 异常只剩整圈覆盖一种，延迟优先 (I-WAL 余量兜底，见
            // broker.h [DC-2]) ——与旧实现语义一致。
            //
            // 服务已推进 rseq (DATA/SKIP 为 +1，JUMP 为跳跃目标) 。
            // ================================================================
            RingSlotView view;
            uint64_t lost = 0;
            RingReadStatus st = ring_.readStep(
                rseq, 
                RingReadMode::FORWARD_HOLES, 
                view, 
                lost
            );

            if (DEBUG_HOLE_INJECT_SEQ != UINT64_MAX && st == RingReadStatus::DATA && view.seq == DEBUG_HOLE_INJECT_SEQ) {
                view.len = 0;   // [DEBUG-HOLE] 默认关闭：常量条件被编译器整行折叠掉
            }

            if (st == RingReadStatus::DATA && view.len == 0) {
                // [HOLE-HEAL] 环覆盖占位：发送端自愈。先发完手头攒批 (保序：攒批里的 seq 都小于本洞) ，
                // 再从 WAL 取回真数据入队——块里放的是原文，接收端不产生缺口。
                // WAL 未命中时 pushHoleFromWal 内部退回"跳过" (processor 的 [B-3] 在此切块 → 缺口事件 → WAL) 。
                flush_items();
                sender_.pushHoleFromWal(view.seq);
                ++total_holes_seen;
            } else if (st == RingReadStatus::DATA) {   // ★ 非 DATA (JUMP_WRAPPED) 不读 view：readStep 不保证填充它
                items[n_items].seq = view.seq;
                items[n_items].payload = view.payload;
                items[n_items].len = (view.len <= MAX_MSG_SIZE) ? view.len : MAX_MSG_SIZE; // 与 pushData 同款钳位
                items[n_items].fragState = view.fragState;
                // owned 由结构体默认 false 覆盖
                if (n_items == 0) batch_start_us = now_us();
                ++n_items;
                ++total_pushed;
                if (n_items == SENDER_PROCESSOR_BATCH ||
                    ((n_items & 7) == 0 && now_us() - batch_start_us > 16000)) {   // 高速率下首批等待上限 16µs
                    flush_items();
                }
            }
            // 服务已推进 rseq，统一镜像进度——原实现三条分支各存一次
            //  (值相同) ，收编后单一存储点，少两处"忘了镜像"的可能。
            // [BP-1] 写侧走接口：Broker 的私有原子量不再被外部触碰。
            read_seq_.store(rseq, std::memory_order_release);

            ring_.reportRead(rseq);

            if (st == RingReadStatus::JUMP_WRAPPED) {
                wseq = ring_.writeSeq();   // 重采样：兑现下面那句注释
                continue;
            }

            if ((rseq & 0xFFF) == 0) {
                wseq = ring_.writeSeq();
            }
        }

        flush_items();

        if (!running_.load(std::memory_order_relaxed)) {
            uint64_t wseq_now = ring_.writeSeq();
            if (read_seq_.load(std::memory_order_relaxed) >= wseq_now) {
                break;
            }
            continue;
        }
        bool got_new = false;
        for (int i = 0; i < 2000; ++i) {
            if (ring_.writeSeq() > read_seq_.load(std::memory_order_relaxed)) {
                got_new = true;
                break;
            }
            CPU_PAUSE();
        }
        if (!got_new) {
            std::this_thread::yield();
        }
    }
    LOG_INFO("DataFetcher 线程退出，共推送 %llu 条消息, 环覆盖空洞 %llu 个 (自愈结果见 NetSender [HOLE-HEAL]) ",
             (unsigned long long)total_pushed, 
             (unsigned long long)total_holes_seen);
}
