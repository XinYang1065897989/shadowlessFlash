// DataFetcher.cxx
#include "DataFetcher.h"
#include "Logger.h"
#include "NetSender.h"
#include <chrono>

DataFetcher::DataFetcher(MultiTierRingBuffer& ring, 
                         NetSender& sender)
    : ring_(ring)
    , sender_(sender) {}

// [修改点6] 进度镜像到 Broker 侧；fetcher 停止/析构后该值仍有效（冻结在最后进度）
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
// DataFetcher 主循环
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

    while (true) {
        // [写]水位线
        uint64_t wseq = ring_.writeSeq();
        // [读]水位线
        uint64_t rseq = read_seq_.load(std::memory_order_relaxed);

        while (rseq < wseq) {
            // ================================================================
            // [RC-2] 读游标服务：三分支决策收编到 ring（[F3-2] 语义的
            // 唯一实现处，本文件不再持有任何槽位章/空洞/覆盖逻辑）。
            //
            // 本端选 FORWARD_HOLES：len==0 的回填空洞也作为数据交付——
            // 空洞必须以 len=0 片继续向 NetSender 传播，接收端 FEC
            // 攒块与块计数依赖它（[P2] 语义贯通）。发送端不查提交水位：
            // 本端每个已发布 seq 要么有数据要么已回填（enqueue_hole），
            // 异常只剩整圈覆盖一种，延迟优先（I-WAL 余量兜底，见
            // broker.h [DC-2]）——与旧实现语义一致。
            //
            // 服务已推进 rseq（DATA/SKIP 为 +1，JUMP 为跳跃目标）。
            // ================================================================
            RingSlotView view;
            uint64_t lost = 0;
            RingReadStatus st = ring_.readStep(
                rseq, RingReadMode::FORWARD_HOLES, view, lost);

            if (st == RingReadStatus::DATA) {
                // [B-2] 分片状态随数据上浮：ring 槽位里已经带着它
                // （Broker 写入时置的），这里只是转手。NetSender 攒块时
                // 按槽位顺序收集，最终汇成块级 endMask。
                // 注意 len==0 时同样入队——这就是空洞的传播形态。
                sender_.pushData(view.seq, view.payload, view.len, view.fragState);
                ++total_pushed;
            } else if (st == RingReadStatus::JUMP_WRAPPED) {
                // 整圈覆盖：中间内容确定已失去，只能跳到新一圈起点。
                // 跳完必须重新采样，旧 wseq 已过期（原纪律保留）。
                LOG_WARN(1000, "DataFetcher 游标跳跃 %llu -> %llu（丢 %llu 条）",
                         (unsigned long long)(rseq - lost),
                         (unsigned long long)rseq,
                         (unsigned long long)lost);
                wseq = ring_.writeSeq();
            } else {
                // 空洞（从未写过的槽位）：只丢这一条，后续 seq 仍然有效。
                // 残余形态说明：publishChain 判定槽位丢失时已回填
                // len=0 占位（broker.cxx enqueue_hole，[DC-3b]），那种
                // 空洞走上面 DATA 分支以 len=0 片传播；这里只剩真正的
                // "从未写过"与上一圈残骸两种。JUMP_ABANDONED 在
                // FORWARD_HOLES 下不可达（服务内该分支仅 SKIP_HOLES
                // 开启），无需处理。
                LOG_DEBUG(1000, "DataFetcher 空洞 seq=%llu，跳过 1 条",
                          (unsigned long long)(rseq - 1));
            }

            // 服务已推进 rseq，统一镜像进度——原实现三条分支各存一次
            // （值相同），收编后单一存储点，少两处"忘了镜像"的可能。
            // [BP-1] 写侧走接口：Broker 的私有原子量不再被外部触碰。
            read_seq_.store(rseq, std::memory_order_release);

            ring_.reportRead(rseq);

            if (st == RingReadStatus::JUMP_WRAPPED) {
                continue;   // 按重采样后的 wseq 继续 drain
            }
            if ((rseq & 0xFFF) == 0) {
                wseq = ring_.writeSeq();
            }
        }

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
    LOG_INFO("DataFetcher 线程退出，共推送 %llu 条消息",
             (unsigned long long)total_pushed);
}
