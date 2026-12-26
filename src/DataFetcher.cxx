// DataFetcher.cxx
#include "DataFetcher.h"
#include "Logger.h"
#include <chrono>

DataFetcher::DataFetcher(MultiTierRingBuffer& ring, 
                         NetSender& sender, 
                         std::atomic<uint64_t>* progress_out)
    : ring_(ring)
    , sender_(sender)
    , progress_out_(progress_out) {}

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
    // 实际无用, 无人等待信号
    cv_.notify_all();
    if (thread_.joinable()) thread_.join();
    LOG_INFO("DataFetcher 停止");
}

void DataFetcher::notifyNewData() {
    // 当前 spin+yield 模型下无需唤醒，保留空实现兼容 Broker 调用
    // 若未来切回 cv 模型，恢复 cv_.notify_one() 即可
    (void)0;
}

// ============================================================
// DataFetcher 主循环
//   - 短自旋捕获突发，长时间 yield 让出 CPU
//   - 数据路径：Broker 提交 → ring_.writeSeq() 前进 → spin 立刻捕获
//   - 发送端 broker 的消费者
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
    const uint64_t cap = static_cast<uint64_t>(MultiTierRingBuffer::MAX_CAP);

    while (true) {
        // [写]水位线
        uint64_t wseq = ring_.writeSeq();
        // [读]水位线
        uint64_t rseq = read_seq_.load(std::memory_order_relaxed);

        while (rseq < wseq) {
            const Slot& slot = ring_.slotAt(rseq);
            if (slot.seq == rseq) {
                // [B-2] 分片状态随数据上浮：ring 槽位里已经带着它（Broker 写入时置的），
                //   这里只是转手。NetSender 攒块时按槽位顺序收集，最终汇成块级 endMask。
                sender_.pushData(rseq, slot.payload, slot.len, slot.fragState);
                read_seq_.store(rseq + 1, std::memory_order_release);
                if (progress_out_) {
                    progress_out_->store(rseq + 1, std::memory_order_release);
                }
                ++rseq;
                ++total_pushed;
            } else {
                // ====================================================
                // [F3-2] 与 AdaptiveSubscriber::consumeOne 同一语义
                //
                //   原实现直接 read_seq_ = wseq：把"槽位没写过"当成"被覆盖"，
                //   一次空洞会把 [rseq, wseq) 全部跳过 —— 在发送端这会把
                //   已经发布、只是尚未 drain 的消息直接丢弃，并让
                //   progress_out_（下游背压基准）凭空前跳，放大丢失。
                //
                //   发送端空洞的成因是 publishChain 判定"槽位丢失"后只把
                //   WAL 记为 hole，没有回填 ring。那种 seq 确实没有内容，
                //   因此只跳 1 条即可；真正的整圈覆盖按 MAX_CAP 差值识别。
                // ====================================================
                const uint64_t slotSeq = slot.seq;

                if (slotSeq > rseq && (slotSeq - rseq) <= cap) {
                    // 整圈覆盖：中间的内容确定已失去，只能跳到新一圈起点
                    LOG_WARN(1000,
                             "DataFetcher 环形缓冲被覆盖，跳跃 %llu -> %llu（丢 %llu 条）",
                             (unsigned long long)rseq,
                             (unsigned long long)slotSeq,
                             (unsigned long long)(slotSeq - rseq));
                    read_seq_.store(slotSeq, std::memory_order_release);
                    if (progress_out_) {
                        progress_out_->store(slotSeq, std::memory_order_release);
                    }
                    rseq = slotSeq;
                    wseq = ring_.writeSeq();   // 跳完必须重新采样，旧 wseq 已过期
                    continue;                  // 继续 drain，不退出内层循环
                }

                // 空洞：这一条从未写过，只丢它，后续 seq 仍然有效
                LOG_DEBUG(1000,
                          "DataFetcher 空洞 seq=%llu，跳过 1 条",
                          (unsigned long long)rseq);
                read_seq_.store(rseq + 1, std::memory_order_release);
                if (progress_out_) {
                    progress_out_->store(rseq + 1, std::memory_order_release);
                }
                ++rseq;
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