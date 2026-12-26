// Broker.h
#pragma once

#include <string>
#include <vector>
#include <atomic>
#include <mutex>
#include <cstdio>
#include <algorithm>
#include <thread>
#include <unordered_set>
#include <condition_variable>

#include "WAL.h"
#include "Logger.h"
#include "NetSender.h"
#include "NetReceiver.h"
#include "MultiTierRingBuffer.h"
#include "AdaptiveSubscriber.h"
#include "DataFetcher.h"
#include "LockFreeQueue.h"
#include "CorePlanner.h"
#include "PlatformUtil.h"

// 前向声明
class DataFetcher;

// ============================================================
// Broker —— 发布、排序、WAL 异步写入、订阅者管理
//   - publish:     zero-copy 入队（reserveSeq + writeAtSafe + pendingSeqs.push）
//   - publishChain:  单线程排序 + commitBatch + WAL 请求入队
//   - walAppendBranch:     异步批量写 WAL（mmap）
// ============================================================
class Broker {
public:
    Broker(const std::string& wal_path, 
           MultiTierRingBuffer& ring,
           bool enable_wal_pipeline = true);          // [修改点4]
    ~Broker();

    void startAll();
    void shutdown();
    
    uint64_t publish(const void* data, uint32_t len);

    // [FRAG-A] 分片发布：把任意长度消息拆成 ceil(len/SYMBOL_SIZE) 个连续 seq。
    //   返回值为首片 seq；失败返回 UINT64_MAX。
    //   仅在 ENABLE_MSG_FRAGMENTATION 打开后被 publish 内部调用。
    uint64_t publishFragmented(const void* data, uint32_t len);

    AdaptiveSubscriber* getSubscriber(const std::string& name) const;

    void addSubscriber(
        const std::string& name,
        MultiTierRingBuffer& ring,
        const MessageHandler& handler,
        RootCoordinator& coordinator,
        uint32_t consumer_id,
        int pin_core = -1,
        uint64_t tier_check_interval_us = 1000,
        int force_tier = -1
    );

    const std::vector<std::unique_ptr<AdaptiveSubscriber>>& subscribers() const {
        return subs_;
    }

    inline void setDataFetcher(DataFetcher* fetcher) { data_fetcher_ = fetcher; }
    inline void setNetReceiver(NetReceiver* nr) { net_receiver_ = nr; }

    inline MultiTierRingBuffer& getRing() { return ring_; }
    inline WAL& getWAL() { return *wal_; }  // 仅发送端调用

    // ---------- 统计查询 ----------
    inline uint64_t publishCount() const { return publish_cnt_.load(std::memory_order_relaxed); }
    inline uint64_t fragmentCount() const { return frag_cnt_.load(std::memory_order_relaxed); }
    
    void updateWALMinReadSeq();

    // [修改点1] 下游进度由 Broker 自持，publish 不再触碰 DataFetcher 对象。
    // 原委：旧背压读 data_fetcher_->readSeq()，解除条件依赖 fetcher 持续消费；
    // 持续运行模式下 fetcher 先停 → publish 永久自旋；先析构 → 悬垂指针。
    // 要改使用方式, 当前是直接给 DataFetcher 暴露引用, 改成函数读写
    std::atomic<uint64_t>& downstreamSeq() { return downstream_seq_; }
    
    inline void enableDownstreamBackpressure() { backpressure_enabled_.store(true, std::memory_order_release); }
private:
    // WAL 最小读指针更新线程
    void walMinSeqLoop();
    std::thread wal_min_seq_thread_;
    std::atomic<bool> wal_min_seq_running_{false};

    // 零拷贝相关
    std::thread writer_thread_;
    std::atomic<bool> writer_running_{false};
    MPSCQueue<uint64_t, 8192> committed_seq_queue_;
    std::unordered_set<uint64_t> sorted_seq_set_;
    // RingBuffer 完整发布链
    void publishChain();

    // ============================================================
    // WAL 请求队列：SPSC 指针队列 + 对象池
    // ============================================================
    static constexpr size_t WAL_QUEUE_CAPACITY = 8192;

    // ============================================================
    // [DC-1] WAL 请求对象池退役说明
    // 原委：旧设计中 publishChain 承担"槽位→请求对象"的拷贝（每条
    // ~110ns 的可并行工作，熔合在串行排序核上），跨线程传递的是
    // 载荷快照，为此维护 8194 个预分配对象（约 2.2MB）+ 两条 SPSC
    // 队列构成的对象借用协议。
    // 原理：拷贝工作的正确性只依赖"槽位内容稳定"（writeAtSafe 完成
    // + 背压防覆盖），不依赖 publishChain 的串行位置——commit 门禁的
    // 是读者（fetcher/订阅者），不是槽位稳定性。因此拷贝可在任何
    // 时点执行，本改动将其移到消费点（walLoop），排序官只剩串行
    // 本质工作（排序/验章/提交，~110ns/条）。
    // 附带收益：载荷路径从 槽位→池对象→磁盘（双拷贝）变为
    // 槽位→磁盘（单拷贝）；对象池内存退役。
    // ============================================================

    // ============================================================
    // [DC-2] publishChain → walAppendBranch 的序号交接队列
    // 生产者唯一：writerLoop 线程（process_seq / chain_pending 两个
    // 入口均在同一线程）；消费者唯一：walLoop 线程。符合 SPSC 前提。
    //
    // 队列语义变化（与旧 wal_queue_ 对照）：
    //   旧：传递载荷快照——入队即自持，与 ring 槽位生命周期无关；
    //   新：传递"已验证序号"——walLoop 收到后在消费点回读槽位。
    //
    // ★ 由此引入的不变式（槽位稳定窗）：
    //   walAppendBranch 回读槽位时，该槽位必须未被新一圈覆盖。覆盖条件是
    //   Publisher 写到 seq + MAX_CAP；而 Publisher 相对 walAppendBranch 的
    //   领先量被两级阻塞队列硬性限定：
    //     committed_seq_queue_(8192) + wal_seq_queue_(8192) + walAppendBranch 批(64)
    //     ≈ 16.4k ≪ MAX_CAP(1M)
    //   余量 60 倍，与 fetcher→NetSender 持槽位裸指针是同一类
    //   不变式、受同一套背压保护，不是新债。
    //
    // ★ happens-before 链（回读安全性的内存序依据）：
    //   Publisher writeAtSafe（普通写）
    //   → committed_seq_queue_.push(release) → publishChain pop(acquire) 验章
    //   → wal_seq_queue_.push(release) → walAppendBranch pop(acquire) 回读
    //   传递性成立的前提是 LockFreeQueue 的索引操作使用
    //   release/acquire（或 seq_cst）序——提交前必须核实
    //   LockFreeQueue.h（见对齐说明）。
    //
    // 容量语义不变：8192 ≈ 8.2ms @1M msg/s，磁盘停顿时的背压
    // 传导链（队列满 → writer 卡 → Publisher 卡）位置与深度均与
    // 旧设计一致。
    // ============================================================
    SPSCQueue<uint64_t, WAL_QUEUE_CAPACITY> wal_seq_queue_;

    // 异步 WAL 写入组件
    std::thread wal_thread_;
    std::atomic<bool> wal_running_{false};
    void walAppendBranch();

    // ---- ringBuffer ----
    MultiTierRingBuffer& ring_;
    std::unique_ptr<WAL> wal_;  // [修改点5] 原为值成员
    std::vector<std::unique_ptr<AdaptiveSubscriber>> subs_;
    std::atomic<bool> running_;

    std::atomic<uint64_t> downstream_seq_{0};
    std::atomic<bool> backpressure_enabled_{false};
    // data_fetcher_ / setDataFetcher 保留兼容，publish 不再使用
    DataFetcher* data_fetcher_ = nullptr;
    NetReceiver* net_receiver_;

    std::atomic<uint64_t> publish_cnt_{0};   // 保留：发布**消息**条数（分片也算 1 条）
    std::atomic<uint64_t> frag_cnt_{0};      // ★ 新增：发布的**片**数

    std::mutex wal_wake_mu_;
    std::condition_variable wal_wake_cv_;

    bool wal_pipeline_enabled_ = true;    // ★ 新增

    static constexpr size_t PENDING_SET_LIMIT = 1u << 20;   // 1M
    // 这个配置未来落进全局配置头文件 GlobalConfig.h
    static constexpr uint64_t CONSUME_LAG_LIMIT = 262144; //256k
};