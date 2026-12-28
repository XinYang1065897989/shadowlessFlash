// ============================================================
// FragmentReassembler —— 把连续 seq 的片拼回一条消息
//
//   成立的前提 (由 A-3 保证) ：一条消息的所有片 seq 连续，
//   且不会有别的消息的片插进来。所以这里不需要按消息 id 分桶，
//   只需要维护"当前正在拼的那一条"。
//
//   状态机 (与 fragState 一一对应) ：
//     IDLE   --SINGLE-->            交付 (零拷贝直通) 
//     IDLE   --FIRST -->  OPEN
//     OPEN   --MIDDLE-->  OPEN
//     OPEN   --LAST  -->  COMPLETE -> 交付
//     IDLE   --MIDDLE/LAST -->      ILLEGAL (缺首片) 
//     OPEN   --FIRST -->            ABORT 旧的 + 从新片重开
//     OPEN   --空洞/超长 -->         ABORTED
//     UNKNOWN 任何位置 -->           计入 unknownArrivals_，不交付、不开新消息
//
//   两条守恒等式 (balanced() 同时校验) ：
//     到达守恒： read_ == single_ + first_ + middle_ + last_ + unknownArrivals_
//                 (每片进一次，恰好落一个桶) 
//     消息守恒： opened_ == complete_ + Σabort_ + (inMsg_ ? 1 : 0)
//                 (每条开过的消息，要么拼完、要么中止；正在拼的算 1) 
//   两条都不成立时才有真问题——只查第一条的话，"开了却没收尾"永远发现不了。
// ============================================================
#pragma once

#include <cstdint>
#include <cstring>
#include <vector>
#include "GlobalConfig.h"
#include "NetMessage.h"

class FragmentReassembler {
public:
    // 返回 true 表示本次 feed 触发了一次交付 (handler 已被调用) 
    template <typename Handler>
    bool feed(const MessageView& mv, uint64_t slotSeq, Handler& handler) {
        // [P2] 空洞硬规则：len==0 的槽位是回填占位 (Broker::enqueue_hole /
        // markEmpty) ，不携带载荷，也不代表"恢复片打断"。必须在 fragState
        // 分支之前拦截——否则 FRAG_UNKNOWN 会触发 AB_UNKNOWN，把正在拼的
        // 合法半条消息无谓销毁，并污染 FEC 恢复率观测 (AB_UNKNOWN 应只反映
        // 真实的恢复片打断) 。
        // 返回 false：不派发、不开新消息、不动 inMsg_/buf_/nextSeq_ 状态机，
        // 空洞也不计入任何分桶——它不是"到达的一片"，消息守恒等式两侧都不含它。
        if (mv.len == 0) {
            return false;
        }

        // [OBS] 每片进一次，与下面 5 个状态桶对账
        read_++;

        // ---- 空洞检测：seq 不连续说明中间丢片，正在拼的那条不可能完整 ----
        if (inMsg_) {
            if (slotSeq != nextSeq_) {
                abort(AB_HOLE);
            }
        }

        switch (mv.fragState) {
        case FRAG_SINGLE:
            if (inMsg_) abort(AB_BOUNDARY);
            single_++;
            handler(mv, false);          // 零拷贝直通
            nextSeq_ = slotSeq + 1;
            return true;

        case FRAG_FIRST:
            first_++;                  // [OBS]
            if (inMsg_) abort(AB_BOUNDARY);
            // opened_ 在 begin() 里 ++ (不是这里) ：
            //   begin() 可能因超长失败，那条消息同样"开过"，必须计入 opened_，
            //   否则消息守恒等式会漏掉这种中止。
            if (!begin(slotSeq, mv)) return false;
            return false;

        case FRAG_MIDDLE:
            middle_++;                 // [OBS]
            if (!inMsg_) { illegal_++; return false; }
            if (!append(mv)) return false;
            return false;

        case FRAG_LAST:
            last_++;                   // [OBS]
            if (!inMsg_) { illegal_++; return false; }
            if (!append(mv)) return false;
            {
                MessageView out{firstSeq_, buf_.data(), static_cast<uint32_t>(buf_.size()),
                                FRAG_SINGLE};   // 拼好后对外就是"一条完整消息"
                complete_++;
                inMsg_ = false;
                nextSeq_ = slotSeq + 1;
                handler(out, false);
                return true;
            }

        default:   // FRAG_UNKNOWN：恢复片，边界不可信
            unknownArrivals_++;
            if (inMsg_) abort(AB_UNKNOWN);
            nextSeq_ = slotSeq + 1;
            return false;
        }
    }

    // 消费者退出时收尾。
    //   不收尾的话，正在拼的那条永远停在 OPEN：消息守恒等式会永久差 1，
    //   而且 inMsg_/buf_ 里的半条消息会跟着对象一起消失，无声无息。
    //   必须在消费线程 join 之后调用 (那时只剩调用者一个线程，无竞争) 。
    inline void drain() { if (inMsg_) abort(AB_DRAIN); }

    // ---------------- 观测出口 (全部 public)  ----------------
    inline uint64_t single()   const { return single_; }
    inline uint64_t complete() const { return complete_; }
    inline uint64_t illegal()  const { return illegal_; }
    inline uint64_t fragmentsRead() const { return read_; }

    inline uint64_t opened()        const { return opened_; }           // 历史上开过多少条
    inline uint64_t unknownArrivals() const { return unknownArrivals_; } // 未知状态片到达数
    inline uint64_t abortedTotal()  const {                            // 各类中止之和
        uint64_t s = 0;
        for (uint32_t i = 0; i < AB_COUNT; ++i) s += abort_[i];
        return s;
    }
    inline const uint64_t* abortCounts() const { return abort_; }
    // 具名出口：调用方永远不该写 abortCounts()[0] 这种魔法下标。
    //   AB_HOLE 等枚举声明在 private 区，但成员函数体里引用它合法
    //    (类内 complete-class context) ，所以这里能直接用。
    inline uint64_t abortHole()     const { return abort_[AB_HOLE]; }
    inline uint64_t abortBoundary() const { return abort_[AB_BOUNDARY]; }
    inline uint64_t abortOversize() const { return abort_[AB_OVERSIZE]; }
    inline uint64_t abortUnknown()  const { return abort_[AB_UNKNOWN]; }
    inline uint64_t abortDrain()    const { return abort_[AB_DRAIN]; }
    inline bool inMessage() const { return inMsg_; }

    // [OBS] 两条守恒同时校验
    inline bool balanced() const {
        const bool arrivals =
            read_ == single_ + first_ + middle_ + last_ + unknownArrivals_;
        const bool messages =
            opened_ == complete_ + abortedTotal() + (inMsg_ ? 1u : 0u);
        return arrivals && messages;
    }

private:
    bool begin(uint64_t seq, const MessageView& mv) {
        firstSeq_ = seq;
        nextSeq_  = seq + 1;
        inMsg_    = true;
        buf_.clear();
        buf_.reserve(MAX_MSG_SIZE * 4);
        opened_++;                 // ★ 放在 append 之前：超长失败也算"开过"
        return append(mv);
    }

    bool append(const MessageView& mv) {
        if (buf_.size() + mv.len > MAX_MSG_BYTES) { abort(AB_OVERSIZE); return false; }
        buf_.insert(buf_.end(),
                    static_cast<const uint8_t*>(mv.data),
                    static_cast<const uint8_t*>(mv.data) + mv.len);
        nextSeq_++;
        return true;
    }

    // 计数         含义                第一现场
    // AB_HOLE      号不连续            丢包率 / ring 覆盖 / CONSUME_LAG_LIMIT
    // AB_BOUNDARY  收尾前又来新首片    发送端 fragStates[] 或拼包器的 nextSeq_ 维护
    // AB_OVERSIZE  单条超 8MB          应用层 chunk 大小
    // AB_UNKNOWN   恢复片打断          FEC 恢复率、旁路是否带状态 (D 之后应为 0 或极小) 
    // AB_DRAIN     消费者退出时仍在拼  正常停机也会有；非 0 不是故障，只看量级
    // illegal_     MIDDLE/LAST 无首片  首片丢失 (可能是消息的第一片就被丢) 
    enum AbortReason : uint8_t {
        AB_HOLE = 0,      // seq 跳号：上游少给了片 (丢包/被覆盖/消费者跳过) 
        AB_BOUNDARY,      // OPEN 中又来 FIRST/SINGLE：边界判定错，或发送端分片逻辑错
        AB_OVERSIZE,      // 超过 MAX_MSG_BYTES：chunk 切得太大
        AB_UNKNOWN,       // 恢复片打断：FEC 恢复率不足 / 旁路状态缺失
        AB_DRAIN,         // 退出时收尾：正常停机也会 +1，不代表出错
        AB_COUNT
    };

    inline void abort(AbortReason r) {
        if (inMsg_) abort_[r]++;
        inMsg_ = false;
        buf_.clear();
    }

    bool     inMsg_     = false;
    uint64_t firstSeq_  = 0;
    uint64_t nextSeq_   = 0;
    std::vector<uint8_t> buf_;

    uint64_t single_ = 0;
    uint64_t first_ = 0, middle_ = 0, last_ = 0;   // [OBS] 到达分桶
    uint64_t read_ = 0;                            // [OBS] 进片总数
    uint64_t opened_ = 0;                          // [OBS] 历史开启消息数
    uint64_t complete_ = 0, illegal_ = 0, unknownArrivals_ = 0;
    uint64_t abort_[AB_COUNT] = {};                // [OBS] 按原因分桶
};