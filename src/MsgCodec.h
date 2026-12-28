// MsgCodec.h
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "GlobalConfig.h"

#if ZSTD_ENABLE
  #include "zstd.h"
#endif

// ============================================================
//  MsgCodec —— 压缩这一层 (序列化不在这里，见 SERIALIZE_ENABLE) 
//
//  ★ 零字节设计：payload 前面没有任何标记。
//      - 压缩了：payload 就是 zstd 帧 (帧头 magic 自证身份) 
//      - 没压缩：payload 是原始字节 (帧头不合法 → 接收端原样交付) 
//    因此传输层 (FEC/分片/ring/WAL/重传) 看不到任何变化。
//
//  为什么一条消息一帧：重传粒度是 seq，跨消息压缩会让
//  "独立落盘 / 独立重传 / 独立解码" 全部失效。
//
//  线程安全：非线程安全。每线程一个实例
//   (发送侧每 Publisher 一个，接收侧每 ReliableConsumer 一个) 。
//  ZSTD_ENABLE = 0 时：init/pack/unpack 一律 false，不引用任何 zstd 符号。
// ============================================================
class MsgCodec {
public:
    MsgCodec();
    ~MsgCodec();
    // dictPath 为空 → 无字典模式；压缩开关为编译期 CODEC_COMPRESS_DEFAULT（[ENV-RETIRE]，-D 覆盖）
    bool init(const char* dictPath, uint32_t expectDictId, int level);

    // 启动时打印一次"编解码/压缩实际生效状态"，并纠正非法组合。
    // 与 init 分开：ZSTD_ENABLE=0 时 init 不会被调用，但这条提醒必须有。
    // 内部用 atomic 保证全进程只输出一次 (4 个 Publisher 只会打一条) 。
    static void reportConfig();

    // 压缩：压得动写 zstd 帧到 out；压不动把原文拷进 out (size 不变) 
    bool pack(const void* in, size_t n, std::vector<uint8_t>& out);

    // 解压：out_ptr/out_len 指向"可直接交给业务"的字节。
    //   未压缩时 out_ptr 直接指向 in (零拷贝) ，scratch 不被使用。
    //   解压时数据写进 scratch，out_ptr 指向 scratch。
    //   返回 false 表示数据损坏 (此时不应交付任何内容) 。
    bool unpack(const void* in, size_t n,
                const uint8_t*& out_ptr, size_t& out_len,
                std::vector<uint8_t>& scratch);

    void setCompress(bool on) { compress_ = on; }
    bool compressEnabled() const { return compress_; }

    uint32_t dictId() const { return dict_id_; }
    bool     inited() const { return inited_; }
    uint64_t encodeFail()  const { return encode_fail_.load(std::memory_order_relaxed); }
    uint64_t decodeFail()  const { return decode_fail_.load(std::memory_order_relaxed); }
    uint64_t rawPassthru() const { return raw_passthru_.load(std::memory_order_relaxed); }

private:
    MsgCodec(const MsgCodec&);
    MsgCodec& operator=(const MsgCodec&);

#if ZSTD_ENABLE
    // 帧头探测：是合法 zstd 帧则回填 fcs/dictId 并返回 true
    bool probeFrame(const uint8_t* p, size_t n, uint64_t& fcs, uint32_t& dictId) const;

    ZSTD_CCtx*  cctx_  = nullptr;
    ZSTD_DCtx*  dctx_  = nullptr;
    ZSTD_CDict* cdict_ = nullptr;
    ZSTD_DDict* ddict_ = nullptr;
#endif

    uint32_t dict_id_  = 0;
    int      level_    = 3;
    bool     inited_   = false;
    bool     compress_ = true;

    std::atomic<uint64_t> encode_fail_{0};
    std::atomic<uint64_t> decode_fail_{0};
    std::atomic<uint64_t> raw_passthru_{0};
    
    static bool resolveCompress();
};