// MsgCodec.cxx
#include "MsgCodec.h"

#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iterator>

#include "Logger.h"

#if !ZSTD_ENABLE
// ============================================================
//  编译期关闭压缩：空实现。文件可以一直留在构建里，
//  不需要为"关掉"去改构建脚本，也不需要 zstd 的头文件路径。
// ============================================================
MsgCodec::MsgCodec() {}
MsgCodec::~MsgCodec() {}

bool MsgCodec::init(const char*, uint32_t, int) { return false; }

bool MsgCodec::pack(const void*, size_t, std::vector<uint8_t>&) { return false; }

bool MsgCodec::unpack(const void*, size_t,
                      const uint8_t*&, size_t&,
                      std::vector<uint8_t>&) { return false; }

void MsgCodec::reportConfig() {
    static std::atomic<bool> done{false};
    if (done.exchange(true)) return;

    const char* e   = std::getenv("CODEC_COMPRESS");
    const bool  req = (e != nullptr && e[0] == '1');

    if (req) {
        LOG_WARN("[CODEC] 已忽略 CODEC_COMPRESS=1：本二进制编译时 ZSTD_ENABLE=0，"
                 "未包含压缩/解压功能。压缩能力需要先打开编解码（ZSTD_ENABLE=1）并重新编译。");
    } else {
        LOG_INFO("[CODEC] ZSTD_ENABLE=0：编解码与压缩均未启用，"
                 "线格式与改造前完全一致");
    }
}

bool MsgCodec::resolveCompress() {
    const char* e = std::getenv("CODEC_COMPRESS");
    if (e) return (e[0] == '1');
    return (CODEC_COMPRESS_DEFAULT != 0);
}

#else
// ============================================================
//  启用压缩能力
// ============================================================
MsgCodec::MsgCodec() {}

MsgCodec::~MsgCodec() {
    if (cdict_) ZSTD_freeCDict(cdict_);
    if (ddict_) ZSTD_freeDDict(ddict_);
    if (cctx_)  ZSTD_freeCCtx(cctx_);
    if (dctx_)  ZSTD_freeDCtx(dctx_);
}

bool MsgCodec::init(const char* dictPath, uint32_t expectDictId, int level) {
    level_ = level;

    // ---- 运行期压缩开关：环境变量 > 编译期默认值（不设就走默认 1）----
    compress_ = resolveCompress();

    // ---- 字典文件：编译期默认值 -> 启动目录下的约定文件 -> 无字典 ----
    //   最小测试条件：不设环境变量、不改配置，把字典包解到二进制所在目录即可。
    //   文件名按编译期序列化开关自动挑，因为压缩的输入字节不一样：
    //     SERIALIZE_ENABLE=0 -> zstd.dict      （压缩 256B 裸 payload）
    //     SERIALIZE_ENABLE=1 -> zstd-tlv.dict  （压缩 TLV 编码后的字节）
    //   挑错文件的后果只是压缩率低几个百分点，不会解不开。
    //   dictID 不写死：用文件自身携带的 ID，两端放同一份文件就天然一致。
    //   文件缺失不报错，退回无字典模式——少一个启动失败点。
    if (dictPath == nullptr || dictPath[0] == '\0') {
#if SERIALIZE_ENABLE
        const char* kPreferred = "zstd-tlv.dict";
        const char* kFallback  = "zstd.dict";
#else
        const char* kPreferred = "zstd.dict";
        const char* kFallback  = "zstd-tlv.dict";
#endif
        if (std::ifstream(kPreferred, std::ios::binary).good()) {
            dictPath = kPreferred;
        } else if (std::ifstream(kFallback, std::ios::binary).good()) {
            dictPath = kFallback;
            LOG_WARN("[CODEC] 没找到 %s，改用 %s；它与 SERIALIZE_ENABLE=%d 不匹配，"
                     "压缩率会低几个百分点（功能不受影响）",
                     kPreferred, kFallback, (int)SERIALIZE_ENABLE);
        }
    }

    cctx_ = ZSTD_createCCtx();
    dctx_ = ZSTD_createDCtx();
    if (!cctx_ || !dctx_) {
        LOG_ERROR("[CODEC] ZSTD context 创建失败");
        return false;
    }

    // ---- 无字典模式 ----
    if (dictPath == nullptr || dictPath[0] == '\0') {
        if (expectDictId != 0) {
            LOG_ERROR("[CODEC] 配置要求 dictID=%u 但未提供字典文件", (unsigned)expectDictId);
            return false;
        }
        inited_ = true;
        LOG_WARN("[CODEC] 无字典模式 compress=%d：把 zstd.dict / zstd-tlv.dict 放到"
                 "启动目录即可启用字典（不影响功能，压缩率约再降 10%%）",
                 (int)compress_);
        return true;
    }

    // ---- 读字典 ----
    std::ifstream f(dictPath, std::ios::binary);
    if (!f) {
        LOG_ERROR("[CODEC] 字典文件打不开: %s", dictPath);
        return false;
    }
    std::vector<char> dict((std::istreambuf_iterator<char>(f)),
                            std::istreambuf_iterator<char>());
    if (dict.empty()) {
        LOG_ERROR("[CODEC] 字典文件为空: %s", dictPath);
        return false;
    }

    const uint32_t id = ZSTD_getDictID_fromDict(&dict[0], dict.size());
    if (id == 0) {
        LOG_ERROR("[CODEC] %s 不是有效的 zstd 字典", dictPath);
        return false;
    }
    if (expectDictId != 0 && id != expectDictId) {
        LOG_ERROR("[CODEC] 字典不一致：本节点 dictID=%u，配置期望=%u。"
                  "请确认所有节点的字典文件版本相同。",
                  (unsigned)id, (unsigned)expectDictId);
        return false;
    }

    cdict_ = ZSTD_createCDict(&dict[0], dict.size(), level_);
    ddict_ = ZSTD_createDDict(&dict[0], dict.size());
    if (!cdict_ || !ddict_) {
        LOG_ERROR("[CODEC] 字典句柄创建失败");
        return false;
    }

    dict_id_ = id;
    inited_  = true;
    LOG_INFO("[CODEC] 字典就绪 path=%s dictID=%u size=%zu level=%d compress=%d",
             dictPath, (unsigned)id, dict.size(), level_, (int)compress_);
    return true;
}

void MsgCodec::reportConfig() {
    static std::atomic<bool> done{false};
    if (done.exchange(true)) return;

    const char* e = std::getenv("CODEC_COMPRESS");
    const bool  on = resolveCompress();

    LOG_INFO("[CODEC] ZSTD_ENABLE=1，compress=%d（来源=%s）%s",
             (int)on, e ? "环境变量" : "编译期默认值",
             on ? "" : "；如需压缩请设 CODEC_COMPRESS=1");
}

// ------------------------------------------------------------
//  帧头探测：唯一的"这是不是压缩帧"判据
//  ★ 不加任何标记字节，靠 zstd 自己的帧头结构判断
// ------------------------------------------------------------
bool MsgCodec::probeFrame(const uint8_t* p, size_t n,
                          uint64_t& fcs, uint32_t& dictId) const {
    if (n < 8) return false;                      // 最短帧头 8 字节

    ZSTD_frameHeader fh;
    std::memset(&fh, 0, sizeof fh);
    const size_t r = ZSTD_getFrameHeader(&fh, p, n);
    // r > 0：帧头不完整（消息被截断）；有错误码：不是帧。
    // 两者都按"非帧"处理——依赖上游 CRC 保证完整性，这里不做二次猜测。
    if (ZSTD_isError(r) || r != 0) return false;  // != 0 表示不是合法帧头
    if (fh.frameType != ZSTD_frame) return false; // skippable frame 不认

    const unsigned long long sz = fh.frameContentSize;
    if (sz == ZSTD_CONTENTSIZE_ERROR || sz == ZSTD_CONTENTSIZE_UNKNOWN ||
        sz == 0 || sz > (unsigned long long)CODEC_MAX_DECODED_BYTES) {
        return false;
    }

    fcs    = (uint64_t)sz;
    dictId = (uint32_t)fh.dictID;
    return true;
}

bool MsgCodec::pack(const void* in, size_t n, std::vector<uint8_t>& out) {
    if (!inited_ || in == nullptr || n == 0) {
        encode_fail_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    if (n > (size_t)MAX_MSG_BYTES) {
        encode_fail_.fetch_add(1, std::memory_order_relaxed);
        LOG_ERROR("[CODEC] 消息过大 n=%zu > %u", n, (unsigned)MAX_MSG_BYTES);
        return false;
    }

    // ---- 运行期关闭压缩：原样拷贝（接收端会判定"非帧"）----
    if (!compress_) {
        out.assign(static_cast<const uint8_t*>(in),
                   static_cast<const uint8_t*>(in) + n);
        return true;
    }

    out.resize(ZSTD_compressBound(n));
    size_t c;
    if (cdict_) {
        c = ZSTD_compress_usingCDict(cctx_, &out[0], out.size(), in, n, cdict_);
    } else {
        c = ZSTD_compressCCtx(cctx_, &out[0], out.size(), in, n, level_);
    }
    if (ZSTD_isError(c)) {
        encode_fail_.fetch_add(1, std::memory_order_relaxed);
        LOG_ERROR("[CODEC] 压缩失败: %s", ZSTD_getErrorName(c));
        out.clear();
        return false;
    }

    // ---- 压不动：发原文（接收端天然识别为非帧）----
    if (c >= n) {
        out.assign(static_cast<const uint8_t*>(in),
                   static_cast<const uint8_t*>(in) + n);
        raw_passthru_.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    out.resize(c);
    return true;
}

bool MsgCodec::unpack(const void* in, size_t n,
                      const uint8_t*& out_ptr, size_t& out_len,
                      std::vector<uint8_t>& scratch) {
    if (!inited_ || in == nullptr || n == 0) {
        decode_fail_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    const uint8_t* p = static_cast<const uint8_t*>(in);

    uint64_t fcs = 0;
    uint32_t dictId = 0;
    if (!probeFrame(p, n, fcs, dictId)) {
        out_ptr = p;                              // 不是帧 → 原样交付，零拷贝
        out_len = n;
        return true;
    }

    // 帧要求字典，但本节点没有匹配字典：配置错误，不能当原文交付
    if (dictId != 0 && (ddict_ == nullptr || dictId != dict_id_)) {
        const uint64_t c = decode_fail_.fetch_add(1, std::memory_order_relaxed);
        if (c < 3) {                      // 字典错配是配置问题，前 3 次足够定位
            LOG_ERROR("[CODEC] 帧要求 dictID=%u，本节点 dictID=%u（缺失或版本不符）",
                      (unsigned)dictId, (unsigned)dict_id_);
        }
        return false;
    }

    scratch.resize((size_t)fcs);
    size_t r;
    if (ddict_) {
        r = ZSTD_decompress_usingDDict(dctx_, &scratch[0], scratch.size(), p, n, ddict_);
    } else {
        r = ZSTD_decompressDCtx(dctx_, &scratch[0], scratch.size(), p, n);
    }
    if (ZSTD_isError(r) || r != (size_t)fcs) {
        const uint64_t c = decode_fail_.fetch_add(1, std::memory_order_relaxed);
        if (c < 3) {
            LOG_ERROR("[CODEC] 解压失败：%s（声明=%llu 实际=%zu 输入=%zu）",
                      ZSTD_isError(r) ? ZSTD_getErrorName(r) : "长度不符",
                      (unsigned long long)fcs, r, n);
        }
        return false;
    }
    scratch.resize(r);
    out_ptr = scratch.empty() ? nullptr : &scratch[0];
    out_len = r;
    return true;
}

#endif  // ZSTD_ENABLE