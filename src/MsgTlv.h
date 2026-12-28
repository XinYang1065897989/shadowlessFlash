// ============================================================================
//  MsgTlv.h —— C++11 编译期结构体描述 + TLV 编解码 + 消息信封
//
//  不依赖反射、不依赖外部库。
//  做法是"静态访问者" (C++11 下唯一零成本的路子) ：
//    结构体里写一个 bus_visit 模板函数，把每个字段推给访问者；
//    访问者类型在编译期确定，没有虚函数、没有 map、没有类型擦除，
//    -O2 下生成的代码与手写 encode/decode 等价。
//
//  用法：
//    struct Order {
//        int64_t     seq;
//        int32_t     qty;
//        double      price;
//        std::string sym;
//        Inner       in;                       // 嵌套
//        std::vector<int32_t> ids;             // 数值数组
//
//        template <class V> void bus_visit(V& v) {
//            v(1, seq); v(2, qty); v(3, price); v(4, sym);
//            v.msg(5, in);                     // 嵌套结构
//            v.arr(6, ids);                    // 数值数组 (packed) 
//        }
//        template <class V> void bus_visit(V& v) const {   // 编码用这个
//            v(1, seq); v(2, qty); v(3, price); v(4, sym);
//            v.msg(5, in);
//            v.arr(6, ids);
//        }
//    };
//
//  编码：bus::MsgWriter w; bus::EncodeVisitor ev(w); order.bus_visit(ev);
//  解码：bus::MsgReader r(p,n); bus::DecodeVisitor dv(r); order.bus_visit(dv);
//        之后用 r.ok() 判断整条是否完好 (结构性损坏时为 false) 。
//
//  字段号规则 (发布后不得违反) ：
//    1. 新增字段用新号；解码端没声明的号自动忽略 (解码是"按字段号拉取") 。
//    2. 删掉的号永久废弃，不得复用。
//    3. 改类型 = 删旧号 + 加新号。
//    4. 0 号保留。
// ============================================================================
#pragma once

#include <cstdint>
#include <cstring>
#include <string>
#include <vector>
#include <type_traits>

namespace bus {

// ---------------------------------------------------------------- wire type
enum WireType : uint8_t {
    W_VARINT = 0,   // 整数 / bool / enum
    W_64BIT  = 1,   // double
    W_LEN    = 2,   // string / bytes / 嵌套 / 数组
    W_32BIT  = 5    // float
};

// ---------------------------------------------------------------- zigzag
// 不用 (n << 1) ^ (n >> 63)，避免右移负数的实现定义行为
inline uint64_t zigzag64(int64_t n) {
    uint64_t z = static_cast<uint64_t>(n) << 1;
    return (n < 0) ? ~z : z;
}
inline int64_t unzigzag64(uint64_t n) {
    int64_t v = static_cast<int64_t>(n >> 1);
    return (n & 1u) ? ~v : v;
}
inline uint32_t zigzag32(int32_t n) {
    uint32_t z = static_cast<uint32_t>(n) << 1;
    return (n < 0) ? ~z : z;
}
inline int32_t unzigzag32(uint32_t n) {
    int32_t v = static_cast<int32_t>(n >> 1);
    return (n & 1u) ? ~v : v;
}

// ---------------------------------------------------------------- varint
inline void putVarint(std::vector<uint8_t>& b, uint64_t v) {
    while (v >= 0x80u) {
        b.push_back(static_cast<uint8_t>(v) | 0x80u);
        v >>= 7;
    }
    b.push_back(static_cast<uint8_t>(v));
}

inline bool getVarint(const uint8_t* p, size_t n, size_t& off, uint64_t& out) {
    out = 0;
    int shift = 0;
    while (off < n) {
        const uint8_t c = p[off++];
        out |= static_cast<uint64_t>(c & 0x7Fu) << shift;
        if (!(c & 0x80u)) return true;
        shift += 7;
        if (shift > 63) return false;
    }
    return false;
}

// ---------------------------------------------------------------- 整数编解码
// 用类模板而不是两个只差返回类型的函数模板 (后者是非法重载) 
template <class T, bool S = std::is_signed<T>::value> struct VarintCodec;
template <class T> struct VarintCodec<T, true> {
    static uint64_t enc(T v) { return zigzag64(static_cast<int64_t>(v)); }
    static T        dec(uint64_t u) { return static_cast<T>(unzigzag64(u)); }
};
template <class T> struct VarintCodec<T, false> {
    static uint64_t enc(T v) { return static_cast<uint64_t>(v); }
    static T        dec(uint64_t u) { return static_cast<T>(u); }
};

// ============================================================================
//  MsgWriter
// ============================================================================
class MsgWriter {
public:
    MsgWriter() { buf_.reserve(512); }

    void clear() { buf_.clear(); }
    const uint8_t* data() const { return buf_.empty() ? nullptr : &buf_[0]; }
    size_t size() const { return buf_.size(); }
    uint8_t* mutableData() { return buf_.empty() ? nullptr : &buf_[0]; }

    // ---- 标量 ----
    // 整数统一走模板 (按有无符号选 zigzag) ，避免 int/long/size_t 重载歧义
    template <class T>
    typename std::enable_if<std::is_integral<T>::value &&
                            !std::is_same<T, bool>::value, void>::type
    put(uint32_t id, T v) {
        putTag(id, W_VARINT);
        putVarint(buf_, VarintCodec<T>::enc(v));
    }

    void put(uint32_t id, bool v) {
        putTag(id, W_VARINT);
        putVarint(buf_, v ? 1u : 0u);
    }

    void put(uint32_t id, float v) {
        putTag(id, W_32BIT);
        uint32_t u = 0; std::memcpy(&u, &v, 4);
        pushLE(u, 4);
    }
    void put(uint32_t id, double v) {
        putTag(id, W_64BIT);
        uint64_t u = 0; std::memcpy(&u, &v, 8);
        pushLE(u, 8);
    }
    void put(uint32_t id, const std::string& v) {
        putLen(id, reinterpret_cast<const uint8_t*>(v.data()), v.size());
    }
    void putBytes(uint32_t id, const void* p, size_t n) {
        putLen(id, static_cast<const uint8_t*>(p), n);
    }

    // ---- 数值数组 (packed：tag 只出现一次) ----
    template <class T>
    void putPacked(uint32_t id, const T* p, size_t n) {
        putTag(id, W_LEN);
        const size_t pos = buf_.size();
        buf_.insert(buf_.end(), 5, 0);               // 预留长度
        for (size_t i = 0; i < n; ++i) putElem(p[i]);
        backfill(pos);
    }

    // ---- 嵌套结构：写长度前缀，内容由调用方继续往同一个 writer 里写 ----
    class Scope {
    public:
        Scope(MsgWriter& w, uint32_t id) : w_(w), pos_(0) {
            w_.putTag(id, W_LEN);
            pos_ = w_.buf_.size();
            w_.buf_.insert(w_.buf_.end(), 5, 0);
        }
        ~Scope() { w_.backfill(pos_); }
    private:
        Scope(const Scope&);
        Scope& operator=(const Scope&);
        MsgWriter& w_;
        size_t     pos_;
    };

private:
    void putTag(uint32_t id, uint8_t wire) {
        putVarint(buf_, (static_cast<uint64_t>(id) << 3) | wire);
    }
    void putLen(uint32_t id, const uint8_t* p, size_t n) {
        putTag(id, W_LEN);
        putVarint(buf_, n);
        if (n) buf_.insert(buf_.end(), p, p + n);
    }
    void pushLE(uint64_t u, int bytes) {
        for (int i = 0; i < bytes; ++i) buf_.push_back(static_cast<uint8_t>(u >> (i * 8)));
    }

    void putElem(int32_t v)  { putVarint(buf_, zigzag32(v)); }
    void putElem(int64_t v)  { putVarint(buf_, zigzag64(v)); }
    void putElem(uint32_t v) { putVarint(buf_, v); }
    void putElem(uint64_t v) { putVarint(buf_, v); }
    void putElem(float v)    { uint32_t u; std::memcpy(&u, &v, 4); pushLE(u, 4); }
    void putElem(double v)   { uint64_t u; std::memcpy(&u, &v, 8); pushLE(u, 8); }

    // 回填 pos 处预留的 5 字节长度
    void backfill(size_t pos) {
        const size_t len = buf_.size() - pos - 5;
        uint8_t tmp[5];
        size_t n = 0, t = len;
        do { tmp[n++] = static_cast<uint8_t>(t) | 0x80u; t >>= 7; } while (t);
        tmp[n - 1] &= 0x7Fu;
        if (n != 5) std::memmove(&buf_[pos + n], &buf_[pos + 5], len);
        std::memcpy(&buf_[pos], tmp, n);
        buf_.resize(buf_.size() - (5 - n));
    }

    std::vector<uint8_t> buf_;
};

// ============================================================================
//  MsgReader —— 构造时把 TLV 扫成条目表；get 按字段号拉取
//
//  拉取式 (而不是分派式) 的好处：缓冲区里多出来的号 (新版本字段) 自然被忽略，
//  向前兼容不需要写任何额外代码。
// ============================================================================
class MsgReader {
public:
    MsgReader() : p_(nullptr), n_(0), ok_(true) {}
    MsgReader(const void* p, size_t n) : p_(static_cast<const uint8_t*>(p)), n_(n), ok_(true) { parse(); }

    bool ok() const { return ok_; }
    size_t count() const { return ents_.size(); }

    // ---- 标量 ----
    template <class T>
    typename std::enable_if<std::is_integral<T>::value &&
                            !std::is_same<T, bool>::value, bool>::type
    get(uint32_t id, T& v) {
        const Entry* e = find(id, W_VARINT);
        if (!e) return false;
        size_t off = 0;
        uint64_t u = 0;
        if (!getVarint(e->ptr, e->len, off, u)) return false;
        v = VarintCodec<T>::dec(u);
        return true;
    }

    bool get(uint32_t id, bool& v) {
        uint64_t u = 0;
        if (!getU(id, W_VARINT, u)) return false;
        v = (u != 0);
        return true;
    }
    bool get(uint32_t id, float& v) {
        const Entry* e = find(id, W_32BIT);
        if (!e || e->len != 4) return false;
        uint32_t u = 0;
        for (int i = 0; i < 4; ++i) u |= static_cast<uint32_t>(e->ptr[i]) << (i * 8);
        std::memcpy(&v, &u, 4);
        return true;
    }
    bool get(uint32_t id, double& v) {
        const Entry* e = find(id, W_64BIT);
        if (!e || e->len != 8) return false;
        uint64_t u = 0;
        for (int i = 0; i < 8; ++i) u |= static_cast<uint64_t>(e->ptr[i]) << (i * 8);
        std::memcpy(&v, &u, 8);
        return true;
    }
    bool get(uint32_t id, std::string& v) {
        const Entry* e = find(id, W_LEN);
        if (!e) return false;
        v.assign(reinterpret_cast<const char*>(e->ptr), e->len);
        return true;
    }
    bool getBytes(uint32_t id, const uint8_t*& p, size_t& n) {
        const Entry* e = find(id, W_LEN);
        if (!e) return false;
        p = e->ptr; n = e->len;
        return true;
    }

    // ---- 嵌套 ----
    bool sub(uint32_t id, MsgReader& child) const {
        const Entry* e = find(id, W_LEN);
        if (!e) return false;
        child.reset(e->ptr, e->len);
        return child.ok();
    }

    // ---- 同号多次出现 (结构体数组) ----
    size_t countOf(uint32_t id) const {
        size_t c = 0;
        for (size_t i = 0; i < ents_.size(); ++i)
            if (ents_[i].id == id && ents_[i].wire == W_LEN) ++c;
        return c;
    }
    bool subAt(uint32_t id, size_t k, MsgReader& child) const {
        size_t seen = 0;
        for (size_t i = 0; i < ents_.size(); ++i) {
            if (ents_[i].id != id || ents_[i].wire != W_LEN) continue;
            if (seen++ != k) continue;
            child.reset(ents_[i].ptr, ents_[i].len);
            return child.ok();
        }
        return false;
    }

    // ---- 数值数组 ----
    template <class T>
    bool getPacked(uint32_t id, std::vector<T>& out) {
        const Entry* e = find(id, W_LEN);
        if (!e) return false;
        out.clear();
        size_t off = 0;
        while (off < e->len) {
            T v;
            if (!getElem(e->ptr, e->len, off, v)) return false;
            out.push_back(v);
        }
        return true;
    }

private:
    struct Entry { uint32_t id; uint8_t wire; const uint8_t* ptr; size_t len; };

    void reset(const void* p, size_t n) {
        p_ = static_cast<const uint8_t*>(p); n_ = n; ok_ = true; ents_.clear();
        parse();
    }

    void parse() {
        size_t off = 0;
        while (off < n_) {
            uint64_t tag = 0;
            if (!getVarint(p_, n_, off, tag)) { ok_ = false; return; }
            Entry e;
            e.id   = static_cast<uint32_t>(tag >> 3);
            e.wire = static_cast<uint8_t>(tag & 7u);
            switch (e.wire) {
            case W_VARINT: {
                size_t o2 = off; uint64_t dummy = 0;
                if (!getVarint(p_, n_, o2, dummy)) { ok_ = false; return; }
                e.ptr = p_ + off; e.len = o2 - off; off = o2;
                break;
            }
            case W_64BIT:
                if (off + 8 > n_) { ok_ = false; return; }
                e.ptr = p_ + off; e.len = 8; off += 8;
                break;
            case W_32BIT:
                if (off + 4 > n_) { ok_ = false; return; }
                e.ptr = p_ + off; e.len = 4; off += 4;
                break;
            case W_LEN: {
                uint64_t l = 0;
                if (!getVarint(p_, n_, off, l)) { ok_ = false; return; }
                if (l > n_ || off + l > n_) { ok_ = false; return; }
                e.ptr = p_ + off; e.len = static_cast<size_t>(l); off += e.len;
                break;
            }
            default:
                ok_ = false; return;                 // 未知 wire type：整条判坏
            }
            ents_.push_back(e);
        }
    }

    const Entry* find(uint32_t id, uint8_t wire) const {
        for (size_t i = 0; i < ents_.size(); ++i)
            if (ents_[i].id == id && ents_[i].wire == wire) return &ents_[i];
        return nullptr;
    }

    bool getU(uint32_t id, uint8_t wire, uint64_t& out) const {
        const Entry* e = find(id, wire);
        if (!e) return false;
        size_t off = 0;
        return getVarint(e->ptr, e->len, off, out);
    }

    bool getElem(const uint8_t* p, size_t n, size_t& off, int32_t& v) const {
        uint64_t u = 0; if (!getVarint(p, n, off, u)) return false;
        v = unzigzag32(static_cast<uint32_t>(u)); return true;
    }
    bool getElem(const uint8_t* p, size_t n, size_t& off, int64_t& v) const {
        uint64_t u = 0; if (!getVarint(p, n, off, u)) return false;
        v = unzigzag64(u); return true;
    }
    bool getElem(const uint8_t* p, size_t n, size_t& off, uint32_t& v) const {
        uint64_t u = 0; if (!getVarint(p, n, off, u)) return false;
        v = static_cast<uint32_t>(u); return true;
    }
    bool getElem(const uint8_t* p, size_t n, size_t& off, uint64_t& v) const {
        return getVarint(p, n, off, v);
    }
    bool getElem(const uint8_t* p, size_t n, size_t& off, float& v) const {
        if (off + 4 > n) return false;
        uint32_t u = 0;
        for (int i = 0; i < 4; ++i) u |= static_cast<uint32_t>(p[off + i]) << (i * 8);
        off += 4; std::memcpy(&v, &u, 4); return true;
    }
    bool getElem(const uint8_t* p, size_t n, size_t& off, double& v) const {
        if (off + 8 > n) return false;
        uint64_t u = 0;
        for (int i = 0; i < 8; ++i) u |= static_cast<uint64_t>(p[off + i]) << (i * 8);
        off += 8; std::memcpy(&v, &u, 8); return true;
    }

    const uint8_t* p_;
    size_t         n_;
    bool           ok_;
    std::vector<Entry> ents_;
};

// ============================================================================
//  访问者：把 bus_visit 接到 Writer / Reader
//     v(id, member)     标量 / string
//     v.msg(id, sub)    嵌套结构
//     v.arr(id, vec)    数值数组 (vector<int32_t> 之类) 
//     v.arrMsg(id, vec) 结构体数组
// ============================================================================
struct EncodeVisitor {
    MsgWriter& w;
    explicit EncodeVisitor(MsgWriter& mw) : w(mw) {}

    template <class T>
    void operator()(uint32_t id, const T& v) { w.put(id, v); }

    template <class T>
    void msg(uint32_t id, const T& inner) {
        MsgWriter::Scope s(w, id);
        EncodeVisitor ev(w);
        inner.bus_visit(ev);
    }

    template <class T>
    void arr(uint32_t id, const std::vector<T>& vec) {
        w.putPacked(id, vec.empty() ? static_cast<const T*>(nullptr) : &vec[0], vec.size());
    }

    template <class T>
    void arrMsg(uint32_t id, const std::vector<T>& vec) {
        for (size_t i = 0; i < vec.size(); ++i) msg(id, vec[i]);
    }
};

struct DecodeVisitor {
    MsgReader& r;
    explicit DecodeVisitor(MsgReader& mr) : r(mr) {}

    template <class T>
    void operator()(uint32_t id, T& v) { r.get(id, v); }

    template <class T>
    void msg(uint32_t id, T& inner) {
        MsgReader child;
        if (!r.sub(id, child)) return;          // 字段缺失：保留默认值
        DecodeVisitor dv(child);
        inner.bus_visit(dv);
    }

    template <class T>
    void arr(uint32_t id, std::vector<T>& vec) { r.getPacked(id, vec); }

    template <class T>
    void arrMsg(uint32_t id, std::vector<T>& vec) {
        vec.clear();
        const size_t n = r.countOf(id);
        for (size_t i = 0; i < n; ++i) {
            MsgReader child;
            if (!r.subAt(id, i, child)) break;
            T e;
            DecodeVisitor dv(child);
            e.bus_visit(dv);
            vec.push_back(e);
        }
    }
};

// ============================================================================
//  信封：每条消息都带 type_id，接收端据此决定解成哪个结构体
//    field 1 (varint) : msg_type
//    field 2 (len)    : 业务体 (嵌套 TLV，内部字段号从 1 重新开始) 
//
//  ★ 序列化没有"自识别"能力，这个 type 字段不可省：
//    TLV 字节与任意业务字节没有区分特征，接收端无法靠内容猜类型。
//     (压缩可以省，因为 zstd 帧头自带 magic；序列化不行。) 
// ============================================================================
static const uint32_t ENV_TYPE = 1;
static const uint32_t ENV_BODY = 2;

// 编码：out 由调用方复用，避免每条消息一次堆分配
template <class T>
inline size_t encodeMsg(uint32_t type, const T& msg, std::vector<uint8_t>& out) {
    MsgWriter w;
    w.put(ENV_TYPE, type);
    {
        MsgWriter::Scope s(w, ENV_BODY);   // 长度前缀由 Scope 析构时回填
        EncodeVisitor ev(w);
        msg.bus_visit(ev);
    }
    out.assign(w.data(), w.data() + w.size());
    return out.size();
}

// 解码：type 不符或结构损坏都返回 false (调用方据此丢弃整条) 
template <class T>
inline bool decodeMsg(uint32_t expectType, const void* p, size_t n, T& msg) {
    MsgReader r(p, n);
    if (!r.ok()) return false;                 // 结构性损坏
    uint32_t type = 0;
    if (!r.get(ENV_TYPE, type)) return false;  // 连信封都没有
    if (type != expectType) return false;      // 不是我要的类型
    MsgReader body;
    if (!r.sub(ENV_BODY, body)) return false;  // 业务体缺失
    DecodeVisitor dv(body);
    msg.bus_visit(dv);
    return body.ok();
}

// 诊断用：只读 type，不解析业务体 (排障打日志用) 
inline bool peekType(const void* p, size_t n, uint32_t& type) {
    MsgReader r(p, n);
    return r.ok() && r.get(ENV_TYPE, type);
}

} // namespace bus