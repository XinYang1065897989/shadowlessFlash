// shortRS.h
#pragma once

#include <cstdint>
#include <vector>

namespace shortrs {

// ============================================================
// GF(256) 表（extern 声明，定义在 shortRS.cxx）
// 多项式 0x11d (x^8 + x^4 + x^3 + x^2 + 1)，本原元 α = 2
// ============================================================
extern uint8_t g_gf_exp[512];   // 双倍长度，避免取模
extern uint8_t g_gf_log[256];

// ---- 内联 GF 运算（热路径） ----
inline uint8_t gf_mul(uint8_t a, uint8_t b) {
    if (a == 0 || b == 0) return 0;
    return g_gf_exp[g_gf_log[a] + g_gf_log[b]];
}

inline uint8_t gf_inv(uint8_t a) {
    // a != 0 时有效
    return g_gf_exp[255 - g_gf_log[a]];
}

// ============================================================
// [OPT] 预计算 gf_mul 表：tbl[a][b] = gf_mul(a, b)
//   把 gf_mul 的"2 次表查找 + 1 次分支"降为"1 次表查找"。
//   解码时 gf_mul 的调用频率约 M×K 次/字节位置，256 字节位置/block，
//   单次节省约 5~10 cycle。
//
//   函数内 static 保证首次调用时构造，晚于 g_gf_init，
//   避免跨 TU 静态初始化顺序问题（与 NetSender::get_half_tables 同模式）。
//   内存 64KB，只读，全进程一份。
// ============================================================
inline const uint8_t (*gf_mul_table())[256] {
    static const uint8_t (*tbl)[256] = []() -> const uint8_t (*)[256] {
        static uint8_t t[256][256];
        for (int a = 0; a < 256; ++a) {
            for (int b = 0; b < 256; ++b) {
                t[a][b] = gf_mul(static_cast<uint8_t>(a),
                                 static_cast<uint8_t>(b));
            }
        }
        return t;
    }();
    return tbl;
}

// ============================================================
// ShortRS —— 短 RS 擦除码（系统码，Cauchy 矩阵，GF(256)）
//
// 数据布局：codeword[0..k) = 数据，codeword[k..k+m) = 冗余
// 编码矩阵：Cauchy 矩阵 P[i][j] = 1 / (i XOR (m+j))
//   i ∈ [0, m)，j ∈ [0, k)
//   任意 m×m 子矩阵可逆 → 任意 ≤ m 个擦除可恢复
//
// 注：需要保证 g_gf_exp / g_gf_log 在 ShortRS 使用前已初始化。
//     g_gf_exp 的初始化由 shortRS.cxx 内的静态对象完成，
//     在所有 main 之前构造，早于任何 ShortRS 实例。
// ============================================================
class ShortRS {
public:
    ShortRS(int k, int m);
    ~ShortRS();

    ShortRS(const ShortRS&) = delete;
    ShortRS& operator=(const ShortRS&) = delete;

    // ---- 编码（内联，热路径）：data[k] → parity[m] ----
    inline void encode(const uint8_t* data, uint8_t* parity) const {
        for (int i = 0; i < m_; ++i) {
            uint8_t sum = 0;
            const uint8_t* row = enc_mat_[i].data();
            for (int j = 0; j < k_; ++j) {
                sum ^= gf_mul(row[j], data[j]);
            }
            parity[i] = sum;
        }
    }

    // ---- 解码（非内联，代码量大）：擦除解码 ----
    //   codeword: [K 数据][M 冗余]，原地修改
    //   erasures: 丢失位置列表，大小 ≤ m
    //   返回 true 表示成功，codeword 中被擦除位置被恢复
    bool decode(uint8_t* codeword, const std::vector<int>& erasures) const;

    int k() const { return k_; }
    int m() const { return m_; }
    int n() const { return k_ + m_; }

    // [P0-1] 返回编码矩阵第 i 行的首地址（k 个 uint8_t）
    //   用于编码器直接读矩阵元素，避免每字节访问 enc_mat_[i][j] 的 vector 间接
    //   返回值指向 rs_encoder_ 内部存储，生命周期跟 ShortRS 实例绑定
    inline const uint8_t* mat_row(int i) const {
        return enc_mat_[i].data();
    }

private:
    int k_;
    int m_;
    std::vector<std::vector<uint8_t>> enc_mat_;  // m × k
};

} // namespace shortrs