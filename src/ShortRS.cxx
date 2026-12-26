// shortRS.cxx
#include "ShortRS.h"

#include <stdexcept>
#include <cstring>
#include <algorithm>

namespace shortrs {

// ============================================================
// GF(256) 表定义 + 初始化
// ============================================================
uint8_t g_gf_exp[512];
uint8_t g_gf_log[256];

namespace {

struct GfInit {
    GfInit() {
        uint16_t x = 1;
        for (int i = 0; i < 255; ++i) {
            g_gf_exp[i] = static_cast<uint8_t>(x);
            g_gf_log[x] = static_cast<uint8_t>(i);
            x <<= 1;
            if (x & 0x100) x ^= 0x11d;
        }
        // 双倍长度，避免每次 gf_mul 做取模
        for (int i = 255; i < 512; ++i) {
            g_gf_exp[i] = g_gf_exp[i - 255];
        }
        g_gf_log[0] = 0;  // log(0) 未定义，占位
    }
};

// 全局静态对象：在任何 main 之前初始化，
// 早于任何 ShortRS 实例的构造和使用。
const GfInit g_gf_init;

} // anonymous namespace

// ============================================================
// 构造：生成 Cauchy 编码矩阵
//   P[i][j] = 1 / (x_i XOR y_j)
//   x_i = i           (i = 0..m-1)
//   y_j = m + j       (j = 0..k-1)
//   x_i ∈ [0, m), y_j ∈ [m, m+k)，所以 x_i != y_j，分母非零
// ============================================================
ShortRS::ShortRS(int k, int m) : k_(k), m_(m) {
    if (k <= 0 || m <= 0) {
        throw std::invalid_argument("ShortRS: k and m must be positive");
    }
    if (k + m > 256) {
        throw std::invalid_argument("ShortRS: k + m must be <= 256");
    }

    enc_mat_.assign(m_, std::vector<uint8_t>(k_, 0));
    for (int i = 0; i < m_; ++i) {
        for (int j = 0; j < k_; ++j) {
            uint8_t x = static_cast<uint8_t>(i);
            uint8_t y = static_cast<uint8_t>(m_ + j);
            uint8_t denom = x ^ y;
            enc_mat_[i][j] = gf_inv(denom);
        }
    }
}

ShortRS::~ShortRS() = default;

// ============================================================
// 解码（擦除解码）
//   codeword: [K 数据][M 冗余]，原地修改
//   erasures: 丢失位置（0..K-1 数据，K..K+M-1 冗余）
//
//   算法：
//     1. 收集数据擦除位置 E，未丢失的冗余位置 T
//     2. 对每个 t ∈ T，构造方程：
//          Σ_{j∈E} data[j] * P[t][j] = parity[t] XOR Σ_{j∉E} data[j] * P[t][j]
//     3. 取前 |E| 个方程，解 |E|×|E| 方程组（高斯消元）
//     4. 回代写出恢复的数据
// ============================================================
bool ShortRS::decode(uint8_t* codeword, const std::vector<int>& erasures) const {
    if (erasures.empty()) return true;
    if (static_cast<int>(erasures.size()) > m_) return false;

    // [OPT] 取出预计算表一次，后续循环内 O(1) 查表
    const uint8_t (*mul_tbl)[256] = gf_mul_table();

    // 标记擦除位置
    std::vector<bool> is_erased(n(), false);
    std::vector<int> data_erasure;
    for (int e : erasures) {
        if (e < 0 || e >= n()) return false;
        if (is_erased[e]) continue;   // 去重
        is_erased[e] = true;
        if (e < k_) data_erasure.push_back(e);
    }

    const int e = static_cast<int>(data_erasure.size());
    if (e == 0) return true;          // 只丢冗余，数据完好

    // 未丢失的冗余位置
    std::vector<int> avail_parity;
    avail_parity.reserve(m_);
    for (int i = 0; i < m_; ++i) {
        if (!is_erased[k_ + i]) avail_parity.push_back(i);
    }
    if (static_cast<int>(avail_parity.size()) < e) return false;

    // 构造 e×e 方程组
    //   A[row][col] = P[avail_parity[row]][data_erasure[col]]
    //   b[row] = parity[avail_parity[row]] XOR Σ_{j∉E} data[j] * P[avail_parity[row]][j]
    std::vector<std::vector<uint8_t>> A(e, std::vector<uint8_t>(e, 0));
    std::vector<uint8_t> b(e, 0);

    for (int row = 0; row < e; ++row) {
        const int t = avail_parity[row];
        const uint8_t* P_row = enc_mat_[t].data();

        for (int col = 0; col < e; ++col) {
            A[row][col] = P_row[data_erasure[col]];
        }

        uint8_t rhs = codeword[k_ + t];
        for (int j = 0; j < k_; ++j) {
            if (is_erased[j]) continue;
            rhs ^= mul_tbl[P_row[j]][codeword[j]];
        }
        b[row] = rhs;
    }

    // 高斯消元（带部分选主元）
    for (int col = 0; col < e; ++col) {
        int pivot = -1;
        for (int row = col; row < e; ++row) {
            if (A[row][col] != 0) { pivot = row; break; }
        }
        if (pivot < 0) return false;   // 矩阵奇异（Cauchy 矩阵理论不会）

        if (pivot != col) {
            std::swap(A[pivot], A[col]);
            std::swap(b[pivot], b[col]);
        }

        // 归一化主元行
        const uint8_t inv = gf_inv(A[col][col]);
        for (int j = col; j < e; ++j) {
            A[col][j] = mul_tbl[A[col][j]][inv];
        }
        b[col] = mul_tbl[b[col]][inv];

        // 消去其他行
        for (int row = 0; row < e; ++row) {
            if (row == col) continue;
            const uint8_t factor = A[row][col];
            if (factor == 0) continue;
            for (int j = col; j < e; ++j) {
                A[row][j] ^= mul_tbl[factor][A[col][j]];
            }
            b[row] ^= mul_tbl[factor][b[col]];
        }
    }

    // 回代：b[col] 是 data_erasure[col] 的值
    for (int col = 0; col < e; ++col) {
        codeword[data_erasure[col]] = b[col];
    }

    return true;
}

} // namespace shortrs