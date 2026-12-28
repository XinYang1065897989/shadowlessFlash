// FECConfig.cxx
#include "FECConfig.h"

// ============================================================
// C++11 规定：static constexpr 成员被 ODR-use 时需要类外定义
//
// 常见 ODR-use 场景：
//   - 按引用传递给模板函数 (如 Logger 的 log_dispatch) 
//   - 取地址 (&FECConfig::DATA_K) 
//   - 绑定到 const 引用
//
// 这份定义只在一个 TU 中存在，保证链接时能找到符号
// ============================================================

// ---- FECConfig 类的 static constexpr 成员 ----
constexpr FECConfig::FECProfileId FECConfig::currentProfile;
constexpr int         FECConfig::profileId;
constexpr const char* FECConfig::profileName;

constexpr int         FECConfig::DATA_K;
constexpr int         FECConfig::REDUNDANT_M;
constexpr int         FECConfig::ACTUAL_N;
constexpr int         FECConfig::BATCH_SIZE;

constexpr int         FECConfig::MAX_DATA_K;
constexpr int         FECConfig::MAX_REDUNDANT_M;

constexpr size_t      FECConfig::SYMBOL_SIZE;
constexpr size_t      FECConfig::BLOCK_BUFFER_SIZE;

constexpr int         FECConfig::K_MIN;
constexpr int         FECConfig::MAX_WAIT_US;
constexpr int         FECConfig::FEC_TIMEOUT_US;
constexpr int         FECConfig::RETRY_TIMEOUT_US;
constexpr int         FECConfig::RETRY_INTERVAL_US;
constexpr int         FECConfig::DEAD_TIMEOUT_US;
constexpr int         FECConfig::MAX_RETRY_COUNT;
constexpr uint64_t    FECConfig::WAL_RETAIN_MSGS;      // ★ P1-2

constexpr uint8_t     FECConfig::PROTOCOL_VERSION;

// ============================================================
// namespace 作用域的 constexpr 变量 (FEC_PROFILES / FEC_CFG 等) 
//   - C++11 中 constexpr 隐含 const，默认内部链接
//   - 每个 TU 会有独立副本，不需要类外定义
//   - 上面只定义类的 static constexpr 成员
// ============================================================