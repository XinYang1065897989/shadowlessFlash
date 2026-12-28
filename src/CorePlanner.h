// CorePlanner.h
#pragma once

#include <atomic>
#include <mutex>
#include <string>
#include <vector>
#include <unordered_map>
#include <unordered_set>
#include <algorithm>
#include <sstream>
#include <iostream>
#include <thread>

// ============================================================
// 线程角色
//   角色决定优先级。独占角色每个实例拿 1 核；
//   池化角色整池共享 N 核。
// ============================================================
enum class CoreRole {
    // ---- 独占角色 (每个实例 1 核)  ----
    PUBLISHER,          // 优先级 100
    UDP_RECV,           // 90
    COMMITTER,          // 90
    PHYSICAL_EXECUTOR,  // 90
    DATAFETCHER,        // 80
    PROCESSOR,          // 80
    SENDER,             // 80
    WRITER,             // 70
    WAL,                // 70
    DISPATCHER,         // 70
    CONSUMER,           // 60

    // ---- 池化角色 (整池共享 N 核)  ----
    ENCODER_POOL,       // 50
    DECODE_POOL,        // 40
    BACKGROUND_POOL,    // 30
    TCP_RETRANS_POOL,   // [P1-4] 发送端 TCP 重传 worker 池

    NONE,               // 0 (不绑) 
};

const char* roleName(CoreRole role);
int         rolePriority(CoreRole role);

// ============================================================
// CorePlanner —— 进程级单例
//
// SMT 感知：
//   初始化时读取 CPU 拓扑，识别哪些逻辑核共享物理核。
//   分配时优先让独占角色拿到"完全空闲的物理核"的主逻辑核，
//   避免两个关键角色共享同一个物理核。
//
// 关键不变量：
//   - 同一个 tag 重复调用 acquire* 返回同一结果 (幂等) 
//   - 池化角色按 role 缓存，避免多实例撞核
//   - 资源不足时低优先级角色退化为不绑，不会崩溃
// ============================================================
class CorePlanner {
public:
    struct Config {
        int total_cores = 0; // 0 = auto(hardware_concurrency)
        std::vector<int> reserved_cores; // 留白核
        std::vector<int> domain_cores; // 限定核范围，空 = 全部
        int encoder_pool_size = 8;
        int decode_pool_size = 8;
        int background_pool_size = 2;
        int tcp_retrans_pool_size = 4; // [P1-4] 新增
        int exclusive_reserve = 4;
        // 是否启用 SMT 感知
        bool smt_aware = true;
    };

    static CorePlanner& instance();
    void init(const Config& cfg);
    void initDefault();

    // ============================================================
    // [D1-1] parseCpuList 提升为公开静态接口 (原在 .cxx 匿名命名空间) 
    // 原委：物理核域分割 ([D1]) 需要两个 main 把环境变量
    //  (如 TX_CORE_DOMAIN="1-6,16-22") 解析成 cfg.domain_cores。
    // 解析逻辑 CorePlanner.cxx 里本来就有，但藏在匿名命名空间，
    // 外部拿不到——机制存在、接口未开，等于没有。
    // 原理：纯函数、无状态，移出匿名命名空间不改变任何行为与性能；
    // detectSMTTopology 的调用点同步改为 CorePlanner::parseCpuList。
    // ============================================================
    static std::vector<int> parseCpuList(const std::string& s);

    // 独占角色：返回分配到的逻辑核编号；-1 = 未绑定
    int acquireExclusive(CoreRole role, const std::string& tag);

    // ★ FIX (F3): 独占整个物理核 (含 SMT 兄弟核) 。
    // 用于必须独占物理核的角色 (如 UDP_RECV) ，避免兄弟核
    // 被其它角色占用导致流水线争抢。
    // 返回值：物理核的主逻辑核编号；-1 = 失败。
    // 成功后，物理核的所有逻辑核都标记为 used。
    int acquirePhysicalCore(CoreRole role, const std::string& tag);

    // 池化角色：返回一组逻辑核编号；空 = 未绑定
    std::vector<int> acquirePool(CoreRole role, const std::string& tag);

    // 归还 (用于动态创建的线程) 
    void release(CoreRole role, const std::string& tag);

    // 查询：给定角色当前还能分配多少核
    int availableFor(CoreRole role) const;

    // 调试：打印当前分配
    void dump(std::ostream& os) const;

    bool initialized() const { return initialized_; }

private:
    CorePlanner() = default;
    CorePlanner(const CorePlanner&) = delete;
    CorePlanner& operator=(const CorePlanner&) = delete;

    int poolBudgetOf(CoreRole role) const;
    static std::vector<std::vector<int>> detectSMTTopology(int max_cpus);
    int allocLogicalCore();

    mutable std::mutex mu_;
    Config cfg_;
    std::unordered_map<int, std::vector<int>> assigned_exclusive_; // role(int) → cores
    std::unordered_map<int, std::vector<int>> assigned_pool_;       // role(int) → cores
    std::unordered_map<std::string, int> tag_to_core_;
    std::unordered_map<std::string, std::vector<int>> tag_to_siblings_;
    bool initialized_ = false;
    std::vector<std::vector<int>> physical_cores_; // [物理核][逻辑核列表]
    std::unordered_set<int> used_cores_;           // 已分配的逻辑核编号
};