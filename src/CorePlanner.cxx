// CorePlanner.cxx
#include "CorePlanner.h"
#include "Logger.h"

#include <fstream>
#include <set>
#include <cstdlib>
#include <cstring>

// ============================================================
// 角色元数据
// ============================================================
const char* roleName(CoreRole role) {
    switch (role) {
        case CoreRole::PUBLISHER:          return "PUBLISHER";
        case CoreRole::UDP_RECV:           return "UDP_RECV";
        case CoreRole::COMMITTER:          return "COMMITTER";
        case CoreRole::PHYSICAL_EXECUTOR:  return "PHYSICAL_EXECUTOR";
        case CoreRole::DATAFETCHER:        return "DATAFETCHER";
        case CoreRole::PROCESSOR:          return "PROCESSOR";
        case CoreRole::SENDER:             return "SENDER";
        case CoreRole::WRITER:             return "WRITER";
        case CoreRole::WAL:                return "WAL";
        case CoreRole::DISPATCHER:         return "DISPATCHER";
        case CoreRole::CONSUMER:           return "CONSUMER";
        case CoreRole::ENCODER_POOL:       return "ENCODER_POOL";
        case CoreRole::DECODE_POOL:        return "DECODE_POOL";
        case CoreRole::BACKGROUND_POOL:    return "BACKGROUND_POOL";
        case CoreRole::TCP_RETRANS_POOL:   return "TCP_RETRANS";
        case CoreRole::NONE:               return "NONE";
    }
    return "UNKNOWN";
}

int rolePriority(CoreRole role) {
    switch (role) {
        case CoreRole::PUBLISHER:          return 100;
        case CoreRole::UDP_RECV:           return 90;
        case CoreRole::COMMITTER:          return 90;
        case CoreRole::PHYSICAL_EXECUTOR:  return 90;
        case CoreRole::DATAFETCHER:        return 80;
        case CoreRole::PROCESSOR:          return 80;
        case CoreRole::SENDER:             return 80;
        case CoreRole::WRITER:             return 70;
        case CoreRole::WAL:                return 70;
        case CoreRole::DISPATCHER:         return 70;
        case CoreRole::CONSUMER:           return 60;
        case CoreRole::ENCODER_POOL:       return 50;
        case CoreRole::DECODE_POOL:        return 40;
        case CoreRole::BACKGROUND_POOL:    return 30;
        case CoreRole::TCP_RETRANS_POOL:   return 75;   // 介于 SENDER(80) 和 WRITER(70)
        case CoreRole::NONE:               return 0;
    }
    return 0;
}

// ============================================================
// 单例
// ============================================================
CorePlanner& CorePlanner::instance() {
    static CorePlanner inst;
    return inst;
}

void CorePlanner::initDefault() {
    Config cfg;
    cfg.reserved_cores       = {0};
    cfg.encoder_pool_size    = 8;
    cfg.decode_pool_size     = 8;
    cfg.background_pool_size = 2;
    cfg.exclusive_reserve    = 4;
    cfg.smt_aware            = true;
    init(cfg);
}
// ============================================================
// SMT 拓扑检测
//   读取 /sys/devices/system/cpu/cpuN/topology/thread_siblings_list
//   解析形如 "0,8" 或 "0-1" 或 "0,8,16,24" 的列表
//   失败时退化为"每个逻辑核独立"
// ============================================================
// ============================================================
// [D1-2] parseCpuList —— 由匿名命名空间提升为公开静态方法
// 原实现原样搬入，唯一改动是作用域与链接 (见 [D1-1]) 。
// 解析格式不变：支持 "0-6,16-22" (逗号分隔 + 区间写法) ，
// 兼容 "0,8"、"0-1" 等 sysfs thread_siblings_list 的所有形态。
// ============================================================
std::vector<int> CorePlanner::parseCpuList(const std::string& s) {
    std::vector<int> result;
    size_t start = 0;
    while (start < s.size()) {
        size_t comma = s.find(',', start);
        std::string token = (comma == std::string::npos) ? s.substr(start)
                                                        : s.substr(start, comma - start);
        size_t dash = token.find('-');
        if (dash != std::string::npos) {
            int a = std::atoi(token.substr(0, dash).c_str());
            int b = std::atoi(token.substr(dash + 1).c_str());
            if (a > b) std::swap(a, b);
            for (int i = a; i <= b; ++i) result.push_back(i);
        } else if (!token.empty()) {
            result.push_back(std::atoi(token.c_str()));
        }
        if (comma == std::string::npos) break;
        start = comma + 1;
    }
    return result;
}

std::vector<std::vector<int>> CorePlanner::detectSMTTopology(int max_cpus) {
    std::vector<std::vector<int>> result;
    std::set<std::string> seen;
    for (int cpu = 0; cpu < max_cpus; ++cpu) {
        std::string path = "/sys/devices/system/cpu/cpu" + std::to_string(cpu)
                          + "/topology/thread_siblings_list";
        std::ifstream f(path);
        if (!f) continue;
        std::string line;
        std::getline(f, line);
        while (!line.empty() && (line.back() == '\n' || line.back() == '\r' || line.back() == ' ')) {
            line.pop_back();
        }
        if (line.empty()) continue;
        if (seen.count(line)) continue;
        seen.insert(line);
        // [D1-3] 调用点跟随迁移：匿名命名空间版本已删除
        auto siblings = CorePlanner::parseCpuList(line);
        if (!siblings.empty()) {
            result.push_back(siblings);
        }
    }
    std::sort(result.begin(), result.end(),
              [](const std::vector<int>& a, const std::vector<int>& b) {
                  return a.front() < b.front();
              });
    return result;
}

// ============================================================
// 从拓扑中分配一个逻辑核
//   策略：
//     1. 优先"完全空闲的物理核"，返回它的主逻辑核
//     2. 其次"部分空闲的物理核"，返回它的空闲逻辑核
//     3. 都没有 → -1
// ============================================================
int CorePlanner::allocLogicalCore() {
    // 第一轮：完全空闲的物理核
    for (auto& pc : physical_cores_) {
        bool any_used = false;
        for (int c : pc) {
            if (used_cores_.count(c)) { any_used = true; break; }
        }
        if (!any_used) {
            int core = pc.front();
            used_cores_.insert(core);
            return core;
        }
    }

    // 第二轮：部分空闲的物理核
    for (auto& pc : physical_cores_) {
        for (int c : pc) {
            if (!used_cores_.count(c)) {
                used_cores_.insert(c);
                return c;
            }
        }
    }

    return -1;
}

// ============================================================
// 初始化
// ============================================================
void CorePlanner::init(const Config& cfg) {
    std::lock_guard<std::mutex> lk(mu_);
    cfg_ = cfg;

    int hw = cfg_.total_cores;
    if (hw <= 0) {
        hw = (int)std::thread::hardware_concurrency();
        if (hw <= 0) hw = 1;
    }

    // ---- 构建物理核拓扑 ----
    if (cfg_.smt_aware) {
        physical_cores_ = detectSMTTopology(hw);
    }
    if (physical_cores_.empty()) {
        for (int i = 0; i < hw; ++i) {
            physical_cores_.push_back({i});
        }
    }

    // ---- 剔除保留核 ----
    auto is_reserved = [&](int c) {
        return std::find(cfg_.reserved_cores.begin(),
                         cfg_.reserved_cores.end(), c)
               != cfg_.reserved_cores.end();
    };

    // ---- 剔除不在 domain_cores 内的核 ----
    auto in_domain = [&](int c) {
        if (cfg_.domain_cores.empty()) return true;
        return std::find(cfg_.domain_cores.begin(),
                         cfg_.domain_cores.end(), c)
               != cfg_.domain_cores.end();
    };

    for (auto& pc : physical_cores_) {
        std::vector<int> filtered;
        for (int c : pc) {
            if (!is_reserved(c) && in_domain(c)) {
                filtered.push_back(c);
            }
        }
        pc = std::move(filtered);
    }
    physical_cores_.erase(
        std::remove_if(physical_cores_.begin(), physical_cores_.end(),
                       [](const std::vector<int>& pc) { return pc.empty(); }),
        physical_cores_.end());

    initialized_ = true;

    // ---- 打印拓扑 ----
    size_t total_logical = 0;
    for (auto& pc : physical_cores_) total_logical += pc.size();

    LOG_INFO("[CorePlanner] init: hw=%d physical_cores=%llu logical_cores=%llu "
             "encoder_pool=%d decode_pool=%d background_pool=%d reserve=%d smt_aware=%d",
             hw,
             (unsigned long long)physical_cores_.size(),
             (unsigned long long)total_logical,
             cfg_.encoder_pool_size,
             cfg_.decode_pool_size,
             cfg_.background_pool_size,
             cfg_.exclusive_reserve,
             cfg_.smt_aware ? 1 : 0);

    for (size_t i = 0; i < physical_cores_.size(); ++i) {
        std::string line = "[CorePlanner]   pc[" + std::to_string(i) + "]:";
        for (int c : physical_cores_[i]) {
            line += " " + std::to_string(c);
        }
        LOG_DEBUG("%s", line.c_str());
    }
}

// ============================================================
// 独占角色分配
// ============================================================
int CorePlanner::acquireExclusive(CoreRole role, const std::string& tag) {
    std::lock_guard<std::mutex> lk(mu_);
    if (!initialized_) return -1;

    auto tag_it = tag_to_core_.find(tag);
    if (tag_it != tag_to_core_.end()) {
        return tag_it->second;
    }

    int core = allocLogicalCore();
    if (core < 0) {
        LOG_WARN("[CorePlanner] no core for %s tag=%s",
                 roleName(role), tag.c_str());
        return -1;
    }

    assigned_exclusive_[(int)role].push_back(core);
    tag_to_core_[tag] = core;

    return core;
}

// ============================================================
// ★ FIX (F3): acquirePhysicalCore —— 独占整个物理核
//   场景：UDP_RECV 等关键路径角色必须独占物理核 (含 SMT 兄弟核) ，
//   否则兄弟核被其它角色占用会导致流水线争抢，吞吐下降。
//   行为：找第一个所有逻辑核都空闲的物理核，全部标记 used，
//   返回主逻辑核 (pc.front()) 作为绑定目标。
// ============================================================
int CorePlanner::acquirePhysicalCore(CoreRole role, const std::string& tag) {
    std::lock_guard<std::mutex> lk(mu_);
    if (!initialized_) return -1;

    auto tag_it = tag_to_core_.find(tag);
    if (tag_it != tag_to_core_.end()) {
        return tag_it->second;
    }

    for (auto& pc : physical_cores_) {
        bool any_used = false;
        for (int c : pc) {
            if (used_cores_.count(c)) { any_used = true; break; }
        }
        if (any_used) continue;

        for (int c : pc) used_cores_.insert(c);
        int primary = pc.front();
        assigned_exclusive_[(int)role].push_back(primary);
        tag_to_core_[tag] = primary;
        tag_to_siblings_[tag] = pc;          // ★ 新增：记录完整占用集合

        LOG_INFO("[CorePlanner] acquirePhysicalCore %s tag=%s → %d (独占物理核)",
                 roleName(role), tag.c_str(), primary);
        return primary;
    }

    LOG_WARN("[CorePlanner] no physical core for %s tag=%s",
             roleName(role), tag.c_str());
    return -1;
}

// ============================================================
// 池化角色分配
// ============================================================
int CorePlanner::poolBudgetOf(CoreRole role) const {
    switch (role) {
        case CoreRole::ENCODER_POOL:     return cfg_.encoder_pool_size;
        case CoreRole::DECODE_POOL:      return cfg_.decode_pool_size;
        case CoreRole::BACKGROUND_POOL:  return cfg_.background_pool_size;
        case CoreRole::TCP_RETRANS_POOL: return cfg_.tcp_retrans_pool_size;
        default: return 0;
    }
}

std::vector<int> CorePlanner::acquirePool(CoreRole role, const std::string& tag) {
    std::lock_guard<std::mutex> lk(mu_);
    if (!initialized_) return {};

    auto it = assigned_pool_.find((int)role);
    if (it != assigned_pool_.end()) {
        return it->second;   // 池按 role 缓存：先到者定核，后来者直接命中
    }

    int budget = poolBudgetOf(role);
    if (budget <= 0) return {};

    size_t total_logical = 0;
    for (auto& pc : physical_cores_) total_logical += pc.size();
    int used = (int)used_cores_.size();

    // ============================================================
    // [C4-1] exclusive_reserve 从"只打印"变"真执法"
    // 原委：500k/300k 两轮日志均自证
    //   "no core for pool TCP_RETRANS ... (available=0 reserve=4)"
    // ——reserve=4 只进了日志，从未参与 available 计算。池子 (encoder/
    // background) 与独占把核吃光后，最后一个来申请的 TCP_RETRANS
    // 必然拿 0，发送端重传 worker 无核漂移整个运行期。
    // 原理：available 扣除 reserve，给晚到的关键申请留白。
    // 定向豁免：TCP_RETRANS 自身不扣 (它就是 reserve 要保护的对象，
    // 否则它也被自己的预留挡在门外) 。其余池 (encoder/background) 
    // 不得再吃掉 reserve。available 可为负 → max(0,...) 已兜底。
    // ============================================================
    const int reserve = (role == CoreRole::TCP_RETRANS_POOL) ? 0 : cfg_.exclusive_reserve;
    int available = (int)total_logical - used - reserve;
    int actual = std::min(budget, std::max(0, available));

    if (actual <= 0) {
        LOG_WARN("[CorePlanner] no core for pool %s tag=%s (available=%d reserve=%d)",
                 roleName(role), tag.c_str(), available, cfg_.exclusive_reserve);
        return {};
    }

    std::vector<int> result;
    result.reserve(actual);
    for (int i = 0; i < actual; ++i) {
        int c = allocLogicalCore();
        if (c < 0) break;
        result.push_back(c);
    }
    assigned_pool_[(int)role] = result;

    std::string line = "[CorePlanner] pool " + std::string(roleName(role))
                       + " tag=" + tag + " → " + std::to_string(result.size()) + " cores:";
    for (int c : result) line += " " + std::to_string(c);
    LOG_INFO("%s", line.c_str());
    return result;
}

// ============================================================
// 归还 & 查询
// ============================================================
void CorePlanner::release(CoreRole role, const std::string& tag) {
    std::lock_guard<std::mutex> lk(mu_);
    auto tag_it = tag_to_core_.find(tag);
    if (tag_it == tag_to_core_.end()) return;
    int core = tag_it->second;

    // ★ 归还该 tag 占用的全部逻辑核 (独占物理核场景含 SMT 兄弟核) 
    auto sib_it = tag_to_siblings_.find(tag);

    if (sib_it != tag_to_siblings_.end()) {
        for (int c : sib_it->second) {
            used_cores_.erase(c);
        }
        tag_to_siblings_.erase(sib_it);
    } else {
        used_cores_.erase(core);   // 兜底 (不应走到) 
    }
    tag_to_core_.erase(tag_it);

    auto& vec = assigned_exclusive_[(int)role];
    vec.erase(std::remove(vec.begin(), vec.end(), core), vec.end());
}

int CorePlanner::availableFor(CoreRole /*role*/) const {
    std::lock_guard<std::mutex> lk(mu_);
    size_t total_logical = 0;
    for (auto& pc : physical_cores_) total_logical += pc.size();
    return (int)total_logical - (int)used_cores_.size();
}

void CorePlanner::dump(std::ostream& os) const {
    std::lock_guard<std::mutex> lk(mu_);

    os << "========== CorePlanner Dump ==========\n";

    os << "-- Physical Cores --\n";
    for (size_t i = 0; i < physical_cores_.size(); ++i) {
        os << "  pc[" << i << "]:";
        for (int c : physical_cores_[i]) {
            os << " " << c;
            if (used_cores_.count(c)) os << "*";
        }
        os << "\n";
    }

    os << "-- Exclusive --\n";
    for (auto& kv : assigned_exclusive_) {
        os << "  " << roleName((CoreRole)kv.first) << ":";
        for (int c : kv.second) os << " " << c;
        os << "\n";
    }

    os << "-- Pools --\n";
    for (auto& kv : assigned_pool_) {
        os << "  " << roleName((CoreRole)kv.first) << ":";
        for (int c : kv.second) os << " " << c;
        os << "\n";
    }

    os << "======================================\n";
}