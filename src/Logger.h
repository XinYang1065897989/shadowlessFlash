// logger.h
// 纯 C++11 异步日志库，单文件，零外部依赖
// 使用 std::mutex + std::deque 保护队列，绝对线程安全
// 支持异步/同步切换，自动创建目录
// Version: 4.5 (增加按 file:line 的日志节流；复用 LOG_* 接口，
//              第一个参数传 uint64_t 即为节流窗口毫秒)
//          4.5.1 (修复 -Wformat-security：零参数走 "%s" 分支)

#pragma once

#include <cstdio>
#include <cstdarg>
#include <string>
#include <chrono>
#include <ctime>
#include <thread>
#include <mutex>
#include <atomic>
#include <memory>
#include <vector>
#include <deque>
#include <condition_variable>
#include <sstream>
#include <iomanip>
#include <cstring>
#include <cctype>      // isalnum (parse_class_name 使用) 
#include <unordered_map>
#include <functional>     // std::hash
#include <utility>        // std::forward
#include <algorithm>
#include <cerrno>
#include <sys/stat.h>
#include <sys/types.h>

// ============================================================================
// 1. 跨平台函数签名宏
// ============================================================================
#if defined(_MSC_VER)
    #define LOG_FUNC_SIG __FUNCSIG__
#elif defined(__GNUC__) || defined(__clang__)
    #define LOG_FUNC_SIG __PRETTY_FUNCTION__
#else
    #define LOG_FUNC_SIG __func__
#endif

// ============================================================================
// 2. 日志级别
// ============================================================================
enum class LogLevel : uint8_t {
    TRACE = 0,
    DEBUG = 1,
    INFO  = 2,
    WARN  = 3,
    ERROR = 4,
    FATAL = 5,
    OFF   = 6
};
// ↑ 数值越小越详细。
// ↑ OFF 用于关闭日志。

inline const char* level_to_str(LogLevel lvl) {
    switch (lvl) {
        case LogLevel::TRACE: return "TRACE";
        case LogLevel::DEBUG: return "DEBUG";
        case LogLevel::INFO:  return "INFO ";
        case LogLevel::WARN:  return "WARN ";
        case LogLevel::ERROR: return "ERROR";
        case LogLevel::FATAL: return "FATAL";
        default:              return "???? ";
    }
}

// ============================================================================
// 3. 日志消息结构
// ============================================================================
struct LogMsg {
    LogLevel level;
    std::string module;          // 最终使用的模块名 (由后台填充) 
    std::string filename;        // __FILE__
    int line;                    // __LINE__
    std::string func;            // __func__
    const char* func_sig;        // LOG_FUNC_SIG
    std::chrono::system_clock::time_point timestamp;
    std::string payload;
    uint64_t loc_key;            // ★ hash(__FILE__) ^ __LINE__，节流用

    LogMsg()
        : level(LogLevel::INFO), line(0), func_sig(nullptr), loc_key(0) {}

    LogMsg(const LogMsg& other)
        : level(other.level),
          module(other.module),
          filename(other.filename),
          line(other.line),
          func(other.func),
          func_sig(other.func_sig),
          timestamp(other.timestamp),
          payload(other.payload),
          loc_key(other.loc_key) {}

    LogMsg& operator=(const LogMsg& other) {
        if (this != &other) {
            level = other.level;
            module = other.module;
            filename = other.filename;
            line = other.line;
            func = other.func;
            func_sig = other.func_sig;
            timestamp = other.timestamp;
            payload = other.payload;
            loc_key = other.loc_key;
        }
        return *this;
    }

    LogMsg(LogMsg&& other) noexcept
        : level(other.level),
          module(std::move(other.module)),
          filename(std::move(other.filename)),
          line(other.line),
          func(std::move(other.func)),
          func_sig(other.func_sig),
          timestamp(other.timestamp),
          payload(std::move(other.payload)),
          loc_key(other.loc_key) {}

    LogMsg& operator=(LogMsg&& other) noexcept {
        if (this != &other) {
            level = other.level;
            module = std::move(other.module);
            filename = std::move(other.filename);
            line = other.line;
            func = std::move(other.func);
            func_sig = other.func_sig;
            timestamp = other.timestamp;
            payload = std::move(other.payload);
            loc_key = other.loc_key;
        }
        return *this;
    }
};

// ============================================================================
// 4. 辅助函数：创建目录
// ============================================================================
static inline bool create_directories(const std::string& path) {
    if (path.empty()) return true;
    std::string dir = path;
    while (!dir.empty() && (dir.back() == '/' || dir.back() == '\\'))
        dir.pop_back();
    if (dir.empty()) return true;

    struct stat st;
    if (stat(dir.c_str(), &st) == 0) {
        return S_ISDIR(st.st_mode);
    }

    size_t pos = dir.find_last_of("/\\");
    if (pos != std::string::npos) {
        if (!create_directories(dir.substr(0, pos)))
            return false;
    }

#if defined(_WIN32) || defined(_WIN64)
    if (_mkdir(dir.c_str()) != 0 && errno != EEXIST)
        return false;
#else
    if (mkdir(dir.c_str(), 0755) != 0 && errno != EEXIST)
        return false;
#endif
    return true;
}

// ============================================================================
// 5. 日志核心 (单例)
// ============================================================================
class Logger {
public:
    static Logger& instance() {
        static Logger inst;
        return inst;
    }

    void init(bool console = true,
              const char* file_path = nullptr,
              size_t max_file_size = 10 * 1024 * 1024,
              size_t max_files = 3,
              bool async = true) {
        std::lock_guard<std::mutex> lock(mu_);
        if (initialized_) return;
        initialized_ = true;
        async_mode_ = async;
        console_enabled_ = console;

        if (file_path && file_path[0]) {
            std::string path = file_path;
            size_t pos = path.find_last_of("/\\");
            if (pos != std::string::npos) {
                std::string dir = path.substr(0, pos);
                if (!create_directories(dir)) {
                    fprintf(stderr, "[Logger] 无法创建日志目录: %s\n", dir.c_str());
                }
            }
            file_sink_.reset(new FileSink(file_path, max_file_size, max_files));
        }

        if (async_mode_) {
            running_ = true;
            worker_thread_ = std::thread(&Logger::worker_loop, this);
        }
    }

    void set_level(const std::string& module, LogLevel level) {
        // [P0-3b] 钳制：模块等级不得低于硬下限。FATAL/ERROR/WARN/INFO
        // 永远可达，TRACE 永久禁止——保险丝不可被配置绕过。
        if (static_cast<int>(level) < static_cast<int>(HARD_FLOOR)) {
            level = HARD_FLOOR;
        }
        std::lock_guard<std::mutex> lock(mu_);
        levels_[module] = level;
        // ★ P0-3: 使 thread_local 缓存失效
        level_epoch_.fetch_add(1, std::memory_order_release);
    }

    void set_levels(const std::vector<std::pair<std::string, LogLevel>>& configs) {
        std::lock_guard<std::mutex> lock(mu_);
        for (const auto& p : configs) {
            LogLevel lvl = p.second;
            // [P0-3b] 同 set_level：钳制到硬下限
            if (static_cast<int>(lvl) < static_cast<int>(HARD_FLOOR)) {
                lvl = HARD_FLOOR;
            }
            levels_[p.first] = lvl;
        }
        // ★ P0-3: 使 thread_local 缓存失效
        level_epoch_.fetch_add(1, std::memory_order_release);
    }

    void set_default_level(LogLevel level) {
        // [P0-3b] 全局默认值同样受硬下限约束：误配 TRACE 时钳回 DEBUG，
        // 避免 1M msg/s 下全系统 TRACE 开闸。
        if (static_cast<int>(level) < static_cast<int>(HARD_FLOOR)) {
            level = HARD_FLOOR;
        }
        std::lock_guard<std::mutex> lock(mu_);
        default_level_.store(level, std::memory_order_release);
        // ★ P0-3: 使 thread_local 缓存失效
        level_epoch_.fetch_add(1, std::memory_order_release);
    }

    void flush() {
        // [P0-4] 无条件刷：异步模式下由 worker_loop 批量调用，同步模式下由外部调用。
        std::lock_guard<std::mutex> lock(mu_);
        if (console_enabled_) fflush(stdout);
        if (file_sink_) file_sink_->flush();
    }


    void log(LogMsg&& msg) {
        if (async_mode_) {
            std::lock_guard<std::mutex> lock(queue_mu_);
            if (queue_.size() >= MAX_QUEUE_SIZE) {
                // [P0-4] 丢弃+计数，不再降级同步：队列堆积发生在日志风暴/
                // 后台卡顿时，降级同步会把 format+写盘+fflush 的代价压到
                // 调用线程 (常为 consumer/publishChain) 头上。日志可丢，时序不可丢。
                dropped_by_overflow_.fetch_add(1, std::memory_order_relaxed);
            } else {
                queue_.push_back(std::move(msg));
                cv_.notify_one();
            }
        } else {
            process_msg(msg);
        }
    }

    // ========================================================================
    // ★ log_dispatch —— 两个重载，靠参数区分"是否带节流窗口"
    //
    //   log_dispatch(..., WARN, "fmt", args...)           → 不节流
    //   log_dispatch(..., WARN, 5000, "fmt", args...)     → 5 秒窗口节流
    //
    //   5000 是 int/uint64_t，不能隐式转 const char*；
    //   "fmt" 是 const char*，不能隐式转 uint64_t。
    //   重载解析无歧义。
    // ========================================================================
    template<typename... Args>
    void log_dispatch(uint64_t loc_key,
                      const char* file, int line,
                      const char* func, const char* func_sig,
                      LogLevel lvl,
                      const char* fmt, Args&&... args)
    {
        // ★ P0-3: 先做全局+模块级预过滤，未达阈值直接返回，
        //   不构造 LogMsg、不 snprintf、不入队。
        if (!level_allowed_fast(lvl, loc_key, file, func_sig)) return;
        log_impl(loc_key, file, line, func, func_sig,
                 lvl, /*throttle_ms=*/0, fmt,
                 std::forward<Args>(args)...);
    }

    template<typename... Args>
    void log_dispatch(uint64_t loc_key,
                      const char* file, int line,
                      const char* func, const char* func_sig,
                      LogLevel lvl,
                      uint64_t throttle_ms,
                      const char* fmt, Args&&... args)
    {
        // ★ P0-3: 同上；节流判断在 level_allowed_fast 之后，
        //   顺序：全局阈值 → 模块阈值 → 节流 (越便宜越先) 
        if (!level_allowed_fast(lvl, loc_key, file, func_sig)) return;
        log_impl(loc_key, file, line, func, func_sig,
                 lvl, throttle_ms, fmt,
                 std::forward<Args>(args)...);
    }

    ~Logger() {
        if (async_mode_) {
            running_ = false;
            cv_.notify_all();
            if (worker_thread_.joinable()) worker_thread_.join();
        }
    }

private:
    // ---------- 文件 Sink ----------
    class FileSink {
    public:
        FileSink(const std::string& base, size_t max_size, size_t max_files)
            : base_(base), max_size_(max_size), max_files_(max_files) {
            reopen();
        }
        ~FileSink() { if (fp_) fclose(fp_); }

        void write(const std::string& line) {
            std::lock_guard<std::mutex> lock(mu_);
            if (max_size_ > 0 && ftell(fp_) >= static_cast<long>(max_size_)) {
                rotate();
            }
            fprintf(fp_, "%s\n", line.c_str());
            // fflush(fp_);  // ← 删除这一行 (flush 职责交给 flush() 调用方) 
        }

        void flush() {
            std::lock_guard<std::mutex> lock(mu_);
            if (fp_) fflush(fp_);
        }

    private:
        void reopen() {
            if (fp_) {
                fclose(fp_);
                fp_ = nullptr;
            }
            fp_ = fopen(base_.c_str(), "a");
            if (!fp_) {
                fp_ = stderr;
                // [F1] 文件打不开时显式告警，不再静默退化到 stderr。
                // 典型原因：磁盘满、权限、路径被删。stderr 每条自带，
                // 与日志风暴叠加时可能进一步撑爆磁盘——必须让人知道
                // 文件落盘已失效。
                fprintf(stderr, "[Logger] FATAL: 无法打开日志文件 %s (errno=%d: %s)，"
                                "退化为 stderr 输出\n",
                        base_.c_str(), errno, strerror(errno));
            }
        }

        void rotate() {
            if (max_files_ == 0) return;
            if (!fp_) return;

            fclose(fp_);
            fp_ = nullptr;

            for (size_t i = max_files_ - 1; i > 0; --i) {
                std::string old_name = base_ + "." + std::to_string(i);
                std::string new_name = base_ + "." + std::to_string(i + 1);
                rename(old_name.c_str(), new_name.c_str());
            }
            rename(base_.c_str(), (base_ + ".1").c_str());

            reopen();
        }

        FILE* fp_ = nullptr;
        std::string base_;
        size_t max_size_;
        size_t max_files_;
        std::mutex mu_;
    };

    // ---------- 解析类名 ----------
    // [MODIFIED] P2-10: 旧实现用"第一个空格"作起点，对参数含 std:: 类型的
    //   签名会解析出错误的类名 (如把 NetSender::NetSender(const std::string&)
    //   解析成 "std") 。新实现以参数列表的 '(' 为锚点，往前扫标识符和 '::'。
    //   operator() 特例：第一个 '(' 属于 operator，需要跳过到下一个 '('。
    static std::string parse_class_name(const char* sig) {
        const char* paren = strchr(sig, '(');
        if (!paren) return "";

        const char* before = paren;
        while (before > sig && *(before - 1) == ' ') --before;
        if (before >= sig + 8 && strncmp(before - 8, "operator", 8) == 0) {
            paren = strchr(paren + 1, '(');
            if (!paren) return "";
        }

        const char* end = paren;
        while (end > sig && *(end - 1) == ' ') --end;
        const char* start = end;
        while (start > sig) {
            char c = *(start - 1);
            if (isalnum((unsigned char)c) || c == '_' || c == ':') --start;
            else break;
        }
        std::string full(start, end - start);

        size_t pos = full.rfind("::");
        if (pos == std::string::npos) return "";  // 自由函数，回退文件名
        return full.substr(0, pos);               // 只返回类名
    }

    // ---------- 提取短文件名 ----------
    // [MODIFIED] P2-11: 不再转小写，与 parse_class_name 保留大小写行为一致。
    //   旧实现把 NetSender.cxx 转成 "netsender"，与类名 "NetSender" 形成
    //   两条配置路径，导致同文件日志走不同级别过滤。
    static std::string get_short_filename(const std::string& path) {
        size_t pos = path.find_last_of("/\\");
        std::string base = (pos == std::string::npos) ? path : path.substr(pos + 1);
        pos = base.find('.');
        if (pos != std::string::npos) base.resize(pos);
        return base;
    }

    // ---------- 格式化日志消息 ----------
    static std::string format(const LogMsg& msg) {
        std::ostringstream oss;
        auto t = std::chrono::system_clock::to_time_t(msg.timestamp);
        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                      msg.timestamp.time_since_epoch()) % 1000;
        char time_buf[32];
        strftime(time_buf, sizeof(time_buf), "%Y-%m-%d %H:%M:%S", localtime(&t));

        const char* fname = strrchr(msg.filename.c_str(), '/');
        if (!fname) fname = strrchr(msg.filename.c_str(), '\\');
        if (!fname) fname = msg.filename.c_str();
        else ++fname;

        oss << "[" << time_buf << "." << std::setw(3) << std::setfill('0') << ms.count() << "] "
            << "[" << level_to_str(msg.level) << "] "
            << "[" << msg.module << "] "
            << "[" << fname << ":" << msg.line << " (" << msg.func << ")] "
            << msg.payload;
        return oss.str();
    }

    // ---------- 同步写入 ----------
    void write_sync(const LogMsg& msg) {
        std::lock_guard<std::mutex> lock(mu_);
        if (console_enabled_) {
            fprintf(stdout, "%s\n", msg.payload.c_str());
            // fflush(stdout);  // [P0-4] 逐条 fflush 移除：stdout 刷盘时机由 flush() 统一负责
        }
        if (file_sink_) {
            file_sink_->write(msg.payload);
        }
    }

    // ========================================================================
    // ★ 编译期分派：零参数 vs 有参数
    //   零参数版本用 "%s" 包装，避免 -Wformat-security。
    //   有参数版本展开 args...，GCC 不再警告。
    //   靠函数重载在编译期选择，无运行期开销。
    // ========================================================================
    static void format_payload(char* buf, size_t sz, const char* fmt) {
        snprintf(buf, sz, "%s", fmt);
    }

    template<typename T, typename... Rest>
    static void format_payload(char* buf, size_t sz, const char* fmt,
                               T&& v, Rest&&... rest) {
        snprintf(buf, sz, fmt, std::forward<T>(v), std::forward<Rest>(rest)...);
    }

    // ========================================================================
    // 节流判定
    //   返回 true = 放行；放行时把自上次打印以来被丢弃的条数写入 dropped_out。
    //   返回 false = 丢弃本次调用。
    // ========================================================================
    bool throttle_check(uint64_t loc_key, uint64_t throttle_ms, uint64_t& dropped_out) {
        uint64_t now_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
        uint64_t window_us = throttle_ms * 1000;

        std::lock_guard<std::mutex> lk(throttle_mu_);
        auto& st = throttle_state_[loc_key];
        if (st.last_print_us != 0 && (now_us - st.last_print_us) < window_us) {
            st.dropped++;
            return false;
        }
        dropped_out = st.dropped;
        st.last_print_us = now_us;
        st.dropped = 0;
        return true;
    }

    // ========================================================================
    // 统一的日志构造入口
    //   - throttle_ms == 0：走原路径，不做任何节流判断
    //   - throttle_ms >  0：先节流判定；放行时才构造 LogMsg + snprintf
    //     被丢弃的调用不产生 LogMsg，不做 snprintf，不入队。
    // ========================================================================
    template<typename... Args>
    void log_impl(uint64_t loc_key,
                  const char* file, int line,
                  const char* func, const char* func_sig,
                  LogLevel lvl, uint64_t throttle_ms,
                  const char* fmt, Args&&... args)
    {
        uint64_t dropped = 0;
        if (throttle_ms > 0) {
            if (!throttle_check(loc_key, throttle_ms, dropped)) {
                return;   // 被节流，快速返回
            }
        }

        LogMsg msg;
        msg.level = lvl;
        msg.filename = file;
        msg.line = line;
        msg.func = func;
        msg.func_sig = func_sig;
        msg.loc_key = loc_key;
        msg.timestamp = std::chrono::system_clock::now();

        char buf[1024];
        format_payload(buf, sizeof(buf), fmt, std::forward<Args>(args)...);
        msg.payload = buf;

        // 若之前有被丢弃的条数，附加到 payload 尾部
        if (dropped > 0) {
            char suffix[48];
            snprintf(suffix, sizeof(suffix), " [dropped %llu]",
                     (unsigned long long)dropped);
            msg.payload += suffix;
        }

        log(std::move(msg));
    }

    // ---------- 核心过滤和格式化 ----------
    void process_msg(LogMsg& msg) {
        // [P0-3b] 深度防御：仅拦硬下限以下 (TRACE) 。原"全局硬性下限"已
        // 上移到 level_allowed_fast (编译期) + set_level* 钳制 (入口) ，
        // 此处不再用 default_level_ 拦截，否则模块独立等级失效。
        if (static_cast<int>(msg.level) < static_cast<int>(HARD_FLOOR)) {
            return;
        }

        // 1. 优先解析类名
        std::string module_name;
        if (msg.func_sig && msg.func_sig[0]) {
            module_name = parse_class_name(msg.func_sig);
        }

        // 2. 回退到短文件名
        if (module_name.empty()) {
            module_name = get_short_filename(msg.filename);
        }

        // 3. 查找模块级别 (模块配置优先；未配置回退 default_level_，
        //    与 lookup_module_threshold 的语义一致) 
        LogLevel module_level;
        {
            std::lock_guard<std::mutex> lock(mu_);
            auto it = levels_.find(module_name);
            if (it != levels_.end()) {
                module_level = it->second;
            } else {
                std::string fallback = get_short_filename(msg.filename);
                auto fallback_it = levels_.find(fallback);
                if (fallback_it != levels_.end()) {
                    module_level = fallback_it->second;
                } else {
                    module_level = default_level_.load(std::memory_order_acquire);
                }
            }
        }

        // 4. 级别检查
        if (static_cast<int>(msg.level) < static_cast<int>(module_level)) {
            return;
        }

        // 5. 填充模块名
        msg.module = std::move(module_name);

        // 6. 格式化并写入
        msg.payload = format(msg);
        // [P0-4] 队列溢出丢弃数随下一条放行日志带出 (与节流 [dropped N] 同风格) 
        uint64_t q_dropped = dropped_by_overflow_.exchange(0, std::memory_order_relaxed);
        if (q_dropped > 0) {
            char qsuf[48];
            snprintf(qsuf, sizeof(qsuf), " [queue dropped %llu]", (unsigned long long)q_dropped);
            msg.payload += qsuf;
        }
        write_sync(msg);
    }

    // ========================================================================
    // ★ P0-3: 快速预过滤
    //   全局阈值 (atomic) 无锁直读 → 模块阈值走 thread_local 缓存
    //   level_epoch_ 用于 set_level* 后使缓存失效
    //
    //   热路径成本：1 次 atomic load + 1 次 thread_local 数组读 + 1 次整型比较
    //   约 5~10ns，对比原路径 ~300~500ns (构造 LogMsg + 2 次 string + snprintf + 入队) 
    // ========================================================================
    static constexpr size_t LOC_CACHE_SIZE = 1024;

    struct LocCacheEntry {
        uint64_t key;        // loc_key，0 视为空
        uint32_t epoch;      // level_epoch_ 快照
        LogLevel threshold;  // 该 loc 所属模块的阈值
    };

    struct LocCache {
        LocCacheEntry entries[LOC_CACHE_SIZE];
        LocCache() {
            for (size_t i = 0; i < LOC_CACHE_SIZE; ++i) {
                entries[i].key = 0;
                entries[i].epoch = 0;
                entries[i].threshold = LogLevel::TRACE;
            }
        }
    };

    static LocCache& tls_loc_cache() {
        static thread_local LocCache c;
        return c;
    }

    std::atomic<uint32_t> level_epoch_{0};
    // [P0-4] 队列满丢弃计数：随下一条放行日志以 "[queue dropped N]" 带出。
    std::atomic<uint64_t> dropped_by_overflow_{0};

    // 慢路径：解析模块名 + 查表，返回该 loc 的模块阈值
    LogLevel lookup_module_threshold(const char* file, const char* func_sig) {
        std::string module_name;
        if (func_sig && func_sig[0]) {
            module_name = parse_class_name(func_sig);
        }
        if (module_name.empty()) {
            module_name = get_short_filename(file);
        }

        std::lock_guard<std::mutex> lock(mu_);
        auto it = levels_.find(module_name);
        if (it != levels_.end()) return it->second;

        std::string fallback = get_short_filename(file);
        auto fit = levels_.find(fallback);
        if (fit != levels_.end()) return fit->second;

        return default_level_.load(std::memory_order_acquire);
    }

    inline bool level_allowed_fast(LogLevel lvl, 
                                   uint64_t loc_key, 
                                   const char* file, 
                                   const char* func_sig) {
        // 0. [P0-3b] 编译期硬下限 (保险丝) ：constexpr 比较，编译器直接折叠，
        //    热路径零成本。注意这里不再是 default_level_ —— 已配置模块可以
        //    低于全局默认 (排障) ，但不能低于 HARD_FLOOR。
        if (static_cast<int>(lvl) < static_cast<int>(HARD_FLOOR)) return false;

        // 1. thread_local 缓存
        uint32_t cur_epoch = level_epoch_.load(std::memory_order_acquire);
        LocCache& cache = tls_loc_cache();
        LocCacheEntry& e = cache.entries[loc_key & (LOC_CACHE_SIZE - 1)];
        if (e.key == loc_key && e.epoch == cur_epoch) {
            return static_cast<int>(lvl) >= static_cast<int>(e.threshold);
        }

        // 2. 慢路径：解析 + 查表 (模块配置优先；未配置回退 default_level_) 
        LogLevel thr = lookup_module_threshold(file, func_sig);
        e.key = loc_key;
        e.epoch = cur_epoch;
        e.threshold = thr;
        return static_cast<int>(lvl) >= static_cast<int>(thr);
    }

    // ---------- 异步工作线程 ----------
    void worker_loop() {
        while (running_.load(std::memory_order_acquire)) {
            LogMsg msg;
            {
                std::unique_lock<std::mutex> lock(queue_mu_);
                cv_.wait(lock, [this]() {
                    return !queue_.empty() || !running_.load(std::memory_order_acquire);
                });
                if (!running_.load(std::memory_order_acquire) && queue_.empty())
                    break;
                msg = std::move(queue_.front());
                queue_.pop_front();
            }
            process_msg(msg);
            // [P0-4] 批量刷盘：队列瞬时清空时刷一次 (简单口径；
            // 若需更精细可加 since_flush 计数，每 256 条强制一次) 
            // [P0-4] 批量刷盘：判空后出锁再刷，避免磁盘 IO 期间阻塞生产者入队
            {
                bool empty;
                {
                    std::lock_guard<std::mutex> lk(queue_mu_);
                    empty = queue_.empty();
                }
                if (empty) flush();
            }
        }
        // 退出前清空队列
        while (true) {
            LogMsg msg;
            {
                std::lock_guard<std::mutex> lock(queue_mu_);
                if (queue_.empty()) break;
                msg = std::move(queue_.front());
                queue_.pop_front();
            }
            process_msg(msg);
        }
        flush();   // [P0-4] 退出前最终刷盘：保证 FATAL/最后一批日志落盘
    }

    static constexpr size_t MAX_QUEUE_SIZE = 8192;

    std::atomic<bool> initialized_{false};
    std::atomic<bool> running_{false};
    bool async_mode_ = true;
    bool console_enabled_ = true;

    // [MODIFIED] 去掉 mutable：所有访问 mu_ 的方法 (init / set_level /
    //   set_levels / set_default_level / flush / write_sync / process_msg) 
    //   均非 const，mutable 是历史遗留。
    std::mutex mu_;
    // [P0-3b] 硬性下限与默认值职责分离：
    //   HARD_FLOOR     : 保险丝 (编译期常量) 。任何配置不得输出低于它的日志。
    //                    定为 DEBUG —— INFO 永远可见 (生产基调) ，DEBUG 允许
    //                    单模块排障打开，TRACE 永久禁用 (1M msg/s 下无存在价值) 。
    //   default_level_ : 仅作为"模块未配置时的默认值"，不再是硬性下限。
    // 两职责解耦后：排障单模块开 DEBUG 无需动全局；全局误配 TRACE 也会被
    // HARD_FLOOR 兜底 (TRACE < DEBUG 被硬拦) 。
    static constexpr LogLevel HARD_FLOOR = LogLevel::DEBUG;
    std::atomic<LogLevel> default_level_{LogLevel::INFO};

    std::unordered_map<std::string, LogLevel> levels_;

    std::unique_ptr<FileSink> file_sink_;

    std::deque<LogMsg> queue_;
    std::mutex queue_mu_;
    std::condition_variable cv_;
    std::thread worker_thread_;

    // ★ 节流状态
    struct ThrottleState {
        uint64_t last_print_us = 0;
        uint64_t dropped = 0;
    };
    std::unordered_map<uint64_t, ThrottleState> throttle_state_;
    std::mutex throttle_mu_;

    Logger() = default;
    Logger(const Logger&) = delete;
    Logger& operator=(const Logger&) = delete;
};

// ============================================================================
// 6. 日志宏
//   - LOG_WARN(fmt, ...)          → 普通，无节流
//   - LOG_WARN(window_ms, fmt, ...) → 同一 file:line 在窗口内最多打印一次
// ============================================================================
#define LOG_INTERNAL(logLevel, ...) \
    do { \
        static const uint64_t __log_loc_key = \
            std::hash<std::string>{}(std::string(__FILE__)) ^ \
            static_cast<uint64_t>(__LINE__); \
        Logger::instance().log_dispatch( \
            __log_loc_key, __FILE__, __LINE__, __func__, LOG_FUNC_SIG, \
            logLevel, ##__VA_ARGS__); \
    } while(0)

#define LOG_TRACE(...) LOG_INTERNAL(LogLevel::TRACE, ##__VA_ARGS__)
#define LOG_DEBUG(...) LOG_INTERNAL(LogLevel::DEBUG, ##__VA_ARGS__)
#define LOG_INFO(...)  LOG_INTERNAL(LogLevel::INFO,  ##__VA_ARGS__)
#define LOG_WARN(...)  LOG_INTERNAL(LogLevel::WARN,  ##__VA_ARGS__)
#define LOG_ERROR(...) LOG_INTERNAL(LogLevel::ERROR, ##__VA_ARGS__)
#define LOG_FATAL(...) LOG_INTERNAL(LogLevel::FATAL, ##__VA_ARGS__)

// ---- 系统错误宏 ----
#define LOG_ERROR_SYS(fmt, ...) \
    do { \
        int _err = errno; \
        LOG_INTERNAL(LogLevel::ERROR, fmt " (errno=%d: %s)", ##__VA_ARGS__, _err, strerror(_err)); \
    } while(0)

#define LOG_WARN_SYS(fmt, ...) \
    do { \
        int _err = errno; \
        LOG_INTERNAL(LogLevel::WARN, fmt " (errno=%d: %s)", ##__VA_ARGS__, _err, strerror(_err)); \
    } while(0)

#define LOG_INFO_SYS(fmt, ...) \
    do { \
        int _err = errno; \
        LOG_INTERNAL(LogLevel::INFO, fmt " (errno=%d: %s)", ##__VA_ARGS__, _err, strerror(_err)); \
    } while(0)

#define LOG_DEBUG_SYS(fmt, ...) \
    do { \
        int _err = errno; \
        LOG_INTERNAL(LogLevel::DEBUG, fmt " (errno=%d: %s)", ##__VA_ARGS__, _err, strerror(_err)); \
    } while(0)

// ============================================================================
// 7. 顶层 API
// ============================================================================

inline void log_init(bool console = true,
                     const char* file_path = nullptr,
                     size_t max_file_size = 10 * 1024 * 1024,
                     size_t max_files = 3,
                     bool async = true) {
    Logger::instance().init(console, file_path, max_file_size, max_files, async);
}

inline void log_set_default_level(LogLevel level) {
    Logger::instance().set_default_level(level);
}

inline void log_set_level(const std::string& module, LogLevel level) {
    Logger::instance().set_level(module, level);
}

inline void log_set_levels(const std::vector<std::pair<std::string, LogLevel>>& configs) {
    Logger::instance().set_levels(configs);
}

inline void log_flush() {
    Logger::instance().flush();
}

// ============================================================================
// 8. 使用示例 (注释)
// ============================================================================
/* // main.cpp
#include "logger.h"
int main() {
    log_init(true, "logs/app.log", 5*1024*1024, 3, true);

    // [P0-3b] 语义说明 (职责分离后) ：
    //   default_level_ = 未配置模块的默认级别 (不再是硬性下限) 
    //   HARD_FLOOR(DEBUG) = 编译期保险丝，任何配置不能输出 TRACE
    log_set_default_level(LogLevel::INFO);

    // 已配置模块拥有独立等级，可低于全局默认 (单模块精准排障) 
    log_set_levels({
        {"ShardContext", LogLevel::DEBUG},  // 生效：排障时单模块开 DEBUG
        {"NetSender",    LogLevel::WARN},   // 生效：比全局默认更收敛
    });

    // 排障流程：
    //   1. 保持全局 INFO，只把怀疑模块调到 DEBUG —— 其他模块不受影响
    //   2. 排查完 set_level 调回 INFO
    //   3. TRACE 任何情况下都打不出来 (被 HARD_FLOOR 硬拦) 
    return 0;
} */