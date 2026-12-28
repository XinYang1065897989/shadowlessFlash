// Publisher.cxx
#include <chrono>
#include <cstring>
#include <thread>
#include <cassert>
#include <cstdlib>
#include "Publisher.h"
#include "Logger.h"
#include "MsgTypes.h"          // [SER] 业务消息定义 + TLV 信封
// [MODIFIED] prctl(PR_SET_TIMERSLACK)
#if defined(__linux__)
  #include <sys/prctl.h>
#endif

// ============================================================
// [TEST] 消息 payload 长度
//   默认 128 字节 (贴近常见业务消息：日志、JSON、事件) 
//   通过 make PUBLISHER_PAYLOAD_LEN=256 可测满载场景
//   最小 27 字节 (头部长度) 
// ============================================================
#ifndef PUBLISHER_PAYLOAD_LEN
  // [PARAM] 默认跟随符号大小。若写死 256，则把 SYMBOL_BYTES 调大之后压测载荷
  //        仍只有 256B，每个符号一半是补零，量出来的吞吐与真实负载不符。
  #define PUBLISHER_PAYLOAD_LEN ((int)MAX_MSG_SIZE)
#endif

static_assert(PUBLISHER_PAYLOAD_LEN <= (int)MAX_MSG_SIZE,
              "PUBLISHER_PAYLOAD_LEN exceeds MAX_MSG_SIZE");
static_assert(PUBLISHER_PAYLOAD_LEN >= 27,
              "PUBLISHER_PAYLOAD_LEN must be at least 27 bytes");

Publisher::Publisher(Broker& broker, 
                     int total_msgs,
                     double rate_per_sec, 
                     int thread_id)
    : broker_(broker)
    , total_msgs_(total_msgs)
    , rate_per_sec_(rate_per_sec)
    , thread_id_(thread_id)
    , running_(false) {
    // 无论编解码开没开，都要打一次实际生效状态 (内部保证只打一次) 
    MsgCodec::reportConfig();

#if ZSTD_ENABLE
    // 构造函数在 main 线程里跑，失败直接退出 = 启动失败
    codec_.reset(new MsgCodec());
    if (!codec_->init(CODEC_DICT_PATH, CODEC_DICT_ID, CODEC_LEVEL)) {
        LOG_ERROR("[BOOT] 编解码层初始化失败 (字典缺失或 dictID 不一致) ，进程退出");
        std::exit(1);
    }
#endif
}

Publisher::~Publisher() {
    stop();
}

void Publisher::start() {
    if (running_.exchange(true)) return;
    thread_ = std::thread(&Publisher::run, this);
    LOG_INFO("Publisher[%d] 启动，总消息数=%d，速率=%.0f msg/s",
             thread_id_, total_msgs_, rate_per_sec_);
}

void Publisher::stop() {
    running_.store(false, std::memory_order_relaxed);
    if (thread_.joinable()) {
        thread_.join();
    }
    CorePlanner::instance().release(
        CoreRole::PUBLISHER,
        "publisher-" + std::to_string(thread_id_));
    LOG_INFO("Publisher[%d] 停止", thread_id_);
}

void Publisher::run() {
    std::string tag = "publisher-" + std::to_string(thread_id_);
    int core = CorePlanner::instance().acquireExclusive(
        CoreRole::PUBLISHER, tag);
    if (core >= 0) {
        pin_thread_to_core(core);
        LOG_INFO("Publisher[%d] bound to core %d", thread_id_, core);
    } else {
        LOG_WARN("Publisher[%d] unbound (no core available)", thread_id_);
    }

    // [MODIFIED] Linux 默认 timer slack 是 50us，会把 30us 的 sleep 拖成 30~80us。
    //   降到 1us 后 sleep_for 精度 ≈ 5-10us，满足 25k msg/s 场景的限速需求。
#if defined(__linux__)
    prctl(PR_SET_TIMERSLACK, 1000UL);
#endif
    // 每条消息间隔多少微秒
    uint64_t interval_us = 0;
    // 每秒发送频率
    if (rate_per_sec_ > 0) {
        interval_us = static_cast<uint64_t>(1000000.0 / rate_per_sec_);
    }

    // ============================================================
    // [TEST] payload 布局：
    //   [13B ms timestamp]-[MSG-][8B seq]|<DATA_LEN 字节业务负载>
    //
    //   头部保留了原有的可解析字段 (timestamp + seq) ，
    //   接收端可以：
    //     - 从 timestamp 测量端到端延迟
    //     - 从 seq 做去重、缺口检测
    //     - 从负载区用相同算法重建"预期内容"，做完整性校验
    //
    //   负载区内容由 seq 经 SplitMix64 派生，保证：
    //     - 每条消息内容不同 (接收端可校验，编译器无法常量化) 
    //     - 完全确定 (接收端可重建) 
    //     - 长度精确可控
    // ============================================================
    constexpr int HEADER_LEN = 27;   // 13 + 1 + 4 + 8 + 1
    constexpr int PAYLOAD_LEN = PUBLISHER_PAYLOAD_LEN;
    constexpr int DATA_LEN = PAYLOAD_LEN - HEADER_LEN;

    static const char HEX_TBL[] = "0123456789abcdef";

    char payload[MAX_MSG_SIZE];

    // [CODEC] 编码输出缓冲，run() 独占一个线程，全程复用
#if ZSTD_ENABLE
    std::vector<uint8_t> enc;
    // 让后面循环里每次 assign 不触发重新分配
    enc.reserve(4096);
#endif

#if SERIALIZE_ENABLE
    // [SER] 业务结构体。
    //   text 长度 = 原 payload 负载区长度 (DATA_LEN = 229) ，保证压测吞吐可比。
    //
    //   实测开销 (启动预检会打出来) ：
    //     信封 2 (tag + type) + body 头 3 + seq 4 + ts 11 + text 232 = 252 字节
    //   上限 MAX_MSG_SIZE = 256，所以余量只有 4 字节，不是 26 字节。
    //
    //   ★ 正因为只剩 4 字节，下面那个启动预检不是"保险"，是唯一防线：
    //     以后往 PubMsg 里加一个字段、或 total_msgs_ 涨到七位数让 seq 的
    //     varint 多一字节，都会顶到 256。越过之后：
    //       ENABLE_MSG_FRAGMENTATION=1 → 静默走分片，业务层看不出异常，
    //                                    只是延迟变大、片数变多；
    //       ENABLE_MSG_FRAGMENTATION=0 → Broker::publish 直接丢弃 + 节流日志。
    //     两种情况都是"跑到某个时刻才开始"，最难查，所以预检必须留着。
    //   预检用 ~0ULL 时间戳 (10 字节 varint) 试编，比真实值还保守 4 字节。
    PubMsg msg;
    msg.text.reserve(static_cast<size_t>(DATA_LEN));
#endif

#if SERIALIZE_ENABLE
    // [SER] 启动预检：用"最坏情况"试编一次 (最大 seq + 全 1 时间戳 + 满长文本) ，
    //   确认长度不会顶到 MAX_MSG_SIZE。
    //   放在循环外 → 热路径零开销；超了启动就失败，而不是跑到一半开始丢消息。
    {
        PubMsg probe;
        probe.seq   = static_cast<uint64_t>(total_msgs_);
        probe.ts_ms = ~0ULL;
        probe.text.assign(static_cast<size_t>(DATA_LEN), 'f');
        std::vector<uint8_t> tmp;
        const size_t worst = bus::encodeMsg(MSG_TYPE_PUB, probe, tmp);
        if (worst > MAX_MSG_SIZE) {
            LOG_ERROR("Publisher[%d] TLV 最坏长度 %zu > MAX_MSG_SIZE=%u，"
                      "请缩短 Publisher 的负载区 (HEADER_LEN + DATA_LEN) ",
                      thread_id_, worst, (unsigned)MAX_MSG_SIZE);
            return;
        }
        LOG_INFO("Publisher[%d] TLV 就绪：最坏长度 %zu / 上限 %u",
                 thread_id_, worst, (unsigned)MAX_MSG_SIZE);
    }
#endif

    auto start = std::chrono::steady_clock::now();

    for (int i = 0; i < total_msgs_ && running_.load(); ++i) {
        // ---- 1. timestamp (13 字节 ASCII 十进制毫秒) ----
        uint64_t ts_ms = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count());
#if SERIALIZE_ENABLE
        const uint64_t ts_raw = ts_ms;   // [SER] 下面循环会把 ts_ms 一直除到 0
#endif
        for (int k = 12; k >= 0; --k) {
            payload[k] = static_cast<char>('0' + (ts_ms % 10));
            ts_ms /= 10;
        }

        // ---- 2. 分隔符 '-' ----
        payload[13] = '-';

        // ---- 3. "MSG-" ----
        std::memcpy(payload + 14, "MSG-", 4);

        // ---- 4. seq (8 字节零填充) ----
        {
            int n = i;
            for (int k = 7; k >= 0; --k) {
                payload[18 + k] = static_cast<char>('0' + (n % 10));
                n /= 10;
            }
        }

        // ---- 5. 头部/负载分隔符 '|' ----
        payload[26] = '|';

        // ---- 6. 业务负载 (DATA_LEN 字节确定性 hex 摘要) ----
        //   用 SplitMix64 从 seq 派生，接收端可用相同算法重建
        if (DATA_LEN > 0) {
            uint64_t x = (static_cast<uint64_t>(i) + 1)
                       * 0x9E3779B97F4A7C15ULL;
            for (int k = 0; k < DATA_LEN; ++k) {
                x ^= x >> 30; x *= 0xBF58476D1CE4E5B9ULL;
                x ^= x >> 27; x *= 0x94D049BB133111EBULL;
                x ^= x >> 31;
                payload[HEADER_LEN + k] =
                    HEX_TBL[(x >> 4) & 0x0F];
            }
        }

#if SERIALIZE_ENABLE
        // [SER] 复用上面已经填好的 payload：27 字节头不重复生成，
        //   hex 负载直接搬进结构体。生成逻辑只有一份，两条路径不会走偏。
        msg.seq   = static_cast<uint64_t>(i);
        msg.ts_ms = ts_raw;
        msg.text.assign(payload + HEADER_LEN, static_cast<size_t>(DATA_LEN));
        bus::encodeMsg(MSG_TYPE_PUB, msg, tlv_);

        const void* src  = tlv_.data();
        size_t      slen = tlv_.size();
#else
        const int len = PAYLOAD_LEN;
        const void* src  = payload;
        size_t      slen = static_cast<size_t>(len);
#endif

        if (i % 1000 == 0) {
            PROBE_RECORD(PROBE_PUBLISH_START, i, thread_id_);
            LOG_DEBUG("Publisher[%d] 发布第 %d 条消息 (%zu B)", thread_id_, i, slen);
        }

        // ============================================================
        //  发送流水线： 结构体 --[SER]--> TLV --[CODEC]--> 压缩帧 --> publish
        //  两段各自独立开关，都不开时就是原来那一行 publish。
        //  src/slen 已由 4.5 按开关算好。
        // ============================================================

        // 第 2 段：压缩 (可选) 。压不动时 codec 内部原样返回，这里不用管。
#if ZSTD_ENABLE
        if (codec_ && codec_->compressEnabled()) {
            if (!codec_->pack(src, slen, enc)) {
                LOG_ERROR("Publisher[%d] 压缩失败，跳过第 %d 条", thread_id_, i);
                continue;
            }
            src  = enc.data();
            slen = enc.size();
        }
#endif
        // 将消息发布至 broker
        // 传指针+长度，Publisher 从此对这条消息零感知：
        // 没有返回值、没有确认、没有重试。
        // 消息进 Broker 后被攒批、落盘、发网络的所有环节，Publisher 都不知道，也没有任何渠道知道。
        broker_.publish(src, static_cast<uint32_t>(slen));

        if (rate_per_sec_ > 0 && i < total_msgs_ - 1) {
            const double deadline_us = (i + 1) * static_cast<double>(interval_us);

            // [MODIFIED] 混合 sleep + spin 限速，避免纯 busy-wait 占满
            //   SMT 兄弟核。16 核以下机器上 Publisher 与 Sender 常共享
            //   物理核，纯 spin 会把 sendmmsg 从 36us 拖到 190us。
            //
            //   策略：
            //     remain > SLEEP_THRESHOLD_US → sleep_for(remain - SLEEP_MARGIN_US)
            //     remain <= SLEEP_THRESHOLD_US → CPU_PAUSE 精调
            //
            //   参数说明：
            //     SLEEP_THRESHOLD_US = 20：20us 以下纯 spin，精度优于
            //       任何 sleep 系统调用 (usleep 调度误差约 10-20us) 。
            //     SLEEP_MARGIN_US = 10：sleep 时提前 10us 醒来，留出
            //       spin 收尾的窗口，避免 sleep 超时导致速率偏低。
            constexpr double SLEEP_THRESHOLD_US = 20.0;
            constexpr double SLEEP_MARGIN_US    = 10.0;

            while (true) {
                double elapsed = std::chrono::duration<double, std::micro>(
                    std::chrono::steady_clock::now() - start).count();
                double remain = deadline_us - elapsed;
                if (remain <= 0.0) break;

                if (remain > SLEEP_THRESHOLD_US) {
                    auto sleep_us = static_cast<int64_t>(remain - SLEEP_MARGIN_US);
                    if (sleep_us > 0) {
                        std::this_thread::sleep_for(
                            std::chrono::microseconds(sleep_us));
                    }
                } else {
                    CPU_PAUSE();
                }
            }
        }
    }

    running_.store(false, std::memory_order_relaxed);

    LOG_INFO("Publisher[%d] 完成，共发布 %d 条", thread_id_, total_msgs_);
}