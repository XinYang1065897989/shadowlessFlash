// NetSender.cxx
#include "NetSender.h"
#include "NetMessage.h"
#include "ZeroCopySend.h"
#include "Logger.h"
#include "PlatformUtil.h"
#include <cstring>
#include <cerrno>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <fcntl.h>
#include <arpa/inet.h>
#include <algorithm>   // [P0-1] std::sort
#include <netinet/tcp.h>   // TCP_NODELAY ([FIX-THRU-2]) 
// ============================================================
// [SIMD] GF(256) 编码加速
//   x86: 需 makefile 加 -mssse3 (任何 2006 年后的 x86-64 CPU 都支持) 
//   ARM: NEON 默认启用，无需额外参数
//   未启用时自动回退到标量路径
// ============================================================
#if defined(__SSSE3__)
  #include <tmmintrin.h>
  #define FEC_HAS_SSSE3 1
#endif

#if defined(__ARM_NEON) || defined(__ARM_NEON__)
  #include <arm_neon.h>
  #define FEC_HAS_NEON 1
#endif
// ============================================================
// [SIMD] 半字节预计算表
//   get_half_tables().lo[n] = gf_mul(c, n)      (n ∈ [0, 16))
//   get_half_tables().hi[n] = gf_mul(c, n<<4)   (n ∈ [0, 16))
//   总大小: 256 × 32B = 8KB，一次性初始化，全进程共享
// ============================================================
struct HalfNibbleTables {
    alignas(16) uint8_t lo[256][16];
    alignas(16) uint8_t hi[256][16];
};
// ============================================================
// [SIMD] 半字节表延迟初始化
//   ★ 不能写成 namespace-scope 变量: lambda 里调用的 gf_mul
//   依赖 shortrs::g_gf_exp / g_gf_log，这两张表由 ShortRS.cxx
//   里的静态对象 g_gf_init 填充。跨 TU 的静态初始化顺序未定义
//    (C++11 §3.6.2) ，如果本文件先初始化，GF 表全是 0，
//   半字节表会全部算错。
//   改成函数内 static: C++11 magic static 保证首次调用时才构造，
//   而首次调用必然发生在 main 之后 (程序运行中) ，
//   此时 g_gf_init 早就构造完毕。
// ============================================================
static const HalfNibbleTables& get_half_tables() {
    static const HalfNibbleTables t = []() {
        HalfNibbleTables table;
        for (int c = 0; c < 256; ++c) {
            for (int n = 0; n < 16; ++n) {
                table.lo[c][n] = shortrs::gf_mul(
                    static_cast<uint8_t>(c), static_cast<uint8_t>(n));
                table.hi[c][n] = shortrs::gf_mul(
                    static_cast<uint8_t>(c), static_cast<uint8_t>(n << 4));
            }
        }
        return table;
    }();
    return t;
}

// ============================================================
// [SIMD] 单行编码: parity[i] ^= gf_mul(c, data[i])  for i in [0, len)
//   full_tbl 是 256 字节的完整乘法表 (标量尾部使用) 
// ============================================================
inline void gf256_encode_accum_row(
    const uint8_t* __restrict__ data,
    uint8_t*       __restrict__ parity,
    size_t len,
    uint8_t c,
    const uint8_t* __restrict__ full_tbl,
    /* [P3-3] 表引用提升: 免每次调用的守卫读 */
    const HalfNibbleTables& half) {

#if defined(FEC_HAS_SSSE3)
    const uint8_t* lo_tbl = half.lo[c];
    const uint8_t* hi_tbl = half.hi[c];

    const __m128i lo_v   = _mm_load_si128(reinterpret_cast<const __m128i*>(lo_tbl));
    const __m128i hi_v   = _mm_load_si128(reinterpret_cast<const __m128i*>(hi_tbl));
    const __m128i mask_0f = _mm_set1_epi8(0x0F);

    size_t i = 0;
    for (; i + 16 <= len; i += 16) {
        __m128i d  = _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + i));
        __m128i lo = _mm_and_si128(d, mask_0f);
        __m128i hi = _mm_and_si128(_mm_srli_epi16(d, 4), mask_0f);
        __m128i r  = _mm_xor_si128(_mm_shuffle_epi8(lo_v, lo),
                                    _mm_shuffle_epi8(hi_v, hi));
        __m128i p  = _mm_loadu_si128(reinterpret_cast<const __m128i*>(parity + i));
        _mm_storeu_si128(reinterpret_cast<__m128i*>(parity + i),
                          _mm_xor_si128(p, r));
    }
    for (; i < len; ++i) {
        parity[i] ^= full_tbl[data[i]];
    }

#elif defined(FEC_HAS_NEON)
    const uint8_t* lo_tbl = half.lo[c];
    const uint8_t* hi_tbl = half.hi[c];

    // 两张 16B 表拼成 32B 表: 索引 [0,15] 查 lo，[16,31] 查 hi
    uint8x16x2_t tbl = { vld1q_u8(lo_tbl), vld1q_u8(hi_tbl) };
    const uint8x16_t mask_0f  = vdupq_n_u8(0x0F);
    const uint8x16_t offset16 = vdupq_n_u8(16);

    size_t i = 0;
    for (; i + 16 <= len; i += 16) {
        uint8x16_t d  = vld1q_u8(data + i);
        uint8x16_t lo = vandq_u8(d, mask_0f);
        uint8x16_t hi = vshrq_n_u8(d, 4);
        uint8x16_t r  = veorq_u8(
            vqtbl2q_u8(tbl, lo),
            vqtbl2q_u8(tbl, vaddq_u8(hi, offset16)));
        uint8x16_t p  = vld1q_u8(parity + i);
        vst1q_u8(parity + i, veorq_u8(p, r));
    }
    for (; i < len; ++i) {
        parity[i] ^= full_tbl[data[i]];
    }

#else
    (void)half;   // 标量回退: 表未用，压 unused-parameter 警告
    // 纯标量回退
    for (size_t i = 0; i < len; ++i) {
        parity[i] ^= full_tbl[data[i]];
    }
#endif
}

// [P3-2] 恒等系数行: c==1 时乘法退化为纯 XOR，查表全免。
// 范德蒙德矩阵第 0 行系数全 1 (另有第 0 列) ，约 15% 的 (i,j) 对
// 可跳过查表。单独成函数而不改 gf256_encode_accum_row: 
// SIMD 主路径保持原样，[BASELINE] 进货凭证的对比口径不糊。
inline void gf256_xor_row(
    const uint8_t* __restrict__ data,
    uint8_t* __restrict__ parity,
    size_t len)
{
    size_t i = 0;
#if defined(FEC_HAS_SSSE3)
    for (; i + 16 <= len; i += 16) {
        __m128i d = _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + i));
        __m128i p = _mm_loadu_si128(reinterpret_cast<const __m128i*>(parity + i));
        _mm_storeu_si128(reinterpret_cast<__m128i*>(parity + i),
                         _mm_xor_si128(p, d));
    }
#endif
    // NEON/标量: 普通循环交给编译器自动向量化 (XOR 是最易向量化的模式) 
    for (; i < len; ++i) {
        parity[i] ^= data[i];
    }
}

// ============================================================
// TCP 重传服务优雅退出参数
// ============================================================
namespace {
    constexpr uint64_t TCP_IDLE_MS          = 1500;
    constexpr uint64_t TCP_IDLE_US          = TCP_IDLE_MS * 1000;

    constexpr uint64_t TCP_MAX_GRACE_MS     = 3000;
    constexpr uint64_t TCP_MAX_GRACE_US     = TCP_MAX_GRACE_MS * 1000;

    constexpr uint64_t TCP_SELECT_TIMEOUT_US = 100 * 1000;

    inline uint64_t nowUsSinceEpoch() {
        return static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now().time_since_epoch()).count());
    }
    // ============================================================
    // [IDLE-PARK-S] 发送端空闲回退: 自旋 → 渐进 sleep
    // 原委: processor / encoder×2 / sender×8 的队列空分支全是 yield 紧自旋
    // ——发布端空闲时 11 个线程各烧 ~100% (15 核 TX 域空转 ~73%) 。
    // 不用 futex 的理由: processor 的 50ms 空闲 flush 需要定时唤醒，而
    // PlatformUtil::futex_wait 无超时变体；condition_variable 则要给热路径
    // 的无锁 push 加锁 (500k/s 的 SPSC/MPSC 现在零锁) 。
    // 原理: spins < 20000 纯 yield——窗口 ≈2-6ms (yield 0.1-0.3µs/次) ，
    // 刻意远大于满载时的批间空隙: 500k 下每 sender ~500µs/块周期、
    // sendmmsg ~170µs、空隙 ~330µs ≪ 窗口 → 永远到不了 sleep，满载零影响；
    // 队列真空 (发布端停发) 才进入三档 sleep: 100µs → 500µs → 1ms 上限
    // (空闲唤醒 1k/s ≈ 0.5% 单核；50ms flush 检查每次醒来照做，精度 ±1ms) 。
    // spins 钳在 1ms 档 (防 int 无限增长) ；pop 成功后调用方清零。
    // 代价: 空闲→活跃切换的第一条消息 +≤1ms (仅首条，随后队列非空满速) 。
    // ============================================================
    static inline void idleBackoff(int& spins) {
        if (++spins < 20000) {
            std::this_thread::yield();
            return;
        }
        if (spins > 100000) spins = 30000;   // 钳在 1ms 档
        std::this_thread::sleep_for(std::chrono::microseconds(
            spins < 24000 ? 100 : spins < 28000 ? 500 : 1000));
    }
}

#ifdef _WIN32
  #pragma comment(lib, "ws2_32.lib")
  static void winsockInit() {
      static bool inited = false;
      if (!inited) {
          WSADATA wsa;
          WSAStartup(MAKEWORD(2, 2), &wsa);
          inited = true;
      }
  }
#endif

// [WAL-1] WAL 所有权收编组合根: NetSender 是 WAL 的唯一拥有者，
// Broker 变注入使用者 (不再 getWAL() 反向暴露私有成员) ，
// "为了拿 WAL 而认识整个 Broker"的依赖消失——理想链最后一环归位。
NetSender::NetSender(const SenderConfig& cfg)
    : cores_()                              // 核预留先行 (WAL 构造要用池) 
    , wal_owner_(new WAL(cfg.wal_path))     // [WAL-1] 一等拥有
    , ring_()
    , broker_(ring_, wal_owner_.get())      // 注入: Broker 只认识 ring + WAL 抽象
    , fetcher_(ring_, *this)
    // ↓ 原有成员初始化逐项保留
    , wal_(*wal_owner_)                      // [WAL-1] 重传读引用
{
#ifdef _WIN32
    winsockInit();
#endif

    for (int i = 0; i < NET_UDP_TX_LANES; ++i) {
        udp_socks_[i] = INVALID_SOCK;
    }

    for (int i = 0; i < NET_UDP_TX_LANES; ++i) {
        socket_t s = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
        if (s == INVALID_SOCK) {
            LOG_ERROR_SYS("UDP socket[%d] creation failed", i);
            exit(1);
        }

        // ★ SO_REUSEADDR 保留 (UDP 下对 TIME_WAIT 无作用，但保留无害) 
        //    SO_REUSEPORT 去掉: NET_UDP_LANES 个 socket 各绑不同源端口，不冲突
        int reuse = 1;
        setsockopt(s, SOL_SOCKET, SO_REUSEADDR,
                   reinterpret_cast<const char*>(&reuse), sizeof(reuse));

        struct sockaddr_in src_addr;
        std::memset(&src_addr, 0, sizeof(src_addr));
        src_addr.sin_family      = AF_INET;
        src_addr.sin_addr.s_addr = htonl(INADDR_ANY);
        // [PORT-SPLIT] 源端口与接收端监听端口分离 (原委见 NetSender.h 同名注释) 
        const uint16_t src_port = static_cast<uint16_t>(
            cfg.mcast_port + SENDER_SRC_PORT_OFFSET + i);
        src_addr.sin_port = htons(src_port);
        if (bind(s, reinterpret_cast<struct sockaddr*>(&src_addr), sizeof(src_addr)) < 0) {
            LOG_WARN_SYS("UDP socket[%d] bind to src port %u failed, "
                         "falling back to unbound", 
                         i, 
                         (unsigned)src_port);
        } else {
            bound_sockets_.fetch_add(1, std::memory_order_relaxed);
        }

        int sndbuf = SND_BUF_BYTES;
        setsockopt(s, SOL_SOCKET, SO_SNDBUFFORCE,
                   reinterpret_cast<const char*>(&sndbuf), sizeof(sndbuf));

#if !defined(_WIN32)
        // [MTU] 二次防线: 让内核在"包比出口 MTU 大"时直接失败，而不是静默切片。
        //       主防线是 FECCommon.h 里的编译期断言 (确定性) ；这里挡的是
        //       运行期环境差异 (网卡 MTU 被改小、走了隧道、VLAN 叠加) 。
        //       注意: IPv4 组播的出口路径对 IP_MTU_DISCOVER 的响应与内核版本有关，
        //       所以千万不能只靠它 —— 断言才是权威。
        {
            int mtu_mode = IP_PMTUDISC_DO;
            if (setsockopt(s, IPPROTO_IP, IP_MTU_DISCOVER,
                           reinterpret_cast<const char*>(&mtu_mode),
                           sizeof(mtu_mode)) < 0) {
                LOG_WARN_SYS("udp_sock[%d] IP_MTU_DISCOVER=DO 设置失败，"
                             "超 MTU 的报文可能被静默分片", i);
            }
        }
#endif

        // [FIX-MCAST-LO] 组播出口强制走 loopback —— 仅编译期测试开关
        // 真实部署必须 MCAST_FORCE_LO=0: 远端节点经物理网卡收组播，
        // 出口指到 lo 等于断供。开关开启时用 WARN 显眼留痕。
        if (MCAST_FORCE_LO_ENABLED) {
            struct in_addr lo_if{};
            lo_if.s_addr = htonl(INADDR_LOOPBACK);
            if (::setsockopt(s, IPPROTO_IP, IP_MULTICAST_IF,
                             &lo_if, sizeof(lo_if)) < 0) {
                LOG_WARN_SYS("udp_sock[%d] IP_MULTICAST_IF=lo 设置失败 "
                             "(errno=%d)，组播走默认路由", i, errno);
            } else {
                LOG_WARN("udp_sock[%d] [测试模式] 组播出口强制走 loopback ✓ "
                         "(MCAST_FORCE_LO=1，真实部署禁止开启)", i);
            }
            unsigned char loop = 1;
            ::setsockopt(s, IPPROTO_IP, IP_MULTICAST_LOOP, &loop, sizeof(loop));
        }

        char tag_buf[32];
        std::snprintf(tag_buf, sizeof(tag_buf), "udp_sock[%d]", i);
        checkSocketBuffers(s, tag_buf);

        udp_socks_[i] = s;

        // ★ 每个 sender 的目标: 组播地址 + 端口 (cfg.mcast_port + i)
        std::memset(&mcast_addrs_[i], 0, sizeof(mcast_addrs_[i]));
        mcast_addrs_[i].sin_family = AF_INET;
        mcast_addrs_[i].sin_port   = htons(cfg.mcast_port + i);
        inet_pton(AF_INET, cfg.mcast_group.c_str(), &mcast_addrs_[i].sin_addr);
    }

    tcp_listen_sock_ = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (tcp_listen_sock_ == INVALID_SOCK) {
        LOG_ERROR_SYS("TCP socket creation failed");
        exit(1);
    }
    int reuse = 1;
    setsockopt(tcp_listen_sock_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
    // ============================================================
    // [FIX-SD3-①] 监听 socket 置非阻塞 —— 发送端进程无法退出的根因修复
    // 原委: tcpAcceptorLoop 的退出协议是"acceptor 平时阻塞在 epoll_wait，
    // stop() 用 eventfd 唤醒" (stopSenderThreads ④ 注释即此意) 。
    // 但阻塞模式的 accept() 不受 eventfd 影响: acceptor 每次接完一个连接，
    // 在内层 while 循环里"再阻塞等下一个"——本轮实况: 20:35:23 接入
    // 唯一连接后阻塞在 accept() 整整 20 分钟，eventfd 写入石沉大海，
    // join 永久挂起 → broker_.shutdown() 永不执行 (两个 Broker 线程
    // 空转 196%) → main 永不返回 → ThreadCpuMonitor 永不 stop。
    // 原理: O_NONBLOCK 把"暂无连接"从无限阻塞变成 EAGAIN 返回值——
    // tcpAcceptorLoop 内层本就有 EAGAIN→break 分支 (设计本意就是非阻塞
    // 语义，创建时漏了这一行) : break 后回 epoll_wait 等下一个事件，
    // eventfd 唤醒协议从此真正生效。
    // ============================================================
#if !defined(_WIN32)
    {
        int flags = ::fcntl(tcp_listen_sock_, F_GETFL, 0);
        if (flags >= 0) ::fcntl(tcp_listen_sock_, F_SETFL, flags | O_NONBLOCK);
    }
#endif
    struct sockaddr_in addr_tcp;

    memset(&addr_tcp, 0, sizeof(addr_tcp));
    addr_tcp.sin_family = AF_INET;
    addr_tcp.sin_addr.s_addr = INADDR_ANY;
    addr_tcp.sin_port = htons(cfg.tcp_port);
    if (bind(tcp_listen_sock_, (struct sockaddr*)&addr_tcp,
             sizeof(addr_tcp)) < 0) {
        LOG_ERROR_SYS("TCP bind failed");
        exit(1);
    }
    if (listen(tcp_listen_sock_, 16) < 0) {
        LOG_ERROR_SYS("TCP listen failed");
        exit(1);
    }

    rs_encoder_.reset(new shortrs::ShortRS(FECConfig::DATA_K,
                                            FECConfig::REDUNDANT_M));
    // 调整 UDP 发送通路数量
    encoded_pending_queues_.reserve(NET_UDP_TX_LANES);
    for (int i = 0; i < NET_UDP_TX_LANES; ++i) {
        // unique_ptr 不能使用 push_back 进行拷贝
        // 只能使用 emplace_back 直接构造
        encoded_pending_queues_.emplace_back(
            new MPSCQueue<FECBlock*, 
            ENCODED_PENDING_QUEUE_DEPTH>()
        );
    }

    // [MODIFIED] TCP 重传: 初始化 epoll + eventfd + slot 数组
    tcp_epoll_fd_ = ::epoll_create1(EPOLL_CLOEXEC);
    if (tcp_epoll_fd_ < 0) {
        LOG_ERROR_SYS("epoll_create1 failed");
        exit(1);
    }
    tcp_shutdown_eventfd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (tcp_shutdown_eventfd_ < 0) {
        LOG_ERROR_SYS("eventfd failed");
        exit(1);
    }
    for (int i = 0; i < RETRANS_MAX_WORKERS; ++i) {
        worker_slots_[i].store(INVALID_SOCK, std::memory_order_relaxed);
    }

    LOG_INFO("NetSender 初始化完成: FEC K=%d M=%d, NET_UDP_TX_LANES=%d, "
             "PER_QUEUE_CAP=%llu, total_queue_cap=%llu, bound_sockets=%d/%d",
             FECConfig::DATA_K, FECConfig::REDUNDANT_M,
             NET_UDP_TX_LANES,
             (unsigned long long)ENCODED_PENDING_QUEUE_DEPTH,
             (unsigned long long)(NET_UDP_TX_LANES * ENCODED_PENDING_QUEUE_DEPTH),
             bound_sockets_.load(std::memory_order_relaxed),
             NET_UDP_TX_LANES);

    retransmit_shutdown_.store(false, std::memory_order_relaxed);
    retransmit_shutdown_time_us_.store(0, std::memory_order_relaxed);
    retransmit_last_activity_us_.store(0, std::memory_order_relaxed);
}

NetSender::~NetSender() {
    stop();
}

void NetSender::pushData(uint64_t seq, 
                         const void* data, 
                         uint32_t len, 
                         uint8_t fragState) {
    SenderDataItem item;
    item.owned = false;
    if (len == 0) { 
        pushHoleFromWal(seq); 
        return; 
    }
    item.seq = seq;
    item.len = (len <= MAX_MSG_SIZE) ? len : MAX_MSG_SIZE;
    // [MODIFIED] P0-2: 直接保存指针，不再 memcpy 256B。
    //   调用方 DataFetcher 传入 slot.payload (ring slot 内嵌 256B 数组) ，
    //   在 encodeDispatch pop 之前不会被覆盖 (见 SenderDataItem 生命周期注释) 。
    item.payload = static_cast<const uint8_t*>(data);
    item.fragState = fragState;      // [B-2]
    while (!input_queue_.push(item)) {
        CPU_PAUSE();
    }
    PROBE_RECORD(PROBE_SEND_RAW, seq, len);
}

void NetSender::pushDataBatch(const SenderDataItem* items, int n) {
    int done = 0;
    while (done < n) {
        const int m = input_queue_.pushBatch(items + done, n - done);
        done += m;
        if (m == 0) CPU_PAUSE();   // 队列满: 与 pushData 的 while(!push) 同款自旋
    }
    PROBE_RECORD(PROBE_SEND_RAW, items[0].seq, n);
}

void NetSender::start()
{
    // [PIPE-2] 启动编排: 原 start() 函数体已整体搬入 startSenderThreads()
    startSenderThreads();                    // ① 发送器线程先就位: fetcher
                                             //   一开跑就可能推数据，SPSC
                                             //   消费者必须先存在
    fetcher_.start();                        // ② 抽水泵开跑
    broker_.enableDownstreamBackpressure();  // ③ 背压最后开: 进度镜像
                                             //   已有 fetcher 初值，首次判定不误伤
}

void NetSender::stop()
{
    // [PIPE-2] 幂等: main() 显式 stop 后 ~NetSender 会再调一次——
    // 第二次直接返回，不会二次关 fd (socket 复用误关风险) 。
    if (stopped_.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    auto t0 = std::chrono::steady_clock::now();
    fetcher_.stop();                         // ① 抽水泵先停并排水
    auto t1 = std::chrono::steady_clock::now();
    stopSenderThreads();                     // ② 三级排水 (见其函数头注释) 
    auto t2 = std::chrono::steady_clock::now();
    broker_.shutdown();                      // ③ 排序官/WAL 收尾
    auto t3 = std::chrono::steady_clock::now();
    LOG_INFO("\n========== Drain 总耗时 ==========\n"
             " fetcher.stop():    %.2f s\n"
             " sender.stop():      %.2f s\n"
             " broker.shutdown():  %.2f s\n"
             " total:              %.2f s\n"
             "==================================",
             std::chrono::duration<double>(t1 - t0).count(),
             std::chrono::duration<double>(t2 - t1).count(),
             std::chrono::duration<double>(t3 - t2).count(),
             std::chrono::duration<double>(t3 - t0).count());
}
// ============================================================
// [PIPE-2] 数据面线程启动 (原 start() 函数体重建) 
// 先置 running 标志再 spawn: 线程入口第一件事就是读标志，
// 反过来写存在"起跑线前被误判退出"的窗口。
// ============================================================
void NetSender::startSenderThreads()
{
    // ① 处理器 (攒块) : 唯一生产者是 fetcher，唯一消费者是本线程 (SPSC) 
    processor_running_.store(true, std::memory_order_relaxed);
    processor_thread_ = std::thread(&NetSender::encodeDispatch, this);
    // ② 编码池: FEC_ENCODE_LANES 个线程共享 encode_queue_，
    //    CorePlanner ENCODER_POOL 池内绑核 (my_idx % pool.size()) 
    encoder_running_.store(true, std::memory_order_relaxed);
    for (int i = 0; i < FEC_ENCODE_LANES; ++i) {
        encoder_threads_.emplace_back(&NetSender::FECBlockEncoderLoop, this);
    }
    // ③ 发送器 × NET_UDP_TX_LANES: 每线程独占一个 socket + 目的端口
    sender_running_.store(true, std::memory_order_relaxed);
    for (int i = 0; i < NET_UDP_TX_LANES; ++i) {
        sender_threads_.emplace_back(&NetSender::UDPSwiftTXLane, this, i);
    }
    // ④ TCP 重传 acceptor (优雅退出协议见 tcpAcceptorLoop) 
    retransmit_running_.store(true, std::memory_order_relaxed);
    tcp_acceptor_thread_ = std::thread(&NetSender::tcpAcceptorLoop, this);
    LOG_INFO("NetSender 数据面线程启动: processor=1 encoder=%d sender=%d acceptor=1",
             FEC_ENCODE_LANES, 
             NET_UDP_TX_LANES);
}
// ============================================================
// [PIPE-2] 数据面线程停止 = 三级排水 (原 stop() 函数体重建) 
//
// 排水次序即数据流次序，每一级必须在上游停止后、下游仍在运行时排空: 
//   ① processor 先停: join 时 drain input_queue_ (收尾 FLUSH_EOF) 。
//      此时 encoders 还在跑——flush_current 若撞上 encode 高水位，
//      等待可自然解除。若先停 encoder，processor 会永远卡在高水位上。
//   ② encoder 再停: 退出条件"队列空 && !running"保证 encode_queue_
//      排空，全部块推进 encoded_pending_queues_ (senders 还在跑) 。
//   ③ sender 最后停: 同样排空语义，encoded_pending_queues_ 全部发出、块 delete。
//   ④ TCP 重传优雅退出: 置 shutdown 标志 + eventfd 唤醒 acceptor 的
//      epoll_wait；acceptor 按 TCP_IDLE_US/TCP_MAX_GRACE_US 宽限窗
//      等在途响应完成，waitAllWorkersExit() 后退出。join 可能阻塞
//      最多 ~3s (设计内) 。
//   ⑤ 关 fd: 此后再进本函数会误关复用 fd——幂等守卫在编排层 stop()。
// ============================================================
void NetSender::stopSenderThreads() {
    // ① processor
    processor_running_.store(false, std::memory_order_relaxed);
    if (processor_thread_.joinable()) {
        processor_thread_.join();
    }
    // ② encoders
    encoder_running_.store(false, std::memory_order_relaxed);
    for (auto& t : encoder_threads_) {
        if (t.joinable()) {
            t.join();
        }
    }
    // ③ senders
    sender_running_.store(false, std::memory_order_relaxed);
    for (auto& t : sender_threads_) {
        if (t.joinable()) {
            t.join();
        }
    }
    // [HOLE-HEAL] 自愈统计: fetcher 已在 stop() ① 停止，计数至此封板。
    // 规范: 两者都应为 0——非 0 说明发送端环被覆盖 (消费端停顿 >2s) ，属故障信号。
    {
        const uint64_t ok = hole_heal_ok_.load(std::memory_order_relaxed);
        const uint64_t miss = hole_heal_miss_.load(std::memory_order_relaxed);
        if (ok == 0 && miss == 0) {
            LOG_INFO("[HOLE-HEAL] ok=0 miss=0 ✓ (发送端环无覆盖) ");
        } else {
            LOG_ERROR("[HOLE-HEAL] ok=%llu miss=%llu (规范应为 0/0；非 0 = 发送端环被覆盖，即消费端停顿 >2s 的故障信号) ",
                      (unsigned long long)ok, (unsigned long long)miss);
        }
    }
    // ④ TCP 重传: [TAIL-CLOSE] 宽限先行
    // 原委: 接收端 committer 要 200ms 停滞触发 + 500ms 探测节拍才发首个流尾请求
    // ([TAIL-PROBE-WIDE] 2048 条/次) ；原实现在此立刻置 retransmit_running_=false 并
    // shutdown(listen)，TCP 服务 2ms 内消失 (日志实锤: 16.153 停引擎、16.155 acceptor
    // 退出、16.349 接收端首个尾探) ——流尾 896 条永远等不到服务。原 200ms TAIL-GRACE
    // 睡在 TCP 停止之后，服务早已不在。
    // 原理: 只置 retransmit_shutdown_，让 acceptor 既有宽限分支 (idle≥1.5s || since≥3s) 
    // 接管: 期间 acceptor 照常收连接、worker 照常服务。退出时刻分两种: 有连接在时，
    // worker 心跳每 500ms 刷新 retransmit_last_activity_us_，idle≥1.5s 分支不触发，
    // 实际按 since≥3s 上限退出 (停机日志 sender.stop() ≈3s 属设计内) ；无连接时
    // idle 分支生效、~1.5s 退出。★ retransmit_last_activity_us_ 必须刷新: 干净运行时它
    // 还是 0，idle = now − 0 会让宽限分支立即退出。
    retransmit_shutdown_.store(true, std::memory_order_release);
    retransmit_shutdown_time_us_.store(nowUsSinceEpoch(), std::memory_order_relaxed);
    retransmit_last_activity_us_.store(nowUsSinceEpoch(), std::memory_order_relaxed);
    {
        uint64_t one = 1;
        ssize_t r = ::write(tcp_shutdown_eventfd_, &one, sizeof(one));
        (void)r; // 只是唤醒 epoll_wait；acceptor 回到宽限分支重新判定，不会提前退出
    }
    if (tcp_acceptor_thread_.joinable()) {
        tcp_acceptor_thread_.join();   // ≤3s (设计内，acceptor 已 waitAllWorkersExit) 
    }
    // 防御纵深 (原 [FIX-SD3-②]) : 此刻 listen 已无服务，shutdown 仅防未来改动让 acceptor 卡死
    retransmit_running_.store(false, std::memory_order_relaxed);
    if (tcp_listen_sock_ != INVALID_SOCK) {
        ::shutdown(tcp_listen_sock_, SHUT_RDWR);
    }
    // ⑤ fd 收尾
    for (int i = 0; i < NET_UDP_TX_LANES; ++i) {
        if (udp_socks_[i] != INVALID_SOCK) {
            CLOSE_SOCKET(udp_socks_[i]);
            udp_socks_[i] = INVALID_SOCK;
        }
    }
    if (tcp_listen_sock_ != INVALID_SOCK) {
        CLOSE_SOCKET(tcp_listen_sock_);
        tcp_listen_sock_ = INVALID_SOCK;
    }
    if (tcp_epoll_fd_ >= 0) {
        ::close(tcp_epoll_fd_);
        tcp_epoll_fd_ = -1;
    }
    if (tcp_shutdown_eventfd_ >= 0) {
        ::close(tcp_shutdown_eventfd_);
        tcp_shutdown_eventfd_ = -1;
    }
}
// 从 DataFetcher 处收集并调度进编码流程
void NetSender::encodeDispatch() {
    int core = CorePlanner::instance().acquireExclusive(
        CoreRole::PROCESSOR, 
        "net-sender-processor"
    );
    if (core >= 0) pin_thread_to_core(core);

    LOG_INFO("数据处理器线程启动");
    FECBlock* current = nullptr;
    uint64_t processed = 0;

    constexpr int64_t IDLE_FLUSH_MS = 50;
    // constexpr int BATCH_POP = 64; // 已退休, 挪进 GlobalConfig.h
    int idle_spins = 0;   // [IDLE-PARK-S] 空闲回退计数

    auto last_data_time = std::chrono::steady_clock::now();
    // 捕获 current, 四处调用点都要“送走并清空”，抽出来避免四处复制粘贴漏掉 current = nullptr
    auto flush_current = [&](FlushReason reason) {
        // FECBlock 存在且越过最小发送阈值
        if (current && current->k >= FECConfig::K_MIN) {
            // 发送原因
            current->flushReason = reason;
            PROBE_RECORD(PROBE_SEND_ENCODE, current->dataSeqs[0], current->k);
            // [MODIFIED] 背压: encode_queue_ 达到高水位时[编码性能不足]阻塞等待。
            // FECBlockEncoderLoop 仍在排空队列，所以这里会自然解除阻塞。
            // yield() 让出 CPU，避免与 encoder 线程争锁。
            while (true) {
                {
                    std::lock_guard<std::mutex> lk(encode_mu_);
                    // 编码队列未触及高水位
                    if (encode_queue_.size() < ENCODE_QUEUE_HIGH_WATERMARK) {
                        // 入队等待后续编码
                        encode_queue_.push_back(current);
                        // 不背压
                        break;
                    }
                }
                std::this_thread::yield();
            }
            // FECBlock 内包过少, 未越过最小发送阈值
        } else {
            // 当前 profile FECConfig::K_MIN 为 1, 永远不会触发
            delete current;
        }
        // 清空
        current = nullptr;
    };

    SenderDataItem batch[SENDER_PROCESSOR_BATCH];

    while (processor_running_.load(std::memory_order_relaxed)) {
        // [批量]取"当下有的"，不等满
        const int n = input_queue_.popBatch(batch, SENDER_PROCESSOR_BATCH);
        // 队列空闲
        if (n == 0) {
            // [IDLE-PARK-S] 自旋 → 渐进 sleep (50ms 空闲 flush 检查保留原位，每次醒来照做) 
            idleBackoff(idle_spins);
            if (current && current->k >= FECConfig::K_MIN) {
                auto now = std::chrono::steady_clock::now();
                auto idle_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                    now - last_data_time).count();
                // 超时兜底
                if (idle_ms >= IDLE_FLUSH_MS) {
                    LOG_DEBUG("[FEC] 块 %u 空闲超时组装完成: 序号 %llu ~ %llu, "
                              "数据包数 %d, idle=%lldms",
                              current->blockId,
                              (unsigned long long)current->dataSeqs[0],
                              (unsigned long long)current->dataSeqs[current->k - 1],
                              current->k,
                              (long long)idle_ms);
                    // 立即入队等待编码
                    flush_current(FlushReason::FLUSH_TIMEOUT);
                    last_data_time = now;
                }
            }
            continue;
        }

        idle_spins = 0;   // [IDLE-PARK-S] 取到数据，回退归零

        for (int i = 0; i < n; ++i) {
            // [B-3] 块内 seq 必须连续: 接收端按 seq = minSeq + packetIndex 还原，
            //       中间有洞会让洞之后的所有消息整体前移一位 (内容与 seq 错配) ，
            //       且错配后的载荷长度/CRC 都合法，业务侧无法发现。
            //       DataFetcher 跳到空洞时会产生这种不连续，因此这里必须切块，
            //       让"洞"落在块边界上，由接收端的空洞语义 (markEmpty) 处理。
            //       发送端不太可能触发,
            if (current 
             && current->k > 0 
             && batch[i].seq != current->dataSeqs[current->k - 1] + 1) {
                LOG_WARN(1000, "[SENDER-GAP] seq 不连续 %llu -> %llu，切块",
                         (unsigned long long)current->dataSeqs[current->k - 1],
                         (unsigned long long)batch[i].seq);
                // 立即入队等待编码
                flush_current(FlushReason::FLUSH_GAP);   // 或复用 FLUSH_TIMEOUT
                // current = nullptr;
            }
            // 已入队过并置空
            if (!current) {
                // 拿新 block id
                uint16_t id = fec_block_id_counter_.fetch_add(1, std::memory_order_relaxed);
                // 建新 FECBlock
                current = new FECBlock(id, FECConfig::currentProfile);
            }
            // 攒块
            size_t offset = current->k * FECConfig::SYMBOL_SIZE;
            memcpy(&current->buffer[offset], batch[i].payload, batch[i].len);
            if (batch[i].owned) { 
                delete[] batch[i].payload; 
                batch[i].payload = nullptr; 
                batch[i].owned = false; 
            }   // [HOLE-HEAL]
            current->dataSeqs[current->k] = batch[i].seq;
            current->dataLens[current->k] = batch[i].len;
            current->fragStates[current->k] = batch[i].fragState;   // [B-2]
            current->k++;
            ++processed;
            // 攒满入队
            if (current->isFull()) {
                flush_current(FlushReason::FLUSH_FULL);
            }
        }

        last_data_time = std::chrono::steady_clock::now();
    }

    // drain
    SenderDataItem item;

    while (input_queue_.pop(item)) {
        // [B-3] 块内 seq 必须连续: 接收端按 seq = minSeq + packetIndex 还原，
        //       中间有洞会让洞之后的所有消息整体前移一位 (内容与 seq 错配) ，
        //       且错配后的载荷长度/CRC 都合法，业务侧无法发现。
        //       DataFetcher 跳到空洞时会产生这种不连续，因此这里必须切块，
        //       让"洞"落在块边界上，由接收端的空洞语义 (markEmpty) 处理。
        if (current && current->k > 0 &&
            item.seq != current->dataSeqs[current->k - 1] + 1) {
            // [FIX-1] drain 循环里没有 batch/i (那是上面 while(pop) 的局部数组) ，
            //   这里只能取 item.seq。原来直接照抄 batch[i].seq 会编译不过。
            LOG_WARN(1000, "[SENDER-GAP] seq 不连续 %llu -> %llu，切块",
                        (unsigned long long)current->dataSeqs[current->k - 1],
                        (unsigned long long)item.seq);
            flush_current(FlushReason::FLUSH_GAP);   // 或复用 FLUSH_TIMEOUT
            // current = nullptr;
        }
        if (!current) {
            uint16_t id = fec_block_id_counter_.fetch_add(1, std::memory_order_relaxed);
            current = new FECBlock(id, FECConfig::currentProfile);
        }
        size_t offset = current->k * FECConfig::SYMBOL_SIZE;
        memcpy(&current->buffer[offset], item.payload, item.len);
        if (item.owned) { 
            delete[] item.payload; 
            item.payload = nullptr; 
            item.owned = false; 
        }   // [HOLE-HEAL] drain 同款
        current->dataSeqs[current->k] = item.seq;
        current->dataLens[current->k] = item.len;
        current->fragStates[current->k] = item.fragState;   // [B-2]
        current->k++;
        ++processed;
        if (current->isFull()) {
            flush_current(FlushReason::FLUSH_FULL);
        }
    }
    flush_current(FlushReason::FLUSH_EOF);

    processed_count_.fetch_add(processed, std::memory_order_relaxed);
    LOG_INFO("数据处理器线程退出，共处理 %llu 条消息",
             (unsigned long long)processed);
}

void NetSender::FECBlockEncoderLoop() {
    static std::atomic<int> enc_idx{0};
    int my_idx = enc_idx.fetch_add(1, std::memory_order_relaxed);

    auto pool = CorePlanner::instance().acquirePool(
                    CoreRole::ENCODER_POOL, 
                    "net-sender-encoder"
                );

    if (!pool.empty()) {
        int core = pool[my_idx % pool.size()];
        pin_thread_to_core(core);
    }
    // 一次性 profile 自检
    static std::once_flag fec_check_flag;
    std::call_once(fec_check_flag, []() {
        LOG_INFO("[FEC-CHECK] profile=%s DATA_K=%d REDUNDANT_M=%d "
                 "ACTUAL_N=%d BATCH_SIZE=%d",
                 FECConfig::profileName,
                 FECConfig::DATA_K, FECConfig::REDUNDANT_M,
                 FECConfig::ACTUAL_N, FECConfig::BATCH_SIZE);
    });
    // ============================================================
    // [P0-1] 预计算乘法表
    //   s_mul_tables[c][x] = gf_mul(c, x)
    //   编码内层从 gf_mul (含分支 + 2 次表查找) 变成一次查表
    //   大小: 256×256 = 64KB，只读，进程内一份，全编码线程共享
    //   C++11 magic static: 线程安全初始化，仅首次进入时执行
    // ============================================================
    static const uint8_t (*s_mul_tables)[256] =
        []() -> const uint8_t (*)[256] {
            static uint8_t tables[256][256];
            for (int c = 0; c < 256; ++c) {
                for (int x = 0; x < 256; ++x) {
                    tables[c][x] = shortrs::gf_mul(
                        static_cast<uint8_t>(c),
                        static_cast<uint8_t>(x));
                }
            }
            return tables;
        }();

    const int red_m  = FECConfig::REDUNDANT_M;

    // [P0-1] 当前 profile 的编码矩阵行指针
    //   非 static: 防止多实例 NetSender 时指针指向别的实例
    std::vector<const uint8_t*> mat_rows;
    mat_rows.reserve(red_m);
    for (int i = 0; i < red_m; ++i) {
        mat_rows.push_back(rs_encoder_->mat_row(i));
    }

    // [P3-3] 半字节表引用每线程取一次: 原先在 gf256_encode_accum_row 里
    // 每个 (j,i) 对调两次 get_half_tables()——每次一个 magic-static 守卫读，
    // 256 对/块 → ~512 次守卫读/块，纯开销。提升后一次取引用，函数变纯。
    const HalfNibbleTables& half_tables = get_half_tables();
    (void)half_tables;   // 标量回退构建下未使用，压 unused 警告

    constexpr int BATCH_TAKE = 4;

    uint64_t encoded_blocks = 0;
    FECBlock* blocks[BATCH_TAKE];
    // [BASELINE] 保留统计，优化后同口径对比
    // [FIX-SAMPLE] 采样无界增长修复: 封顶 1<<16 后原地对半抽稀。
    // 原委: push_back 每块 4B，25k 块/s → ~100KB/s → ~360MB/小时，
    //       长跑进程缓慢吃内存。
    // 原理: 满 kSampleCap 时保留偶数位——旧样本从"每 S 块一个"变为
    //       "每 2S 块一个"，与新步长等密度 → 新旧样本等权；
    //       步长翻倍后覆盖时间跨度 ×2，内存恒定 256KB/线程。
    //       对数抽稀永不溢出: 步长达到 2^32 需 ~10^14 块，远超进程寿命；
    //       tick 用 uint64，wrap 不可达。
    //       已知代价: 抽稀会丢弃个别极值样本——max 可能低估，
    //       P50/P90/P99 口径不受影响 (等权抽样下无偏) 。
    constexpr size_t kSampleCap = 1u << 16;   // 65536 条 × 4B = 256KB
    int idle_spins = 0;   // [IDLE-PARK-S] 空闲回退计数
    uint64_t sample_tick = 0;
    uint64_t sample_stride = 1;
    std::vector<uint32_t> encode_us_samples;
    encode_us_samples.reserve(kSampleCap);

    while (true) {
        int n = 0;
        {
            std::lock_guard<std::mutex> lk(encode_mu_);
            while (n < BATCH_TAKE && !encode_queue_.empty()) {
                blocks[n++] = encode_queue_.front();
                encode_queue_.pop_front();
            }

            if (n == 0 && !encoder_running_.load(std::memory_order_relaxed)) {
                break;
            }
        }

        if (n == 0) {
            // 空闲: idleBackoff 前 20000 次纯 yield (≈2–6ms 窗口，远大于满载时块间空隙) 
            // 之后 100µs→500µs→1ms 三档 sleep。
            // 满载永远到不了 sleep；空闲→活跃的第一块 +≤1ms。
            idleBackoff(idle_spins);   // [IDLE-PARK-S]
            continue;
        }

        idle_spins = 0;   // [IDLE-PARK-S] 取到块，回退归零

        for (int bi = 0; bi < n; ++bi) {
            FECBlock* block = blocks[bi];
            const int actualK = block->k;

            auto t0 = std::chrono::steady_clock::now();
            // ============================================================
            // [P0-1] 编码主循环重排
            //
            // 旧实现: 外层 b (字节位置) ，内层 i (冗余行) ，最内层 j (数据包) 
            //   - 每 b 迭代要从 32 个不同 cache line 各读 1 字节
            //   - 每字节调 gf_mul 一次 (含分支 + 2 次表查找) 
            //
            // 新实现: 外层 j (数据包) ，内层 i (冗余行) ，最内层 b (字节位置) 
            //   - data_j 一次加载，复用于 red_m 个冗余行
            //   - 内层只做 tbl[data_j[b]] 查表 + XOR: 无分支、无依赖链
            //   - 编译器可自动向量化
            //
            // 直接使用 block->buffer 的冗余区作为累加缓冲: 
            //   冗余区起点 = DATA_K * SYMBOL_SIZE = 8192
            //   每行 SYMBOL_SIZE = 256 字节 = 4 cache line
            //   无需最后的 memcpy 写回
            // ============================================================
            uint8_t (*parity_acc)[FECConfig::SYMBOL_SIZE] =
                reinterpret_cast<uint8_t (*)[FECConfig::SYMBOL_SIZE]>(
                    &block->buffer[FECConfig::DATA_K * FECConfig::SYMBOL_SIZE]);

            std::memset(parity_acc, 0, red_m * FECConfig::SYMBOL_SIZE);

            for (int j = 0; j < actualK; ++j) {
                const uint8_t* data_j =
                    &block->buffer[j * FECConfig::SYMBOL_SIZE];

                int len_j = static_cast<int>(block->dataLens[j]);
                if (len_j > static_cast<int>(FECConfig::SYMBOL_SIZE)) {
                    len_j = static_cast<int>(FECConfig::SYMBOL_SIZE);
                }
                if (len_j <= 0) continue;

                for (int i = 0; i < red_m; ++i) {
                    const uint8_t c = mat_rows[i][j];
                    if (c == 0) continue;
                    if (c == 1) {
                        // [P3-2] 恒等系数: 纯 XOR，免查表
                        gf256_xor_row(data_j, parity_acc[i], static_cast<size_t>(len_j));
                        continue;
                    }
                    gf256_encode_accum_row(data_j, parity_acc[i], static_cast<size_t>(len_j),
                                        c, s_mul_tables[c], half_tables);
                }
            }

            auto t1 = std::chrono::steady_clock::now();
            uint32_t us = static_cast<uint32_t>(
                std::chrono::duration_cast<std::chrono::microseconds>(
                    t1 - t0).count());
            // [FIX-SAMPLE] 步长采样: 满则原地对半抽稀再入列
            ++sample_tick;
            if ((sample_tick % sample_stride) == 0) {
                if (encode_us_samples.size() >= kSampleCap) {
                    for (size_t si = 0; si < kSampleCap / 2; ++si) {
                        encode_us_samples[si] = encode_us_samples[2 * si];
                    }
                    encode_us_samples.resize(kSampleCap / 2);
                    sample_stride <<= 1;
                }
                encode_us_samples.push_back(us);
            }

            PROBE_RECORD(PROBE_FEC_ENCODE, block->dataSeqs[0],
                         (block->blockId << 16) | block->k);
            fec_stats_.blocksEncoded.fetch_add(1, std::memory_order_relaxed);
            // 路由
            const int qidx = routeBlock(block);
            while (!encoded_pending_queues_[qidx]->push(block)) {
                CPU_PAUSE();
            }
            ++encoded_blocks;
        }
    }
    // [BASELINE] 统计输出
    if (!encode_us_samples.empty()) {
        std::sort(encode_us_samples.begin(), encode_us_samples.end());
        size_t n_samples = encode_us_samples.size();
        uint64_t sum = 0;
        for (auto v : encode_us_samples) sum += v;

        uint64_t avg_us = sum / n_samples;
        uint32_t p50 = encode_us_samples[n_samples * 50 / 100];
        uint32_t p90 = encode_us_samples[n_samples * 90 / 100];
        uint32_t p99 = encode_us_samples[n_samples * 99 / 100];

        LOG_INFO("[FEC-ENCODE-BASELINE] thread=%d n=%zu stride=%llu "
                 "avg=%llu us P50=%u P90=%u P99=%u min=%u max=%u",
                 my_idx, n_samples, 
                 (unsigned long long)sample_stride,
                 (unsigned long long)avg_us,
                 p50, p90, p99,
                 encode_us_samples.front(), encode_us_samples.back());
    }

    encoded_count_.fetch_add(encoded_blocks, std::memory_order_relaxed);
    LOG_INFO("编码线程退出，共编码 %llu 个 FEC 块",
             (unsigned long long)encoded_blocks);
}
// 
void NetSender::UDPSwiftTXLane(int idx) {
    std::string tag = "net-sender-sender-" + std::to_string(idx);
    int core = CorePlanner::instance().acquireExclusive(CoreRole::SENDER, tag);
    if (core >= 0) {
        pin_thread_to_core(core);
        LOG_INFO("Sender[%d] bound to core %d", idx, core);
    } else {
        LOG_WARN("Sender[%d] unbound (no core available)", idx);
    }

    LOG_INFO("Sender[%d] thread started, socket=%d",
             idx, 
             (int)udp_socks_[idx]);
    // 一次性堆分配 (离开作用域自动析构)
    std::unique_ptr<UDPLaneBatch> sending_batch(new UDPLaneBatch());
    // 绑定队列指针
    MPSCQueue<FECBlock*, ENCODED_PENDING_QUEUE_DEPTH>* sending_queue = encoded_pending_queues_[idx].get();
    // 队列/socket 提升为局部变量: 热循环里免 this->encoded_pending_queues_[idx] 的两次寻址。
    socket_t my_sock = udp_socks_[idx];
    // [IDLE-PARK-S] 空闲回退计数
    int idle_spins = 0;
    // 统计六件套是线程本地普通变量，无原子——单写者、退出前统一打印，零同步开销。
    // 这个模式值得记住: 所有 UDPSwiftTXLane 统计都不进 fec_stats_ 原子，直到发送点。
    uint64_t sm_total_us   = 0;
    uint64_t sm_max_us     = 0;
    uint64_t sm_count      = 0;
    uint64_t sm_partial    = 0;
    uint64_t sm_error      = 0;
    uint64_t sm_sent_total = 0;
    // FECBlockEncode -> TXLane 不需要再批量化
    // block 天然就是批量的
    while (true) {
        FECBlock* block = nullptr;
        // 出队
        if (!sending_queue->pop(block)) {
            // 队空才检查 running, 排水契约
            if (!sender_running_.load(std::memory_order_relaxed)) break;
            // [IDLE-PARK-S] 原立即 yield 让核无成本，但空闲期 8 个
            // sender 各烧 ~100%。改为渐进回退: 满载时块间空隙 ~330µs
            // 远小于自旋窗口，永远到不了 sleep，零影响；真空闲才 1ms 节拍。
            idleBackoff(idle_spins);
            continue;
        }
        // [IDLE-PARK-S] 取到块，回退归零
        idle_spins = 0;   
        // FEC 层有填充包, batch 一定是满 block
        const int totalPackets = FECConfig::ACTUAL_N;
        const uint64_t minSeq = block->dataSeqs[0];
        const uint64_t maxSeq = block->dataSeqs[block->k - 1];
        // 计数索引置 0
        sending_batch->reset();
        // FEC 层有填充包, batch 一定是满 block
        sending_batch->count = totalPackets;
        // [B-2] 块级末片位图: 一次算好，块内 40 个包全填同一个值。
        //   "末片"= LAST 或 SINGLE —— 这两个状态都表示"一条消息在这里收尾"。
        uint32_t endMask = 0;
        for (int j = 0; j < block->k; ++j) {
            const uint8_t st = block->fragStates[j];
            if (st == FRAG_LAST || st == FRAG_SINGLE) endMask |= (1u << j);
        }

        for (int packetIndex = 0; packetIndex < totalPackets; ++packetIndex) {
            PacketHeader* hdr = sending_batch->getHeader(packetIndex);
            const bool is_redundant = (packetIndex >= FECConfig::DATA_K);
            const bool is_filler    = (packetIndex >= block->k) &&
                                      (packetIndex < FECConfig::DATA_K);

            uint32_t packetLen;
            // 数据包长度
            if (packetIndex < block->k) packetLen = block->dataLens[packetIndex];
            // 冗余包长度
            else if (is_redundant)      packetLen = FECConfig::SYMBOL_SIZE;
            // 填充包长度
            else                        packetLen = 0;
            // block 序号下阈
            hdr->minSeq      = minSeq;
            // block 序号上阈
            hdr->maxSeq      = maxSeq;
            // packet 在 block[minSeq, maxSeq] 内的位置[相对于 minSeq 的偏移量]
            hdr->packetIndex = static_cast<uint16_t>(packetIndex);
            // 将三个字段打包[将 packet 对齐到 32 字节]
            hdr->flags       = packFlags(is_redundant, is_filler, block->profileId);
            // 获取分片状态
            const uint8_t st =
                (packetIndex < block->k) 
              ? static_cast<FragStateEnum>(block->fragStates[packetIndex])
              : FRAG_UNKNOWN;   // 冗余/filler 没有分片语义
            // 分片状态
            hdr->fragState   = st;
            // 块内末片位图
            hdr->endMask     = endMask;
            // lastFragLen 只在"本片是末片"时有效；非末片填 0 (接收端按 endMask 判断，不会读它) 
            hdr->lastFragLen = static_cast<uint8_t>(
                (packetIndex < block->k && (st == FRAG_LAST || st == FRAG_SINGLE))
              ? (packetLen & 0xFFu) 
              : 0u
            );
            // 协议版本号
            hdr->version     = FECConfig::PROTOCOL_VERSION;
            // 数据发送的原因[用于统计]
            hdr->flushReason = block->flushReason;
            // CRC 置 0
            hdr->crc         = 0;
            // 对填充包不生效
            if (packetLen > 0) {
                const uint8_t* payloadPtr =
                    block->buffer + packetIndex * FECConfig::SYMBOL_SIZE;
                // 计算 CRC
                hdr->crc = crc32_calc(payloadPtr, packetLen);
            }

            struct iovec* iov = &sending_batch->iovs[packetIndex * 2];
            iov[0].iov_base = hdr;
            iov[0].iov_len  = sizeof(PacketHeader);
            iov[1].iov_base = block->buffer + packetIndex * FECConfig::SYMBOL_SIZE;
            iov[1].iov_len  = packetLen;
            // 实际消息负载
            struct mmsghdr* msg = &sending_batch->msgs[packetIndex];
            // 目的地址
            msg->msg_hdr.msg_name    = &mcast_addrs_[idx];
            msg->msg_hdr.msg_namelen = sizeof(mcast_addrs_[idx]);
            msg->msg_hdr.msg_iov     = iov;
            msg->msg_hdr.msg_iovlen  = 2;
            msg->msg_hdr.msg_flags   = 0;
            msg->msg_len             = 0;
        }

        auto t0 = std::chrono::steady_clock::now();
        int ret = sendmmsg(my_sock, sending_batch->msgs, totalPackets, 0);
        auto t1 = std::chrono::steady_clock::now();

        uint64_t us = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count());
        sm_total_us += us;
        sm_count++;
        if (us > sm_max_us) sm_max_us = us;

        if (ret != totalPackets) {
            if (ret < 0) {
                sm_error++;

#if !defined(_WIN32)
                // [MTU] EMSGSIZE(90) 只可能是"包比 MTU 大": 这台机器的 SYMBOL_BYTES
                //       与实际链路 MTU 不匹配。这是配置问题，不是网络抖动，必须点名。
                if (errno == EMSGSIZE) {
                    LOG_ERROR("Sender[%d] 数据报超过 MTU: SYMBOL_BYTES=%u + 包头=%u "
                              "超出 %u 字节预算 (NIC_MTU_BYTES=%u) ；"
                              "请调小 SYMBOL_BYTES，或把 NIC_MTU_BYTES 改成实际链路 MTU",
                              idx, (unsigned)FECConfig::SYMBOL_SIZE,
                              (unsigned)sizeof(PacketHeader),
                              (unsigned)UDP_PAYLOAD_MAX, (unsigned)NIC_MTU_BYTES);
                }
#endif
                LOG_WARN(1000, "Sender[%d] sendmmsg FAILED: ret=%d errno=%d (%s)",
                         idx, ret, errno, strerror(errno));
            } else {
                sm_partial++;
                LOG_WARN(1000, "Sender[%d] sendmmsg partial: %d/%d",
                         idx, ret, totalPackets);
            }
        }

        const int sent = (ret > 0) ? ret : 0;
        sm_sent_total += sent;

        if (sm_count % 10000 == 0) {
            double avg_us = (double)sm_total_us / (double)sm_count;
            LOG_INFO("[Sender %d] sendmmsg: avg=%.1f us, max=%llu us, "
                     "partial=%llu, error=%llu, count=%llu, sent=%llu, "
                     "packets/block=%d",
                     idx, avg_us, (unsigned long long)sm_max_us,
                     (unsigned long long)sm_partial,
                     (unsigned long long)sm_error,
                     (unsigned long long)sm_count,
                     (unsigned long long)sm_sent_total,
                     totalPackets);
        }

        udp_sent_.fetch_add(sent, std::memory_order_relaxed);
        fec_stats_.packetsSent.fetch_add(sent, std::memory_order_relaxed);
        fec_stats_.dataPacketsSent.fetch_add(block->k, std::memory_order_relaxed);
        fec_stats_.redundantPacketsSent.fetch_add(FECConfig::REDUNDANT_M,
                                                  std::memory_order_relaxed);
        fec_stats_.batchesSent.fetch_add(1, std::memory_order_relaxed);

        delete block;
    }

    if (sm_count > 0) {
        double avg_us = (double)sm_total_us / (double)sm_count;
        LOG_INFO("[Sender %d] FINAL: avg=%.1f us, max=%llu us, "
                 "partial=%llu, error=%llu, count=%llu, throughput=%.0f blocks/s",
                 idx, avg_us, (unsigned long long)sm_max_us,
                 (unsigned long long)sm_partial,
                 (unsigned long long)sm_error,
                 (unsigned long long)sm_count,
                 avg_us > 0 ? 1e6 / avg_us : 0.0);
    }
    LOG_INFO("Sender[%d] thread exiting", idx);
}

// ============================================================
// [P1-4] TokenBucket 实现
//   [修复] 去掉全部 const 限定: refillLocked / available 有副作用
//    (修改 tokens_/last_) ，项目约定禁用 mutable，因此改为非 const。
// ============================================================
NetSender::TokenBucket::TokenBucket(double rate_bytes_per_sec,
                                     double burst_bytes)
    : rate_(rate_bytes_per_sec),
      burst_(burst_bytes),
      tokens_(burst_bytes),
      last_(std::chrono::steady_clock::now()) {}

void NetSender::TokenBucket::refillLocked() {
    auto now = std::chrono::steady_clock::now();
    double elapsed = std::chrono::duration<double>(now - last_).count();
    tokens_ = std::min(burst_, tokens_ + elapsed * rate_);
    last_ = now;
}

bool NetSender::TokenBucket::tryConsume(double n) {
    std::lock_guard<std::mutex> lk(mu_);
    refillLocked();
    if (tokens_ >= n) {
        tokens_ -= n;
        return true;
    }
    return false;
}

void NetSender::TokenBucket::setRate(double bytes_per_sec, double burst_bytes) {
    std::lock_guard<std::mutex> lk(mu_);
    rate_ = bytes_per_sec;
    burst_ = burst_bytes;
}

double NetSender::TokenBucket::available() {
    std::lock_guard<std::mutex> lk(mu_);
    refillLocked();
    return tokens_;
}

// ============================================================
// tcpAcceptorLoop —— 单线程 epoll acceptor
//   - 监听 tcp_listen_sock_ (新连接) 与 tcp_shutdown_eventfd_ (退出信号) 
//   - 每次 accept 分配一个 worker slot 并 spawn 一个 worker 线程
//   - 达 worker 上限时拒绝连接
//   - 退出前 waitAllWorkersExit()
// ============================================================
void NetSender::tcpAcceptorLoop() {
    struct epoll_event ev;
    ev.events = EPOLLIN;
    ev.data.fd = tcp_listen_sock_;
    if (::epoll_ctl(tcp_epoll_fd_, EPOLL_CTL_ADD, tcp_listen_sock_, &ev) < 0) {
        LOG_ERROR_SYS("[SENDER-RETRANS] epoll_ctl ADD listen failed");
        return;
    }
    ev.events = EPOLLIN;
    ev.data.fd = tcp_shutdown_eventfd_;
    if (::epoll_ctl(tcp_epoll_fd_, EPOLL_CTL_ADD, tcp_shutdown_eventfd_, &ev) < 0) {
        LOG_ERROR_SYS("[SENDER-RETRANS] epoll_ctl ADD shutdown_eventfd failed");
        return;
    }

    constexpr int MAX_EVENTS = 8;
    struct epoll_event events[MAX_EVENTS];
    bool listen_down = false;   // ← 新增: 监听 fd 已失效，强制退出

    while (retransmit_running_.load(std::memory_order_relaxed)) {
        int n = ::epoll_wait(tcp_epoll_fd_, events, MAX_EVENTS, 100 /*ms*/);
        if (n < 0) {
            if (errno == EINTR) continue;
            LOG_WARN_SYS("[SENDER-RETRANS] epoll_wait failed");
            break;
        }

        if (retransmit_shutdown_.load(std::memory_order_acquire)) {
            uint64_t now     = nowUsSinceEpoch();
            uint64_t last    = retransmit_last_activity_us_.load(std::memory_order_acquire);
            uint64_t started = retransmit_shutdown_time_us_.load(std::memory_order_acquire);
            uint64_t idle_us = now - last;
            uint64_t since_us = now - started;
            if (idle_us >= TCP_IDLE_US || since_us >= TCP_MAX_GRACE_US) {
                LOG_INFO("[SENDER-RETRANS] acceptor 优雅退出: idle=%llu ms, since_shutdown=%llu ms",
                         (unsigned long long)(idle_us / 1000),
                         (unsigned long long)(since_us / 1000));
                break;
            }
        }

        for (int i = 0; i < n; ++i) {
            int fd = events[i].data.fd;

            if (fd == tcp_shutdown_eventfd_) {
                uint64_t val;
                ssize_t r = ::read(tcp_shutdown_eventfd_, &val, sizeof(val));
                (void)r;
                continue;
            }

            if (fd != tcp_listen_sock_) continue;

            while (retransmit_running_.load(std::memory_order_relaxed)) {
                struct sockaddr_in cli;
                socklen_t clen = sizeof(cli);
                socket_t client_fd = ::accept(tcp_listen_sock_,
                                              (struct sockaddr*)&cli, 
                                              &clen);
                if (client_fd == INVALID_SOCK) {
                    if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                    if (errno == EINTR) continue;
                    // ★ 监听 fd 已被 stop() shutdown (EINVAL) 或 close (EBADF) : 
                    //   不可能再有新连接，立即强制退出，不进宽限期空转
                    if (errno == EINVAL || errno == EBADF || errno == ECONNABORTED) {
                        LOG_INFO("[SENDER-RETRANS] 监听 fd 已失效 (errno=%d)，acceptor 强制退出",
                                errno);
                        listen_down = true;
                        break;
                    }
                    LOG_WARN_SYS("[SENDER-RETRANS] accept failed (errno=%d: %s)", errno, strerror(errno));
                    break;
                }

                // [FIX-THRU-2] 原委: 默认 SO_SNDBUF (~200KB) 装不下 4MB 级响应，
                // send 阻塞/EAGAIN 使吞吐被缓冲卡死。TCP_NODELAY 确保小响应
                // 不被 Nagle 拖 40ms。
                int buf = 64 * 1024 * 1024;
                setsockopt(client_fd, SOL_SOCKET, SO_SNDBUFFORCE, &buf, sizeof(buf));
                int nodelay = 1;
                setsockopt(client_fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));

                int slot = -1;
                for (int j = 0; j < RETRANS_MAX_WORKERS; ++j) {
                    socket_t expected = INVALID_SOCK;
                    if (worker_slots_[j].compare_exchange_strong(
                            expected, client_fd, std::memory_order_acq_rel)) {
                        slot = j;
                        break;
                    }
                }
                if (slot < 0) {
                    // ★ P0-2: 加 1000ms 窗口
                    LOG_WARN(1000, "[SENDER-RETRANS] worker 已达上限 %d，拒绝连接 fd=%d",
                             RETRANS_MAX_WORKERS, (int)client_fd);
                    CLOSE_SOCKET(client_fd);
                    continue;
                }

                {
                    struct timeval tv;
                    tv.tv_sec  = 2;
                    tv.tv_usec = 0;
                    setsockopt(client_fd, SOL_SOCKET, SO_SNDTIMEO,
                               reinterpret_cast<const char*>(&tv), sizeof(tv));
                    setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO,
                               reinterpret_cast<const char*>(&tv), sizeof(tv));
                }

                worker_count_.fetch_add(1, std::memory_order_relaxed);
                retransmit_last_activity_us_.store(nowUsSinceEpoch(),
                                                   std::memory_order_relaxed);

                PROBE_RECORD(PROBE_RETRANSMIT_CONNECT, client_fd, 0);
                rd_accept_count_.fetch_add(1, std::memory_order_relaxed);
                LOG_INFO("[SENDER-RETRANS] accepted fd=%d slot=%d worker_count=%d",
                         (int)client_fd, slot,
                         worker_count_.load(std::memory_order_relaxed));

                std::thread(&NetSender::tcpClientLoop, this, client_fd, slot).detach();
            }
        }

        if (listen_down) break;   // ← 新增: 监听已死，跳出外层
    }

    waitAllWorkersExit();
    LOG_INFO("[SENDER-RETRANS] acceptor 退出");
}

// ============================================================
// tcpClientLoop —— 每个 TCP 连接一个 worker 线程
//   [MODIFIED] 用 epoll 替代 poll: worker 自建 epoll_fd，只监听 client_fd。
//   epoll_wait 的 timeout=100ms 用于心跳定时。
// ============================================================
void NetSender::tcpClientLoop(socket_t fd, int slot) {
    // ============================================================
    // [P1-4] 绑核: TCP 重传 worker 池化绑核
    //   原委: 原 worker 无绑核，与 UDP sender / encoder / WAL 竞争 CPU。
    //   原理: TCP_RETRANS_POOL 池 (默认 4 核) ，按 worker_id 分配。
    //   RETRANS_MAX_WORKERS(256) 共享 4 核，不是每个独占。
    //   核不足返回空 vector，退化为不绑，不影响功能。
    //   用 worker_id 而非 slot: slot 释放后重用会导致同一核反复分配。
    // ============================================================
    {
        auto pool = CorePlanner::instance().acquirePool(
            CoreRole::TCP_RETRANS_POOL, "sender-retrans");
        if (!pool.empty()) {
            const uint32_t wid = next_worker_id_.fetch_add(
                1, std::memory_order_relaxed);
            int core = pool[wid % pool.size()];
            pin_thread_to_core(core);
        }
    }
    // [MODIFIED] 建 worker 专属 epoll
    int worker_epoll_fd = ::epoll_create1(EPOLL_CLOEXEC);
    if (worker_epoll_fd < 0) {
        LOG_ERROR_SYS("[SENDER-RETRANS] worker epoll_create1 failed");
        CLOSE_SOCKET(fd);
        worker_slots_[slot].store(INVALID_SOCK, std::memory_order_release);
        int remaining = worker_count_.fetch_sub(1, std::memory_order_acq_rel) - 1;
        if (remaining == 0) {
            stop_epoch_.fetch_add(1, std::memory_order_release);
            futex_wake(&stop_epoch_, INT32_MAX);
        }
        return;
    }

    struct epoll_event ev;
    ev.events = EPOLLIN;
    ev.data.fd = fd;
    if (::epoll_ctl(worker_epoll_fd, EPOLL_CTL_ADD, fd, &ev) < 0) {
        LOG_ERROR_SYS("[SENDER-RETRANS] worker epoll_ctl ADD fd=%d failed", (int)fd);
        ::close(worker_epoll_fd);
        CLOSE_SOCKET(fd);
        worker_slots_[slot].store(INVALID_SOCK, std::memory_order_release);
        int remaining = worker_count_.fetch_sub(1, std::memory_order_acq_rel) - 1;
        if (remaining == 0) {
            stop_epoch_.fetch_add(1, std::memory_order_release);
            futex_wake(&stop_epoch_, INT32_MAX);
        }
        return;
    }

    TCPRetransmitReqHeader req_hdr{};
    TCPRetransmitRange     ranges[RETRANS_MAX_RANGES];
    std::vector<uint8_t>   resp_buf(TCP_RETRANS_RESP_MAX);

    uint64_t last_heartbeat_us = nowUsSinceEpoch();
    constexpr uint64_t HEARTBEAT_INTERVAL_US = 500 * 1000;
    constexpr int      EPOLL_TIMEOUT_MS      = 100;

    struct epoll_event events[1];

    while (retransmit_running_.load(std::memory_order_relaxed)) {
        int n = ::epoll_wait(worker_epoll_fd, events, 1, EPOLL_TIMEOUT_MS);
        if (n < 0) {
            if (errno == EINTR) continue;
            LOG_WARN_SYS("[SENDER-RETRANS] fd=%d epoll_wait failed", (int)fd);
            break;
        }
        // ---------- 心跳 (无论有无事件都检查)  ----------
        uint64_t now_us = nowUsSinceEpoch();
        if (now_us - last_heartbeat_us >= HEARTBEAT_INTERVAL_US) {
            TCPHeartbeat hb{};
            hb.type = TCP_HEARTBEAT;
            hb.max_sent_seq = wal_.peekLatestSeq();
            hb.min_available_seq = wal_.peekMinAvailableSeq();   // ★ Step 2
            hb.timestamp_us = now_us;
            ssize_t w = ::send(fd, &hb, sizeof(hb), 0);
            if (w == sizeof(hb)) {
                last_heartbeat_us = now_us;
                // [TAIL-CLOSE] 宽限期内心跳不再刷新活动时间: 让 idle≥1.5s 从"最后一次
                // 请求"起算 (心跳不是服务) ；非宽限期语义不变 (worker 活着即不退出) 
                if (!retransmit_shutdown_.load(std::memory_order_relaxed)) {
                    retransmit_last_activity_us_.store(now_us, std::memory_order_relaxed);
                }
            } else {
                rd_send_fail_.fetch_add(1, std::memory_order_relaxed);
                // [FIX] 任何 send 失败都退出 worker。
                //   SO_SNDTIMEO=2s 后，EAGAIN 意味着对端 2s 内都没读走
                //   17 字节心跳，几乎确定对端有问题，继续等待只会拖慢
                //   优雅退出。直接断开。
                LOG_WARN("[SENDER-RETRANS] fd=%d 心跳发送失败 w=%zd errno=%d",
                         (int)fd, w, errno);
                break;
            }
        }

        if (n == 0) continue;
        // ---------- 读请求头 ----------
        ssize_t r = ::recv(fd, &req_hdr, sizeof(req_hdr), MSG_WAITALL);
        if (r <= 0) {
            if (r < 0 && errno == EINTR) continue;
            break;
        }
        if (r != sizeof(req_hdr)) {
            LOG_WARN("[SENDER-RETRANS] fd=%d 短读请求头 n=%zd", (int)fd, r);
            break;
        }
        if (req_hdr.type != TCP_RETRANSMIT_REQ_MULTI) {
            LOG_WARN("[SENDER-RETRANS] fd=%d 未知 type=%u", (int)fd, req_hdr.type);
            break;
        }
        const uint16_t rc = req_hdr.range_count;
        if (rc == 0 || rc > RETRANS_MAX_RANGES) {
            LOG_WARN("[SENDER-RETRANS] fd=%d 非法 range_count=%u", (int)fd, rc);
            break;
        }

        // ★ Step 6: 累加接收端上报的 skip
        if (req_hdr.skipped_msgs_delta > 0) {
            receiver_skipped_msgs_.fetch_add(
                req_hdr.skipped_msgs_delta, std::memory_order_relaxed);
            receiver_skipped_last_min_.store(
                req_hdr.last_skip_min, std::memory_order_relaxed);
            receiver_skipped_last_max_.store(
                req_hdr.last_skip_max, std::memory_order_relaxed);
        }

        retransmit_last_activity_us_.store(nowUsSinceEpoch(),
                                           std::memory_order_relaxed);

        // ---------- 读区间 ----------
        const size_t ranges_bytes = (size_t)rc * sizeof(TCPRetransmitRange);
        r = ::recv(fd, ranges, ranges_bytes, MSG_WAITALL);

        if (r != (ssize_t)ranges_bytes) {
            LOG_WARN("[SENDER-RETRANS] fd=%d 短读区间 n=%zd/%zu",
                     (int)fd, r, ranges_bytes);
            break;
        }

        retransmit_reqs_.fetch_add(1, std::memory_order_relaxed);
        rd_req_count_.fetch_add(1, std::memory_order_relaxed);

        // [DIAG-PROBE] 请求到达即对齐"请求区间 vs WAL 窗口"，
        // 与修改点③的未命中断面配对: 先看请求是否本来就在窗外
        LOG_DEBUG(5000, "[SENDER-RETRANS] fd=%d 请求 %u 区间 [%llu,%llu)..[%llu,%llu) "
                "vs WAL 窗口 [%llu,%llu]",
                (int)fd, rc,
                (unsigned long long)ranges[0].begin, (unsigned long long)ranges[0].end,
                (unsigned long long)ranges[rc-1].begin, (unsigned long long)ranges[rc-1].end,
                (unsigned long long)wal_.peekMinAvailableSeq(),
                (unsigned long long)wal_.peekLatestSeq());

        // ---------- 构造响应 ----------
        // [F6-4] 响应构造抽成 buildRetransmitResponse，语义见该函数注释
        size_t used = 0;
        uint64_t resume_seq = 0;
        // [AUD-头-分段] 构造耗时 (WAL 批读 + memcpy + 令牌) ，与接收端首字节对表
        const uint64_t t_build0 = nowUsSinceEpoch();
        if (!buildRetransmitResponse(fd, ranges, rc, resp_buf, used, resume_seq)) {
            rd_send_fail_.fetch_add(1, std::memory_order_relaxed);
            LOG_WARN("[SENDER-RETRANS] fd=%d 响应构造失败，断开", (int)fd);
            break;
        }
        const uint64_t build_us = nowUsSinceEpoch() - t_build0;
        // ---------- 发送 ----------
        size_t sent = 0;
        bool send_fail = false;
        while (sent < used) {
            ssize_t w = ::send(fd, resp_buf.data() + sent, used - sent, 0);
            if (w < 0) {
                if (errno == EINTR) continue;
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                    continue;
                }
                LOG_WARN_SYS("[SENDER-RETRANS] fd=%d send 失败", (int)fd);
                send_fail = true;
                break;
            }
            sent += w;
        }
        // [AUD-头-分段] 发送耗时: 整段落入 SNDBUF 的墙钟——接收端 RCVBUF
        // (truesize 记账) 满时会反压于此，是"传输"段的发送侧读数
        LOG_INFO(1000, "[SENDER-RETRANS] fd=%d 响应明细: %zuB 构造 %llu us 发送 %llu us",
            (int)fd, used, (unsigned long long)build_us,
            (unsigned long long)(nowUsSinceEpoch() - t_build0 - build_us));
        if (send_fail) break;
    }

    // ---------- 清理 ----------
    ::close(worker_epoll_fd);
    CLOSE_SOCKET(fd);
    worker_slots_[slot].store(INVALID_SOCK, std::memory_order_release);
    int remaining = worker_count_.fetch_sub(1, std::memory_order_acq_rel) - 1;
    LOG_INFO("[SENDER-RETRANS] worker fd=%d slot=%d 退出 (剩余 %d)",
             (int)fd, slot, remaining);
    if (remaining == 0) {
        stop_epoch_.fetch_add(1, std::memory_order_release);
        futex_wake(&stop_epoch_, INT32_MAX);
    }
}

// ============================================================
// waitAllWorkersExit —— acceptor 退出前等待所有 worker 结束
//   1. 遍历 slot，shutdown(fd, SHUT_RDWR) 唤醒阻塞的 recv
//   2. futex 等待 worker_count_ 归零 (最后一个 worker 唤醒) 
// ============================================================
void NetSender::waitAllWorkersExit() {
    // 1. 强制唤醒所有阻塞中的 worker recv
    for (int i = 0; i < RETRANS_MAX_WORKERS; ++i) {
        socket_t fd = worker_slots_[i].load(std::memory_order_acquire);
        if (fd != INVALID_SOCK) {
            ::shutdown(fd, SHUT_RDWR);
        }
    }

    // 2. futex 等待
    while (worker_count_.load(std::memory_order_acquire) > 0) {
        uint32_t cur = stop_epoch_.load(std::memory_order_acquire);
        if (worker_count_.load(std::memory_order_acquire) == 0) break;
        futex_wait(&stop_epoch_, cur);
    }

    LOG_INFO("[SENDER-RETRANS] 所有 worker 已退出");
}

void NetSender::checkSocketBuffers(socket_t sock, const char* tag) {
    int actual_sndbuf = 0;
    socklen_t optlen = sizeof(actual_sndbuf);
    if (getsockopt(sock, SOL_SOCKET, SO_SNDBUF,
                   reinterpret_cast<char*>(&actual_sndbuf), &optlen) != 0) {
        LOG_WARN("[NetSender] %s: getsockopt(SO_SNDBUF) failed, errno=%d",
                 tag, errno);
        return;
    }

    const int requested_sndbuf = SND_BUF_BYTES;

    if (actual_sndbuf < requested_sndbuf) {
        static std::atomic<bool> warned{false};
        bool expected = false;
        if (!warned.compare_exchange_strong(expected, true)) {
            return;
        }

        LOG_WARN("============================================================");
        LOG_WARN("[NetSender] SO_SNDBUF 被内核截断！");
        LOG_WARN("  请求值: %d 字节 (%.1f MB)",
                 requested_sndbuf, requested_sndbuf / 1024.0 / 1024.0);
        LOG_WARN("  实际值: %d 字节 (%.1f KB)",
                 actual_sndbuf, actual_sndbuf / 1024.0);
        LOG_WARN("");
        LOG_WARN("  这是内核 net.core.wmem_max 上限导致的。");
        LOG_WARN("  在高吞吐场景下，会导致 sendmmsg 单次耗时增加 ~8 倍，");
        LOG_WARN("  进而造成下游队列积压，端到端吞吐下降 2-3 倍。");
        LOG_WARN("");
        LOG_WARN("  修复方法 (需要 root，且需持久化) : ");
        LOG_WARN("    sudo sysctl -w net.core.wmem_max=67108864");
        LOG_WARN("    sudo sysctl -w net.core.wmem_default=67108864");
        LOG_WARN("    sudo sysctl -w net.core.rmem_max=67108864");
        LOG_WARN("    sudo sysctl -w net.core.rmem_default=67108864");
        LOG_WARN("");
        LOG_WARN("  持久化到 /etc/sysctl.conf: ");
        LOG_WARN("    echo 'net.core.wmem_max=67108864' | sudo tee -a /etc/sysctl.conf");
        LOG_WARN("    echo 'net.core.rmem_max=67108864' | sudo tee -a /etc/sysctl.conf");
        LOG_WARN("============================================================");
    } else {
        LOG_INFO("[NetSender] %s: SO_SNDBUF = %d 字节 (%.1f MB) ✓",
                 tag, actual_sndbuf, actual_sndbuf / 1024.0 / 1024.0);
    }
}

// ============================================================
// [F6-2] 构造重传响应
// a) 不再"一截断就整批放弃": 记录 resume_seq，接收端从断点续请；
// b) WAL 查不到的 seq 计入 hole 列表，而不是静默 continue；
// c) 空间核算把 hole 区一次预留 (64×8=512B) 。
//
// [WAL-SERVE-BATCH] 逐条服务 → 批量服务 (原委见 WAL.h 接口注释) 
// 原理: 内层逐 seq 的 getRecordLocation + pread 循环退役，改为
// serveRangeBatch 回调驱动；本函数保留全部响应语义——空间核算口径
// (MAX_MSG_SIZE 上界) 、令牌计费 (按实际 len，hole 不计费) 、
// RETRY 等待 (item_count==0 时 sleep 1ms 重试，新增防御上限
// bw_retry: 1ms×1000=1s 仍无 token → 截断；正常运行不可达——
// 令牌 100MB/s 每毫秒补 ~100KB，一条 ~267B 几毫秒内必过) 、
// hole 上限、resume_seq 高水位、DIAG-PROBE 限流断面——全部与旧实现一致。
// 返回 false 仅表示缓冲区异常 (不该发生) 。
// ============================================================
bool NetSender::buildRetransmitResponse(int fd, const TCPRetransmitRange* ranges, uint16_t rc,
                                       std::vector<uint8_t>& buf, size_t& used, uint64_t& resume_seq) {
    const size_t kItemOverhead = sizeof(TCPRetransmitBatchItem);
    const size_t kHoleBytes = sizeof(uint64_t) * RETRANS_MAX_HOLE;
    used = sizeof(TCPRetransmitBatchHeader);
    uint16_t item_count = 0;
    uint32_t total_payload = 0;
    uint64_t holes[RETRANS_MAX_HOLE];
    uint16_t hole_count = 0;
    bool truncated = false;
    bool bw_limited = false;
    uint32_t bw_retry = 0;   // [WAL-SERVE-BATCH] 令牌重试防御计数
    resume_seq = (rc > 0) ? ranges[0].begin : 0;

    // ---- 回调 ①: 真实记录 (含 len==0 占位) ----
    // payload 指向 WAL 的 mmap 映射 (或 FWRITE 线程本地批缓冲) ，
    // 仅本次调用内有效——响应拼装就是立即 memcpy，契约满足。
    auto on_item = [&](uint64_t s, const uint8_t* payload, uint32_t len,
                       uint8_t fragState, uint32_t /*crc*/) -> WAL::BatchCtl {
        // 空间检查 (口径与旧实现一致: 按 MAX_MSG_SIZE 上界核算，先做避免越界) 
        if (used + kItemOverhead + MAX_MSG_SIZE + kHoleBytes > TCP_RETRANS_RESP_MAX) {
            truncated = true;
            return WAL::BatchCtl::STOP;
        }
        // 令牌按实际 len 计费 (hole 不计费——在 on_hole 里) 
        const double need_bytes = static_cast<double>(kItemOverhead + len);
        if (!retrans_bw_bucket_.tryConsume(need_bytes)) {
            if (item_count == 0 && s > 0) {
                if (++bw_retry > 1000) {
                    LOG_WARN("[SENDER-RETRANS] fd=%d token 重试超限 s=%llu，响应受限",
                             (int)fd, (unsigned long long)s);
                    truncated = true;
                    bw_limited = true;
                    return WAL::BatchCtl::STOP;
                }
                // 保底机制: 整响应一条都没装下时等 token 回填再重试同一条
                // (接收端"每次响应至少 1 条"防无进展循环的另一半在此) 
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
                return WAL::BatchCtl::RETRY;
            }
            // [P2 收尾] s == 0 时无法"退一格重试" (会 underflow) ，只能截断。
            // 触发条件: token 耗尽 + 请求从 seq 0 起。极罕见，但要可见。
            if (item_count == 0 && s == 0) {
                LOG_WARN(1000, "[SENDER-RETRANS] fd=%d s==0 且 token 耗尽，"
                        "返回空响应 (接收端会立即重发同一请求) ", (int)fd);
            }
            truncated = true;
            bw_limited = true;
            return WAL::BatchCtl::STOP;
        }
        bw_retry = 0;
        TCPRetransmitBatchItem item;
        item.seq = s;
        item.len = static_cast<uint16_t>(len);
        item.fragState = fragState;
        std::memcpy(buf.data() + used, &item, sizeof(item));
        used += sizeof(item);
        if (len > 0) {
            // ★ 旧的逐条 ::pread 系统调用 → 一次 memcpy (mmap 直接读) 
            std::memcpy(buf.data() + used, payload, len);
            used += len;
            total_payload += len;
        }
        ++item_count;
        resume_seq = s + 1;
        PROBE_RECORD(PROBE_RETRANSMIT_MSG, s, len);
        retransmit_msgs_.fetch_add(1, std::memory_order_relaxed);
        return WAL::BatchCtl::CONTINUE;
    };

    // ---- 回调 ②: 洞 (未 append / 出窗口 / 读失败) ----
    auto on_hole = [&](uint64_t s) -> bool {
        if (hole_count >= RETRANS_MAX_HOLE) {
            truncated = true;
            return false;   // 叫停游走
        }
        holes[hole_count++] = s;
        resume_seq = s + 1;
        // [DIAG-PROBE] 未命中 → 向 WAL 要镜像断面，区分真/假未命中。
        // 真 (BEHIND/AHEAD) = 上报 hole 是正确动作，WAL 健康；
        // 假 (INDEX/IO) = 发送端账本/网格/IO 故障，带现场告警。
        // 限流: 每 fd 每秒 1 条 (诊断冷路径，不允许日志风暴) 。
        // 注: 批路径的"槽位跳号"在断面里归 FALSE_INDEX (段在、直查+二分皆失败
        // = 段内跳号) ，与逐条路径同口径；append_failures==0 即为合法的
        // DataFetcher 越洞，非 bug。
        {
            static thread_local uint64_t probe_win_us = 0;
            static thread_local int probe_win_fd = -1;
            const uint64_t now_us = nowUsSinceEpoch();
            if (fd != probe_win_fd || now_us - probe_win_us >= 1000000) {
                WAL::ProbeReport rep;
                wal_.probeRetransmitHit(s, rep);
                LOG_WARN("[SENDER-RETRANS] fd=%d %s", (int)fd, wal_.formatProbeReport(rep).c_str());
                probe_win_fd = fd;
                probe_win_us = now_us;
            }
        }
        LOG_DEBUG(5000, "[SENDER-RETRANS] fd=%d seq=%llu 未写入/已出 WAL 窗口，上报 hole",
                  (int)fd, (unsigned long long)s);
        return true;
    };

    for (uint16_t ri = 0; ri < rc && !truncated; ++ri) {
        uint64_t b = ranges[ri].begin;
        const uint64_t e = ranges[ri].end;
        // resume_seq 高水位: 防御乱序/重叠区间 (与旧实现同款) 
        if (b < resume_seq) b = resume_seq;
        if (b >= e) continue;
        (void)wal_.serveRangeBatch(b, e, on_item, on_hole);
        if (truncated) break;
    }

    for (uint16_t i = 0; i < hole_count; ++i) {
        std::memcpy(buf.data() + used, &holes[i], sizeof(uint64_t));
        used += sizeof(uint64_t);
    }
    if (used > TCP_RETRANS_RESP_MAX) {
        return false;
    }
    TCPRetransmitBatchHeader resp_hdr{};
    resp_hdr.type = TCP_RETRANSMIT_BATCH;
    resp_hdr.count = item_count;
    resp_hdr.hole_count = hole_count;
    resp_hdr.total_payload = total_payload;
    resp_hdr.max_sent_seq = wal_.peekLatestSeq();
    resp_hdr.resume_seq = resume_seq;
    std::memcpy(buf.data(), &resp_hdr, sizeof(resp_hdr));

    if (truncated || hole_count > 0) {
        static thread_local uint64_t win_start_us = 0;
        static thread_local uint64_t win_suppressed = 0;
        static thread_local int win_fd = -1;
        const uint64_t now_us = nowUsSinceEpoch();
        if (fd == win_fd && now_us - win_start_us < 1000000) {
            ++win_suppressed;
        } else {
            if (win_fd >= 0 && win_suppressed > 0) {
                LOG_WARN("[SENDER-RETRANS] fd=%d 前一秒压制受限响应 %llu 条",
                         win_fd, (unsigned long long)win_suppressed);
            }
            LOG_WARN("[SENDER-RETRANS] fd=%d 响应受限: items=%u holes=%u resume=%llu %s",
                     (int)fd, item_count, hole_count, (unsigned long long)resume_seq,
                     bw_limited ? "[BW-LIMITED]" : "");
            win_fd = fd;
            win_start_us = now_us;
            win_suppressed = 0;
        }
    }
    return true;
}

void NetSender::pushHoleFromWal(uint64_t seq) {
    // [HOLE-HEAL] 从自家 WAL 取回原文，以拥有所有权的副本入队——块里放的是真数据，
    // UDP 路径完整，接收端无需缺口事件。WAL 未命中 (理论不可达: 环滞后 2s ≪ WAL 窗口 16s) 
    // 则退回"跳过" (接收端缺口 → WAL 的间接路径) ，并计数报警——它是消费端停顿 >2s 的故障信号。
    uint8_t* copy = nullptr; uint32_t len = 0; uint8_t fs = FRAG_SINGLE;
    wal_.serveRangeBatch(seq, seq + 1,
        [&](uint64_t, const uint8_t* p, uint32_t l, uint8_t f, uint32_t) -> WAL::BatchCtl {
            if (l > 0) { copy = new uint8_t[l]; std::memcpy(copy, p, l); len = l; fs = f; }
            return WAL::BatchCtl::STOP;
        },
        [&](uint64_t) -> bool { return false; });
    if (!copy) { LOG_WARN(1000, "[HOLE-HEAL] seq=%llu WAL 未命中，退回跳过", (unsigned long long)seq);
                hole_heal_miss_.fetch_add(1, std::memory_order_relaxed); return; }
    hole_heal_ok_.fetch_add(1, std::memory_order_relaxed);
    SenderDataItem item; item.seq = seq; item.len = (len <= MAX_MSG_SIZE) ? len : MAX_MSG_SIZE;
    item.payload = copy; item.fragState = fs; item.owned = true;
    while (!input_queue_.push(item)) CPU_PAUSE();
    PROBE_RECORD(PROBE_SEND_RAW, seq, len);
}