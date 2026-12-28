// ZeroCopySend.h
#pragma once

// TCP 重传零拷贝：从文件 fd 直接发送到 socket fd
//   Linux:   sendfile(2)
//   macOS:   sendfile(2)
//   Windows: TransmitFile
//   其他:    pread + send (回退) 

#include <cstddef>
#include <cstdint>

// ============================================================
// 平台检测 & 头文件
// ============================================================
#if defined(_WIN32) || defined(_WIN64)
    #define ZCS_PLATFORM_WINDOWS 1
    #ifndef WIN32_LEAN_AND_MEAN
        #define WIN32_LEAN_AND_MEAN
    #endif
    #include <winsock2.h>
    #include <mswsock.h>
    #include <windows.h>
#elif defined(__linux__)
    #define ZCS_PLATFORM_LINUX 1
    #include <sys/sendfile.h>
    #include <unistd.h>
    #include <errno.h>
#elif defined(__APPLE__)
    #define ZCS_PLATFORM_MACOS 1
    #include <sys/socket.h>
    #include <sys/uio.h>
    #include <unistd.h>
    #include <errno.h>
#else
    #define ZCS_PLATFORM_GENERIC 1
    #include <unistd.h>
    #include <sys/socket.h>
    #include <errno.h>
#endif

// ============================================================
// zcSendOnce —— 单次零拷贝发送
//   返回 >0: 实际发送字节数
//   返回  0: 对端关闭
//   返回 -1: 错误
// ============================================================
inline ssize_t zcSendOnce(int sock_fd, int file_fd,
                          uint64_t offset, size_t count) {
#if ZCS_PLATFORM_WINDOWS
    SOCKET sock = static_cast<SOCKET>(_get_osfhandle(sock_fd));
    HANDLE hFile = reinterpret_cast<HANDLE>(_get_osfhandle(file_fd));

    OVERLAPPED ov = {};
    ov.Offset     = static_cast<DWORD>(offset & 0xFFFFFFFF);
    ov.OffsetHigh = static_cast<DWORD>(offset >> 32);

    BOOL ok = ::TransmitFile(
        sock,
        hFile,
        static_cast<DWORD>(count),
        0,
        &ov,
        nullptr,
        TF_USE_KERNEL_APC
    );

    if (!ok) {
        DWORD err = ::WSAGetLastError();
        if (err == WSA_IO_PENDING) {
            DWORD bytes_sent = 0;
            if (::GetOverlappedResult(sock, &ov, &bytes_sent, TRUE)) {
                return static_cast<ssize_t>(bytes_sent);
            }
            return -1;
        }
        return -1;
    }
    return static_cast<ssize_t>(count);

#elif ZCS_PLATFORM_LINUX
    off_t off = static_cast<off_t>(offset);
    return ::sendfile(sock_fd, file_fd, &off, count);

#elif ZCS_PLATFORM_MACOS
    off_t len = static_cast<off_t>(count);
    int rc = ::sendfile(file_fd, sock_fd,
                        static_cast<off_t>(offset),
                        &len, nullptr, 0);
    if (rc != 0 && len == 0) return -1;
    return static_cast<ssize_t>(len);

#else
    char buf[65536];
    size_t chunk = count < sizeof(buf) ? count : sizeof(buf);
    ssize_t r = ::pread(file_fd, buf, chunk, static_cast<off_t>(offset));
    if (r <= 0) return r;
    return ::send(sock_fd, buf, static_cast<size_t>(r), 0);
#endif
}

// ============================================================
// zcSendAll —— 循环发送直到全部完成
// ============================================================
inline bool zcSendAll(int sock_fd, int file_fd,
                      uint64_t offset, size_t total) {
    size_t sent_total = 0;
    while (sent_total < total) {
        ssize_t n = zcSendOnce(sock_fd, file_fd,
                               offset + sent_total,
                               total - sent_total);
        if (n < 0) {
#if ZCS_PLATFORM_WINDOWS
            if (::WSAGetLastError() == WSAEINTR) continue;
#else
            if (errno == EINTR) continue;
#endif
            return false;
        }
        if (n == 0) return false;
        sent_total += static_cast<size_t>(n);
    }
    return true;
}