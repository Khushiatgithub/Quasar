// Just enough non-blocking TCP for Windows, Linux and macOS.
#pragma once
#include <stdexcept>
#include <string>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <cerrno>
#include <csignal>
#endif

namespace quasar::net {

#ifdef _WIN32
using Socket = SOCKET;
constexpr Socket NONE = INVALID_SOCKET;
inline int poll(pollfd* p, size_t n, int ms) { return WSAPoll(p, (ULONG)n, ms); }
inline void close(Socket s) { closesocket(s); }
inline bool would_block() { int e = WSAGetLastError(); return e == WSAEWOULDBLOCK; }
inline void start() { WSADATA d; if (WSAStartup(MAKEWORD(2, 2), &d)) throw std::runtime_error("no network"); }
#else
using Socket = int;
constexpr Socket NONE = -1;
inline int poll(pollfd* p, size_t n, int ms) { return ::poll(p, (nfds_t)n, ms); }
inline void close(Socket s) { ::close(s); }
inline bool would_block() { return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINPROGRESS || errno == EINTR; }
inline void start() { signal(SIGPIPE, SIG_IGN); }
#endif

struct Address {
    std::string host, port;
    static Address parse(const std::string& s) {
        size_t colon = s.rfind(':');
        if (colon == std::string::npos || colon == 0 || colon + 1 == s.size()) throw std::runtime_error("expected host:port, not " + s);
        return {s.substr(0, colon), s.substr(colon + 1)};
    }
    std::string text() const { return host + ":" + port; }
};

inline void prepare(Socket s) {
    int on = 1;
    setsockopt(s, IPPROTO_TCP, TCP_NODELAY, (const char*)&on, sizeof on);
#ifdef _WIN32
    u_long yes = 1;
    ioctlsocket(s, FIONBIO, &yes);
#else
    fcntl(s, F_SETFL, fcntl(s, F_GETFL) | O_NONBLOCK);
#endif
}

template <class F> Socket open(const Address& a, bool passive, F use) {
    addrinfo hints{}, *found = nullptr;
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    if (passive) hints.ai_flags = AI_PASSIVE;
    if (getaddrinfo(a.host.c_str(), a.port.c_str(), &hints, &found)) return NONE;
    Socket s = ::socket(found->ai_family, found->ai_socktype, found->ai_protocol);
    if (s != NONE && !use(s, found)) close(s), s = NONE;
    freeaddrinfo(found);
    return s;
}

inline Socket listen(const Address& a) {
    Socket s = open(a, true, [](Socket s, addrinfo* i) {
        int on = 1;
#ifdef _WIN32
        setsockopt(s, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, (const char*)&on, sizeof on);
#else
        setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &on, sizeof on);
#endif
        return ::bind(s, i->ai_addr, (int)i->ai_addrlen) == 0 && ::listen(s, 128) == 0;
    });
    if (s == NONE) throw std::runtime_error("cannot listen on " + a.text());
    prepare(s);
    return s;
}

// Returns at once; the connection completes later.
inline Socket connect(const Address& a) {
    return open(a, false, [](Socket s, addrinfo* i) {
        prepare(s);
        return ::connect(s, i->ai_addr, (int)i->ai_addrlen) == 0 || would_block();
    });
}

// Bytes moved, 0 if none could be moved now, -1 if the connection is gone.
inline int receive(Socket s, std::string& into) {
    char buffer[65536];
    int n = (int)::recv(s, buffer, sizeof buffer, 0);
    if (n > 0) into.append(buffer, n);
    return n > 0 ? n : n < 0 && would_block() ? 0 : -1;
}
inline int send(Socket s, std::string_view data) {
    int n = (int)::send(s, data.data(), (int)std::min<size_t>(data.size(), 1 << 20), 0);
    return n >= 0 ? n : would_block() ? 0 : -1;
}

}  // namespace quasar::net
