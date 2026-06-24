// my_socket.h
// ---------------------------------------------------------------------------
// Message-Oriented TCP wrapper over standard POSIX sockets.
//
// Design summary (mirrors the IIT-KGP "Message Oriented TCP" assignment,
// reimplemented in C++ with proper blocking synchronization instead of
// polling):
//
//   * Every my_socket() call creates an entry in a global socket table and
//     spawns two pthreads:
//       - S-thread ("sender"):   pulls complete messages off the per-socket
//                                 SEND queue and writes them to the raw TCP
//                                 socket, length-prefixed.
//       - R-thread ("receiver"): reads raw bytes off the TCP socket,
//                                 reassembles them into complete messages
//                                 using the 4-byte length prefix, and pushes
//                                 each complete message onto the per-socket
//                                 RECV queue.
//
//   * my_send() does NOT write to the socket directly. It just pushes the
//     message onto the SEND queue (so it blocks only until buffer space is
//     available, i.e. it returns once the message is queued) and signals the
//     S-thread.
//
//   * my_recv() does NOT read from the socket directly. It blocks on the
//     RECV queue's condition variable until the R-thread has assembled a
//     full message, then copies it out.
//
//   * Message boundaries are preserved using a 4-byte length prefix in
//     network byte order (uint32_t, sent via htonl/ntohl), exactly like a
//     classic length-prefixed framing protocol.
//
// All of this is implemented on top of raw POSIX sockets -- my_socket() etc.
// call the real socket()/bind()/listen()/accept()/connect() underneath and
// add the message-oriented layer on top.
// ---------------------------------------------------------------------------

#ifndef MY_SOCKET_H
#define MY_SOCKET_H

#include <sys/socket.h>
#include <sys/types.h>

#ifdef __cplusplus
extern "C" {
#endif

// Create a message-oriented socket. Internally creates a real TCP socket
// via socket(domain, type, protocol), registers it in the global socket
// table, and spawns the S-thread and R-thread for it.
// Returns the (virtual) socket fd on success, -1 on failure.
int my_socket(int domain, int type, int protocol);

// Wrapper around bind().
int my_bind(int sockfd, const struct sockaddr *addr, socklen_t addrlen);

// Wrapper around listen().
int my_listen(int sockfd, int backlog);

// Wrapper around accept(). On success, registers a NEW socket-table entry
// for the accepted connection (with its own S/R threads, send/recv queues)
// and returns its virtual fd. The original listening socket is untouched
// and may continue to my_accept() further connections.
int my_accept(int sockfd, struct sockaddr *addr, socklen_t *addrlen);

// Wrapper around connect(). On success marks the socket "connected" so the
// S/R threads start actively servicing it.
int my_connect(int sockfd, const struct sockaddr *addr, socklen_t addrlen);

// Enqueue a complete message of length `len` for transmission. Blocks only
// until there is room in the send queue (bounded queue) -- the actual
// network write happens asynchronously in the S-thread. `flags` is accepted
// for interface compatibility but unused (no MSG_* semantics are needed for
// the in-memory queue).
// Returns the number of bytes accepted (== len) on success, -1 on failure.
int my_send(int sockfd, const void *buf, size_t len, int flags);

// Block until a complete message is available, then copy up to `len` bytes
// of it into `buf`. Returns the number of bytes copied (the message size,
// capped at len) on success, 0 if the peer closed the connection (EOF) and
// no more messages are queued, or -1 on failure.
int my_recv(int sockfd, void *buf, size_t len, int flags);

// Tear down a message-oriented socket: cancels/joins the S and R threads,
// closes the underlying TCP socket, frees the send/recv queues and removes
// the entry from the global socket table.
int my_close(int sockfd);

#ifdef __cplusplus
}
#endif

#endif // MY_SOCKET_H
