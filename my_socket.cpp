// my_socket.cpp
// ---------------------------------------------------------------------------
// Implementation of the message-oriented TCP wrapper declared in
// my_socket.h. See the header for the high level design. Implementation
// notes are inline below.
// ---------------------------------------------------------------------------

#include "my_socket.h"

#include <arpa/inet.h>
#include <cerrno>
#include <climits>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <mutex>
#include <condition_variable>
#include <unordered_map>
#include <vector>
#include <pthread.h>
#include <unistd.h>

// ---------------------------------------------------------------------------
// A single queued message. We store raw bytes (not a C-string) so messages
// may contain arbitrary binary data, including embedded NUL bytes.
// ---------------------------------------------------------------------------
struct Message {
    std::vector<char> data;
    Message() = default;
    explicit Message(const void *buf, size_t len)
        : data(static_cast<const char *>(buf), static_cast<const char *>(buf) + len) {}
};

// ---------------------------------------------------------------------------
// Bounded, thread-safe FIFO message queue.
//
// This plays the role of the "MyTable" (sizes[] / table[] / in / out) from
// the original C assignment, but implemented with a std::deque guarded by a
// mutex + condition variable instead of a fixed-size circular array of
// strings. The (in, out) wraparound logic of the original table is exactly
// what a deque + mutex/cond gives us "for free", while staying just as
// explicit about the synchronization.
//
// Two condition variables are used, mirroring cond_s / cond_r in the
// original design:
//   - not_full_  : signaled when an item is removed (producer waits on it
//                  when the queue is at capacity)
//   - not_empty_ : signaled when an item is added (consumer waits on it
//                  when the queue is empty)
// ---------------------------------------------------------------------------
class MessageQueue {
public:
    explicit MessageQueue(size_t capacity = 64) : capacity_(capacity), closed_(false) {}

    // Push a message onto the back of the queue. Blocks until there is
    // room (bounded buffer) or the queue has been closed.
    // Returns false if the queue was closed before/while waiting.
    bool push(Message &&msg) {
        std::unique_lock<std::mutex> lock(mtx_);
        not_full_.wait(lock, [this] { return queue_.size() < capacity_ || closed_; });
        if (closed_) return false;
        queue_.push_back(std::move(msg));
        lock.unlock();
        not_empty_.notify_one();
        return true;
    }

    // Pop a message off the front of the queue. Blocks until a message is
    // available or the queue is closed AND drained.
    // Returns false (no message) only when closed_ && queue_.empty().
    bool pop(Message &out) {
        std::unique_lock<std::mutex> lock(mtx_);
        not_empty_.wait(lock, [this] { return !queue_.empty() || closed_; });
        if (queue_.empty()) {
            // closed_ must be true here -- nothing left to deliver.
            return false;
        }
        out = std::move(queue_.front());
        queue_.pop_front();
        lock.unlock();
        not_full_.notify_one();
        return true;
    }

    // Wake up any waiting push()/pop() calls and mark the queue closed.
    // Existing buffered messages can still be pop()'d after close(); push()
    // will fail immediately once closed.
    void close() {
        std::lock_guard<std::mutex> lock(mtx_);
        closed_ = true;
        not_empty_.notify_all();
        not_full_.notify_all();
    }

private:
    std::deque<Message> queue_;
    size_t capacity_;
    bool closed_;
    std::mutex mtx_;
    std::condition_variable not_full_;   // producer (my_send / S-thread side for recv) waits here
    std::condition_variable not_empty_;  // consumer waits here
};

// ---------------------------------------------------------------------------
// Per-socket state, equivalent to the original assignment's combination of
// Send_Message / Received_Message tables, mutex_s/mutex_r, cond_s/cond_r,
// tid_s/tid_r, __sockfd / __oldsockfd and the `connected` flag.
// ---------------------------------------------------------------------------
struct SocketEntry {
    int raw_fd = -1;          // underlying real TCP socket fd ("__sockfd")
    bool connected = false;   // true once connect()/accept() has succeeded
    bool closing = false;     // set by my_close() to ask threads to stop

    MessageQueue send_queue;  // messages waiting to be written by S-thread
    MessageQueue recv_queue;  // messages assembled by R-thread, waiting for my_recv()

    pthread_t s_thread{};     // sender thread id
    pthread_t r_thread{};     // receiver thread id
    bool s_thread_started = false;
    bool r_thread_started = false;

    // Guards 'connected' / 'closing' / raw_fd updates (e.g. my_accept
    // rewiring raw_fd for the new connection fd).
    std::mutex state_mtx;
    std::condition_variable connected_cv;

    explicit SocketEntry(size_t send_cap = 64, size_t recv_cap = 64)
        : send_queue(send_cap), recv_queue(recv_cap) {}
};

// ---------------------------------------------------------------------------
// Global socket table: maps our virtual sockfd -> SocketEntry.
// Equivalent to having a global Send_Message/Received_Message/etc. per
// socket, generalized to support many concurrent sockets (needed for a
// server handling multiple clients).
// ---------------------------------------------------------------------------
static std::mutex g_table_mtx;
static std::unordered_map<int, SocketEntry *> g_table;

// Looks up a socket entry by virtual fd. Caller must NOT hold g_table_mtx.
// Returns nullptr if not found (e.g. already closed).
static SocketEntry *lookup(int sockfd) {
    std::lock_guard<std::mutex> lock(g_table_mtx);
    auto it = g_table.find(sockfd);
    if (it == g_table.end()) return nullptr;
    return it->second;
}

static void insert_entry(int sockfd, SocketEntry *entry) {
    std::lock_guard<std::mutex> lock(g_table_mtx);
    g_table[sockfd] = entry;
}

static void erase_entry(int sockfd) {
    std::lock_guard<std::mutex> lock(g_table_mtx);
    g_table.erase(sockfd);
}

// ---------------------------------------------------------------------------
// Wire-format helpers: 4-byte big-endian (network byte order) length prefix
// in front of every message, exactly as required.
// ---------------------------------------------------------------------------
static const size_t HEADER_SIZE = sizeof(uint32_t);

// Reliable write of exactly `len` bytes (loops over short writes), as
// required for TCP stream sockets.
static ssize_t write_all(int fd, const char *buf, size_t len) {
    size_t total = 0;
    while (total < len) {
        ssize_t n = ::write(fd, buf + total, len - total);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) return -1; // peer gone
        total += static_cast<size_t>(n);
    }
    return static_cast<ssize_t>(total);
}

// Reliable read of exactly `len` bytes (loops over short reads).
// Returns 0 on clean EOF before any byte of this call was read,
// -1 on error, or len on success. A partial-then-EOF read is treated as an
// error (-1) since it indicates the peer died mid-message.
static ssize_t read_all(int fd, char *buf, size_t len) {
    size_t total = 0;
    while (total < len) {
        ssize_t n = ::read(fd, buf + total, len - total);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) {
            return (total == 0) ? 0 : -1;
        }
        total += static_cast<size_t>(n);
    }
    return static_cast<ssize_t>(total);
}

// ---------------------------------------------------------------------------
// S-thread: drains the send_queue and writes each message to the raw socket
// as [4-byte length][payload]. Runs until the socket is closing and the
// queue is closed+drained.
// ---------------------------------------------------------------------------
static void *sender_thread_fn(void *arg) {
    SocketEntry *entry = static_cast<SocketEntry *>(arg);

    for (;;) {
        Message msg;
        // Blocks here until a message is queued by my_send(), or the queue
        // is closed (my_close()) with nothing left to send.
        if (!entry->send_queue.pop(msg)) {
            break; // queue closed and drained -> shut down
        }

        uint32_t net_len = htonl(static_cast<uint32_t>(msg.data.size()));
        char header[HEADER_SIZE];
        std::memcpy(header, &net_len, HEADER_SIZE);

        if (write_all(entry->raw_fd, header, HEADER_SIZE) < 0) {
            break; // connection broken; let close() clean things up
        }
        if (!msg.data.empty()) {
            if (write_all(entry->raw_fd, msg.data.data(), msg.data.size()) < 0) {
                break;
            }
        }
    }
    return nullptr;
}

// ---------------------------------------------------------------------------
// R-thread: reads raw bytes off the socket, reassembles [length][payload]
// frames, and pushes completed messages onto recv_queue. This is exactly
// the part of the design that guarantees my_recv() never returns a partial
// message: framing happens here, once, regardless of how the bytes arrived
// over TCP.
// ---------------------------------------------------------------------------
static void *receiver_thread_fn(void *arg) {
    SocketEntry *entry = static_cast<SocketEntry *>(arg);

    for (;;) {
        char header[HEADER_SIZE];
        ssize_t hr = read_all(entry->raw_fd, header, HEADER_SIZE);
        if (hr <= 0) {
            // Clean EOF or error: peer closed (or connection broke).
            // Close the recv queue so any blocked my_recv() wakes up with
            // "no more messages" instead of hanging forever.
            entry->recv_queue.close();
            break;
        }

        uint32_t net_len;
        std::memcpy(&net_len, header, HEADER_SIZE);
        uint32_t msg_len = ntohl(net_len);

        Message msg;
        if (msg_len > 0) {
            msg.data.resize(msg_len);
            ssize_t br = read_all(entry->raw_fd, msg.data.data(), msg_len);
            if (br <= 0) {
                // Connection died mid-message; treat as EOF.
                entry->recv_queue.close();
                break;
            }
        }

        // push() can fail (return false) only if recv_queue was already
        // closed concurrently by my_close(); in that case just stop.
        if (!entry->recv_queue.push(std::move(msg))) {
            break;
        }
    }
    return nullptr;
}

// ---------------------------------------------------------------------------
// my_socket()
// ---------------------------------------------------------------------------
int my_socket(int domain, int type, int protocol) {
    int fd = ::socket(domain, type, protocol);
    if (fd < 0) {
        return -1;
    }

    SocketEntry *entry = new SocketEntry();
    entry->raw_fd = fd;
    entry->connected = false;
    entry->closing = false;

    insert_entry(fd, entry);

    // Spawn S-thread and R-thread immediately, as in the reference design
    // ("creates and starts the execution of the S and R threads" right
    // after socket creation). They will simply block on empty queues / on
    // read() of an unconnected socket's fd until connect()/accept() wires
    // things up; for a *listening* socket, these per-fd threads are mostly
    // idle and are superseded by the new SocketEntry/threads created for
    // each my_accept()'ed connection.
    if (pthread_create(&entry->s_thread, nullptr, sender_thread_fn, entry) != 0) {
        erase_entry(fd);
        ::close(fd);
        delete entry;
        return -1;
    }
    entry->s_thread_started = true;

    if (pthread_create(&entry->r_thread, nullptr, receiver_thread_fn, entry) != 0) {
        // Stop the sender we already started, then bail out.
        entry->send_queue.close();
        pthread_join(entry->s_thread, nullptr);
        erase_entry(fd);
        ::close(fd);
        delete entry;
        return -1;
    }
    entry->r_thread_started = true;

    return fd;
}

// ---------------------------------------------------------------------------
// my_bind() / my_listen() -- thin wrappers, no message-layer behavior needed.
// ---------------------------------------------------------------------------
int my_bind(int sockfd, const struct sockaddr *addr, socklen_t addrlen) {
    SocketEntry *entry = lookup(sockfd);
    if (!entry) { errno = EBADF; return -1; }
    return ::bind(entry->raw_fd, addr, addrlen);
}

int my_listen(int sockfd, int backlog) {
    SocketEntry *entry = lookup(sockfd);
    if (!entry) { errno = EBADF; return -1; }
    return ::listen(entry->raw_fd, backlog);
}

// ---------------------------------------------------------------------------
// my_accept()
//
// IMPORTANT DESIGN NOTE: unlike the original single-struct C reference
// (which reused one global table and tracked __sockfd vs __oldsockfd to
// distinguish the listening fd from the accepted fd), this C++ version
// creates a brand-new SocketEntry -- with its own send/recv queues and its
// own S/R threads -- for every accepted connection. This is what allows a
// server to handle MULTIPLE CONCURRENT CLIENTS correctly: each client
// connection gets an independent message-oriented socket, and the
// original listening sockfd remains free to keep accepting more clients.
// ---------------------------------------------------------------------------
int my_accept(int sockfd, struct sockaddr *addr, socklen_t *addrlen) {
    SocketEntry *listener = lookup(sockfd);
    if (!listener) { errno = EBADF; return -1; }

    int new_fd = ::accept(listener->raw_fd, addr, addrlen);
    if (new_fd < 0) {
        return -1;
    }

    SocketEntry *entry = new SocketEntry();
    entry->raw_fd = new_fd;
    entry->connected = true; // accept() succeeded => connection is live

    insert_entry(new_fd, entry);

    if (pthread_create(&entry->s_thread, nullptr, sender_thread_fn, entry) != 0) {
        erase_entry(new_fd);
        ::close(new_fd);
        delete entry;
        return -1;
    }
    entry->s_thread_started = true;

    if (pthread_create(&entry->r_thread, nullptr, receiver_thread_fn, entry) != 0) {
        entry->send_queue.close();
        pthread_join(entry->s_thread, nullptr);
        erase_entry(new_fd);
        ::close(new_fd);
        delete entry;
        return -1;
    }
    entry->r_thread_started = true;

    {
        std::lock_guard<std::mutex> lock(entry->state_mtx);
        entry->connected = true;
    }
    entry->connected_cv.notify_all();

    return new_fd;
}

// ---------------------------------------------------------------------------
// my_connect()
// ---------------------------------------------------------------------------
int my_connect(int sockfd, const struct sockaddr *addr, socklen_t addrlen) {
    SocketEntry *entry = lookup(sockfd);
    if (!entry) { errno = EBADF; return -1; }

    int rc = ::connect(entry->raw_fd, addr, addrlen);
    if (rc < 0) {
        return -1;
    }

    {
        std::lock_guard<std::mutex> lock(entry->state_mtx);
        entry->connected = true;
    }
    entry->connected_cv.notify_all();
    return 0;
}

// ---------------------------------------------------------------------------
// my_send()
//
// Pushes the message onto the bounded send_queue and returns. The S-thread
// (woken via the queue's internal condition variable) performs the actual
// blocking network write asynchronously. my_send() itself only blocks if
// the send queue is momentarily full (backpressure), which is the
// "blocking until the full message is buffered" requirement.
// ---------------------------------------------------------------------------
int my_send(int sockfd, const void *buf, size_t len, int /*flags*/) {
    if (!buf && len > 0) { errno = EINVAL; return -1; }

    SocketEntry *entry = lookup(sockfd);
    if (!entry) { errno = EBADF; return -1; }

    {
        std::unique_lock<std::mutex> lock(entry->state_mtx);
        if (!entry->connected) { errno = ENOTCONN; return -1; }
    }

    Message msg(buf, len);
    if (!entry->send_queue.push(std::move(msg))) {
        errno = EPIPE; // queue closed -> socket is being shut down
        return -1;
    }
    return static_cast<int>(len);
}

// ---------------------------------------------------------------------------
// my_recv()
//
// Blocks on recv_queue until the R-thread has assembled a full message (or
// the connection has been closed by the peer / locally). Copies up to
// `len` bytes into the caller's buffer -- exactly one message boundary is
// preserved per call, matching the "no partial reads" requirement.
//
// If the assembled message is LARGER than the caller's buffer, we copy as
// much as fits and discard the remainder (consistent with typical recv()
// semantics where excess can be lost); callers should size buf generously
// or check application-level length information themselves.
// ---------------------------------------------------------------------------
int my_recv(int sockfd, void *buf, size_t len, int /*flags*/) {
    SocketEntry *entry = lookup(sockfd);
    if (!entry) { errno = EBADF; return -1; }

    Message msg;
    if (!entry->recv_queue.pop(msg)) {
        // Queue closed and empty => peer closed connection, no more data.
        return 0;
    }

    size_t to_copy = msg.data.size();
    if (to_copy > len) to_copy = len;
    if (to_copy > 0 && buf) {
        std::memcpy(buf, msg.data.data(), to_copy);
    }
    return static_cast<int>(to_copy);
}

// ---------------------------------------------------------------------------
// my_close()
//
// Cleanly shuts down both worker threads and releases all resources for
// this socket:
//   1. Mark the entry as closing.
//   2. Close send_queue -- wakes the S-thread (and any blocked my_send())
//      so it exits its loop once drained.
//   3. shutdown() the raw fd so a blocked read() in the R-thread unblocks
//      with EOF instead of hanging forever.
//   4. Close recv_queue too, in case the R-thread hasn't already done so.
//   5. Join both threads (bounded: they are guaranteed to wake up due to
//      steps 2-4).
//   6. close() the real fd, remove the table entry, and delete the entry.
// ---------------------------------------------------------------------------
int my_close(int sockfd) {
    SocketEntry *entry = lookup(sockfd);
    if (!entry) { errno = EBADF; return -1; }

    // Remove from the table first so concurrent my_send/my_recv calls on
    // this fd fail fast with EBADF instead of racing the teardown below.
    erase_entry(sockfd);

    {
        std::lock_guard<std::mutex> lock(entry->state_mtx);
        entry->closing = true;
    }

    // Step 2: stop the S-thread (and unblock any my_send() waiting for
    // queue space).
    entry->send_queue.close();

    // Step 3: force any blocked read()/write() in the worker threads to
    // return, by shutting down both directions of the socket.
    ::shutdown(entry->raw_fd, SHUT_RDWR);

    // Step 4: stop the R-thread's consumers (it likely already closed this
    // itself on EOF, but do it defensively in case my_close() races ahead
    // of that).
    entry->recv_queue.close();

    if (entry->s_thread_started) pthread_join(entry->s_thread, nullptr);
    if (entry->r_thread_started) pthread_join(entry->r_thread, nullptr);

    int rc = ::close(entry->raw_fd);

    delete entry; // releases send_queue / recv_queue / mutexes / cvs

    return rc;
}
