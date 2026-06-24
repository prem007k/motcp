# Message-Oriented TCP Library

A user-space Message-Oriented TCP (MOTCP) library implemented in C++ using POSIX sockets, pthreads, mutexes, and condition variables.

The library provides a message-based communication abstraction on top of TCP streams, ensuring that every message sent using `my_send()` is received as a complete message using `my_recv()`, preserving application-level message boundaries.

---

## Features

* Message-oriented communication over TCP
* 4-byte length-prefixed framing protocol
* Dedicated sender and receiver worker threads per connection
* Thread-safe message queues
* Producer-consumer synchronization using mutexes and condition variables
* Reliable handling of partial TCP reads and writes
* Multi-client server support
* Graceful socket shutdown and resource cleanup
* POSIX-compliant implementation using pthreads and BSD sockets

---

## System Architecture

```text
Application
     |
     v
+----------------+
|   my_send()    |
+----------------+
     |
     v
Send Queue
     |
     v
Sender Thread (S)
     |
     v
TCP Socket
     |
     v
Network
     |
     v
TCP Socket
     |
     v
Receiver Thread (R)
     |
     v
Receive Queue
     |
     v
+----------------+
|   my_recv()    |
+----------------+
```

---

## Design Overview

Each virtual socket is represented by a SocketEntry object containing:

* Underlying TCP socket descriptor
* Send message queue
* Receive message queue
* Sender thread
* Receiver thread
* Connection state information
* Synchronization primitives

A global socket table maps socket descriptors to their corresponding SocketEntry structures.

---

## Message Framing

TCP is a byte-stream protocol and does not preserve message boundaries.

To solve this problem, every outgoing message is encoded as:

```text
+----------+------------------+
| 4 bytes  | Message Payload  |
+----------+------------------+
| Length   | Actual Data      |
+----------+------------------+
```

The receiver thread reconstructs complete messages before delivering them to the application.

---

## Synchronization

The implementation uses:

* std::mutex
* std::condition_variable
* Thread-safe bounded message queues

Producer-consumer synchronization is used between:

* my_send() and Sender Thread
* Receiver Thread and my_recv()

This prevents race conditions and ensures safe concurrent access to shared buffers.

---

## API

### Socket Creation

```cpp
int my_socket(int domain, int type, int protocol);
```

Creates a message-oriented socket and starts sender/receiver worker threads.

### Bind

```cpp
int my_bind(int sockfd,
            const struct sockaddr *addr,
            socklen_t addrlen);
```

### Listen

```cpp
int my_listen(int sockfd, int backlog);
```

### Accept

```cpp
int my_accept(int sockfd,
              struct sockaddr *addr,
              socklen_t *addrlen);
```

Creates a new message-oriented connection object for each accepted client.

### Connect

```cpp
int my_connect(int sockfd,
               const struct sockaddr *addr,
               socklen_t addrlen);
```

### Send

```cpp
int my_send(int sockfd,
            const void *buf,
            size_t len,
            int flags);
```

Queues a complete message for asynchronous transmission.

### Receive

```cpp
int my_recv(int sockfd,
            void *buf,
            size_t len,
            int flags);
```

Returns exactly one complete message assembled by the receiver thread.

### Close

```cpp
int my_close(int sockfd);
```

Performs graceful shutdown and thread cleanup.

---

## Building

```bash
make
```

Or manually:

```bash
g++ -std=c++14 -pthread -c my_socket.cpp -o my_socket.o

g++ -std=c++14 -pthread test_server.cpp my_socket.o -o test_server

g++ -std=c++14 -pthread test_client.cpp my_socket.o -o test_client
```

---

## Running

Start server:

```bash
./test_server 8080
```

Start client:

```bash
./test_client 127.0.0.1 8080
```

---

## Sample Output

Client:

```text
[client] connected to 127.0.0.1:8080
[client] sent message 0 (7 bytes)
[client] got reply (13 bytes): ECHO: msg-0:X
```

Server:

```text
[server] listening on port 8080
[server] client connected
[server] received 7 bytes from client
```

---

## Technologies Used

* C++
* POSIX Sockets
* Pthreads
* Mutexes
* Condition Variables
* TCP Networking
* Concurrent Programming
* Producer-Consumer Synchronization

---

## Learning Outcomes

* TCP stream framing
* Concurrent socket programming
* Thread synchronization
* Message queue design
* Reliable network I/O
* Multi-client server architecture
* Systems programming in Linux
