// test_client.cpp
// ---------------------------------------------------------------------------
// Simple client built on top of the my_socket message-oriented API.
// Connects to test_server, sends a handful of variable-length messages,
// and prints back whatever the server echoes -- demonstrating that
// message boundaries are preserved end-to-end through my_send()/my_recv().
//
// Usage: ./test_client <server_ip> <port> [num_messages]
// ---------------------------------------------------------------------------

#include "my_socket.h"

#include <arpa/inet.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <netinet/in.h>
#include <string>
#include <vector>

int main(int argc, char *argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <server_ip> <port> [num_messages]\n", argv[0]);
        return 1;
    }
    const char *server_ip = argv[1];
    int port = atoi(argv[2]);
    int num_messages = (argc >= 4) ? atoi(argv[3]) : 5;

    setvbuf(stdout, nullptr, _IONBF, 0);

    int sockfd = my_socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd < 0) {
        perror("my_socket");
        return 1;
    }

    struct sockaddr_in server_addr;
    std::memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(static_cast<uint16_t>(port));
    if (inet_pton(AF_INET, server_ip, &server_addr.sin_addr) <= 0) {
        fprintf(stderr, "Invalid server IP: %s\n", server_ip);
        return 1;
    }

    if (my_connect(sockfd, reinterpret_cast<struct sockaddr *>(&server_addr),
                    sizeof(server_addr)) < 0) {
        perror("my_connect");
        return 1;
    }

    printf("[client] connected to %s:%d\n", server_ip, port);

    // Send a series of VARIABLE-LENGTH messages, growing each time, to
    // exercise message-boundary preservation (short messages, long
    // messages, all in the same TCP stream).
    for (int i = 0; i < num_messages; ++i) {
        // Build a message whose length grows with i, e.g.
        // "msg-0:X", "msg-1:XX", "msg-2:XXX", ...
        std::string body = "msg-" + std::to_string(i) + ":";
        body.append(static_cast<size_t>(i) * 5 + 1, 'X');

        int sent = my_send(sockfd, body.data(), body.size(), 0);
        if (sent < 0) {
            perror("my_send");
            break;
        }
        printf("[client] sent message %d (%zu bytes)\n", i, body.size());

        // Block until the corresponding (or any) reply message is fully
        // assembled and ready -- no partial reads.
        std::vector<char> buf(64 * 1024);
        int n = my_recv(sockfd, buf.data(), buf.size(), 0);
        if (n < 0) {
            perror("my_recv");
            break;
        }
        if (n == 0) {
            printf("[client] server closed connection\n");
            break;
        }
        printf("[client] got reply (%d bytes): %.*s\n", n, n, buf.data());
    }

    my_close(sockfd);
    printf("[client] done\n");
    return 0;
}
