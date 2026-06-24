// test_server.cpp
// ---------------------------------------------------------------------------
// Simple echo-style server built on top of the my_socket message-oriented
// API. Accepts multiple concurrent clients; each accepted connection is
// handled on its own pthread, so the server can serve many clients at once.
// Each client connection already has its own S-thread/R-thread internally
// (created by my_accept()), so this handler thread only deals with
// complete, already-framed messages via my_recv()/my_send().
//
// Usage: ./test_server <port>
// ---------------------------------------------------------------------------

#include "my_socket.h"

#include <arpa/inet.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <netinet/in.h>
#include <pthread.h>
#include <string>
#include <unistd.h>
#include <vector>

// Max size we're willing to receive into a stack buffer per message.
static const size_t MAX_MSG = 64 * 1024;

struct ClientArg {
    int client_fd;
    std::string client_ip; // dotted-decimal, filled in before thread starts
};

static void *handle_client(void *arg_ptr) {
    ClientArg *arg = static_cast<ClientArg *>(arg_ptr);
    int client_fd = arg->client_fd;
    std::string ip = arg->client_ip;
    delete arg;

    printf("[server] client connected from %s (fd=%d)\n", ip.c_str(), client_fd);

    std::vector<char> buf(MAX_MSG);

    for (;;) {
        int n = my_recv(client_fd, buf.data(), buf.size(), 0);
        if (n < 0) {
            fprintf(stderr, "[server] my_recv error on fd=%d\n", client_fd);
            break;
        }
        if (n == 0) {
            printf("[server] client fd=%d disconnected\n", client_fd);
            break;
        }

        printf("[server] received %d bytes from fd=%d: %.*s\n",
               n, client_fd, n, buf.data());

        // Echo the message back, prefixed, so the client can confirm
        // message boundaries survived the round trip.
        std::string reply = "ECHO: ";
        reply.append(buf.data(), n);

        if (my_send(client_fd, reply.data(), reply.size(), 0) < 0) {
            fprintf(stderr, "[server] my_send error on fd=%d\n", client_fd);
            break;
        }
    }

    my_close(client_fd);
    return nullptr;
}

int main(int argc, char *argv[]) {
    if (argc != 2) {
        fprintf(stderr, "Usage: %s <port>\n", argv[0]);
        return 1;
    }
    int port = atoi(argv[1]);

    // Unbuffer stdout so log lines appear immediately even when redirected
    // to a file (useful when running the server in the background).
    setvbuf(stdout, nullptr, _IONBF, 0);

    int listen_fd = my_socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        perror("my_socket");
        return 1;
    }

    int opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in server_addr;
    std::memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(static_cast<uint16_t>(port));

    if (my_bind(listen_fd, reinterpret_cast<struct sockaddr *>(&server_addr),
                sizeof(server_addr)) < 0) {
        perror("my_bind");
        return 1;
    }

    if (my_listen(listen_fd, 16) < 0) {
        perror("my_listen");
        return 1;
    }

    printf("[server] listening on port %d\n", port);

    for (;;) {
        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);

        int client_fd = my_accept(listen_fd,
                                   reinterpret_cast<struct sockaddr *>(&client_addr),
                                   &client_len);
        if (client_fd < 0) {
            perror("my_accept");
            continue;
        }

        ClientArg *arg = new ClientArg();
        arg->client_fd = client_fd;
        arg->client_ip = inet_ntoa(client_addr.sin_addr);

        // One handler thread per client connection -> concurrent clients.
        pthread_t tid;
        if (pthread_create(&tid, nullptr, handle_client, arg) != 0) {
            perror("pthread_create");
            my_close(client_fd);
            delete arg;
            continue;
        }
        pthread_detach(tid);
    }

    my_close(listen_fd);
    return 0;
}
