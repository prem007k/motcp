# Makefile for the Message-Oriented TCP wrapper.
#
# Targets:
#   make            - builds test_server and test_client
#   make server     - builds only test_server
#   make client     - builds only test_client
#   make clean      - removes build artifacts

CXX      := g++
CXXFLAGS := -std=c++14 -Wall -Wextra -g -pthread
LDFLAGS  := -pthread

OBJS := my_socket.o

all: test_server test_client

my_socket.o: my_socket.cpp my_socket.h
	$(CXX) $(CXXFLAGS) -c my_socket.cpp -o my_socket.o

test_server: test_server.cpp my_socket.h $(OBJS)
	$(CXX) $(CXXFLAGS) test_server.cpp $(OBJS) -o test_server $(LDFLAGS)

test_client: test_client.cpp my_socket.h $(OBJS)
	$(CXX) $(CXXFLAGS) test_client.cpp $(OBJS) -o test_client $(LDFLAGS)

server: test_server

client: test_client

clean:
	rm -f *.o test_server test_client

.PHONY: all server client clean
