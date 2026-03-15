CC = gcc
CFLAGS = -g -DDEBUG -Wall -Wextra

EXECUTABLE = peer_test tracker

%.o : %.c
	$(CC) $(CFLAGS) -c -o $@ $^

all: tracker peer_test

tracker: tracker.o peers.o protocole.o log.o config.o
peer_test: peer_test.o

clean:
	rm -rf $(EXECUTABLE) *.o
