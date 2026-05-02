CC = gcc
CFLAGS = -g -Wall -Wextra -Werror -pthread

EXECUTABLE = peer_test tracker

%.o : %.c
	$(CC) $(CFLAGS) -c -o $@ $^

all: tracker peer_test

tracker: tracker.o peer_table.o file_table.o protocole.o log.o config.o thpool.o 
	$(CC) $(CFLAGS) $^ -o $@

peer_test: peer_test.o

clean:
	rm -rf $(EXECUTABLE) *.o
