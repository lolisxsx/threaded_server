CC ?= gcc
CFLAGS ?= -std=c11 -Wall -Wextra -Wpedantic -O2 -g

server: server.c
	$(CC) $(CFLAGS) -pthread -o $@ $<

clean:
	rm -f server

.PHONY: clean
