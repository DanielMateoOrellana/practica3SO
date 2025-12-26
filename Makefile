CC=gcc
CFLAGS=-O2 -Wall -Wextra -pedantic -pthread

all: broker producer consumer

broker: broker.c utils.c
	$(CC) $(CFLAGS) -o broker broker.c utils.c

producer: producer.c utils.c
	$(CC) $(CFLAGS) -o producer producer.c utils.c

consumer: consumer.c utils.c
	$(CC) $(CFLAGS) -o consumer consumer.c utils.c

clean:
	rm -f broker producer consumer
