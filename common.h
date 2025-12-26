#ifndef AKLIGHT_COMMON_H
#define AKLIGHT_COMMON_H

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <stdbool.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <time.h>
#include <pthread.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/stat.h>
#include <fcntl.h>

#define AKL_MAX_LINE 4096
#define AKL_MAX_TOPIC 256
#define AKL_MAX_ID 128
#define AKL_MAX_PAYLOAD 512
#define AKL_MAX_KEY 64
#define AKL_MAX_PARTITIONS 8

static inline int64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000LL + ts.tv_nsec / 1000000LL;
}

static inline void die(const char *msg) {
    perror(msg);
    exit(1);
}

// Hash function for key-based partition selection
static inline uint32_t akl_hash(const char *key) {
    uint32_t h = 5381;
    int c;
    while ((c = *key++))
        h = ((h << 5) + h) + (uint32_t)c;
    return h;
}

#endif
