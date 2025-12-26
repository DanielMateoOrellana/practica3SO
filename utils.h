#ifndef AKLIGHT_UTILS_H
#define AKLIGHT_UTILS_H

#include <stddef.h>
#include <stdbool.h>
#include <sys/types.h>

// Network utilities
ssize_t akl_send_all(int fd, const void *buf, size_t n);
int akl_send_line(int fd, const char *line);
int akl_read_line(int fd, char *out, size_t cap);

// Topic matching with wildcard support
bool akl_topic_match(const char *filter, const char *topic);

#endif /* AKLIGHT_UTILS_H */
