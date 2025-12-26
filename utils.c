#include "common.h"

ssize_t akl_send_all(int fd, const void *buf, size_t n) {
    const uint8_t *p = (const uint8_t*)buf;
    size_t left = n;
    while (left > 0) {
        ssize_t w = send(fd, p, left, 0);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (w == 0) break;
        p += w;
        left -= (size_t)w;
    }
    return (ssize_t)(n - left);
}

int akl_send_line(int fd, const char *line) {
    size_t n = strlen(line);
    return (akl_send_all(fd, line, n) == (ssize_t)n) ? 0 : -1;
}

int akl_read_line(int fd, char *out, size_t cap) {
    // Reads until '\n' (not included), returns 1 on success, 0 on EOF, -1 on error.
    size_t used = 0;
    while (used + 1 < cap) {
        char c;
        ssize_t r = recv(fd, &c, 1, 0);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r == 0) {
            if (used == 0) return 0;
            break;
        }
        if (c == '\n') break;
        if (c == '\r') continue;
        out[used++] = c;
    }
    out[used] = '\0';
    return 1;
}

static bool prefix_match(const char *s, const char *prefix) {
    return strncmp(s, prefix, strlen(prefix)) == 0;
}

bool akl_topic_match(const char *filter, const char *topic) {
    // Multi-level wildcard '#': if filter == "#" => match all.
    // If filter ends with "/#" => prefix match on the part before "/#".
    if (!filter || !topic) return false;
    if (strcmp(filter, "#") == 0) return true;

    const char *hash = strstr(filter, "/#");
    if (hash && hash[2] == '\0') {
        // filter like "a/b/#"
        size_t prefix_len = (size_t)(hash - filter);
        if (prefix_len == 0) return true; // "/#" weird, treat as match all
        char prefix[AKL_MAX_TOPIC];
        if (prefix_len >= sizeof(prefix)) return false;
        memcpy(prefix, filter, prefix_len);
        prefix[prefix_len] = '\0';

        if (strcmp(topic, prefix) == 0) return true;
        char with_slash[AKL_MAX_TOPIC];
        snprintf(with_slash, sizeof(with_slash), "%s/", prefix);
        return prefix_match(topic, with_slash);
    }

    // Exact match otherwise
    return strcmp(filter, topic) == 0;
}
