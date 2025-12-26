#include "common.h"
#include "protocol.h"
#include "utils.h"
#include <netdb.h>
#include <signal.h>

static volatile int g_running = 1;

static void signal_handler(int sig) {
    (void)sig;
    g_running = 0;
}

static int connect_to_broker(const char *host, int port) {
    char portstr[16];
    snprintf(portstr, sizeof(portstr), "%d", port);

    struct addrinfo hints, *res = NULL, *rp = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    int gai = getaddrinfo(host, portstr, &hints, &res);
    if (gai != 0 || !res) {
        errno = EINVAL;
        return -1;
    }

    int fd = -1;
    int last_errno = 0;

    for (rp = res; rp != NULL; rp = rp->ai_next) {
        fd = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd < 0) { last_errno = errno; continue; }

        if (connect(fd, rp->ai_addr, rp->ai_addrlen) == 0) {
            freeaddrinfo(res);
            return fd;
        }

        last_errno = errno;
        close(fd);
        fd = -1;
    }

    freeaddrinfo(res);
    errno = last_errno ? last_errno : ECONNREFUSED;
    return -1;
}

static void print_message(const char *line) {
    // Parse: MSG <id> <ts_ms> <topic> <partition> <payload>
    long long id = 0, ts = 0;
    int partition = 0;
    char topic[AKL_MAX_TOPIC] = {0};
    char payload[AKL_MAX_PAYLOAD] = {0};
    
    if (sscanf(line, "MSG %lld %lld %255s %d %511[^\n]", 
               &id, &ts, topic, &partition, payload) >= 4) {
        
        // Format timestamp
        time_t sec = (time_t)(ts / 1000);
        struct tm *tm = localtime(&sec);
        char time_str[32];
        strftime(time_str, sizeof(time_str), "%H:%M:%S", tm);
        
        // Pretty print based on metric type
        printf("[%s] #%lld P%d | %s = %s\n", 
               time_str, id, partition, topic, payload);
        fflush(stdout);
    }
}

int main(int argc, char **argv) {
    (void)argc; (void)argv;
    
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    const char *host = getenv("BROKER_HOST");
    const char *port_s = getenv("BROKER_PORT");
    const char *client = getenv("CLIENT_ID");
    const char *filter = getenv("TOPIC_FILTER");
    const char *clean_s = getenv("CLEAN_SESSION");

    if (!host) host = "broker";
    int port = port_s ? atoi(port_s) : 1883;
    if (!client) client = "consumer1";
    if (!filter) filter = "docker/#";
    int clean = clean_s ? atoi(clean_s) : 0; // default persistent

    printf("======================================================\n");
    printf("  AKLight Consumer v2.0\n");
    printf("======================================================\n");
    printf("  Client ID:       %s\n", client);
    printf("  Broker:          %s:%d\n", host, port);
    printf("  Topic Filter:    %s\n", filter);
    printf("  Session:         %s\n", clean ? "non-persistent" : "persistent");
    printf("======================================================\n\n");

    // Retry connection with backoff
    int fd = -1;
    int retry = 0;
    while (fd < 0 && retry < 30 && g_running) {
        fd = connect_to_broker(host, port);
        if (fd < 0) {
            printf("[CONSUMER] Waiting for broker... (attempt %d)\n", retry + 1);
            sleep(2);
            retry++;
        }
    }
    if (fd < 0) {
        if (g_running) die("connect");
        return 0;
    }

    char line[AKL_MAX_LINE];

    snprintf(line, sizeof(line), "HELLO %s CONSUMER %d\n", client, clean ? 1 : 0);
    akl_send_line(fd, line);
    if (akl_read_line(fd, line, sizeof(line)) <= 0) die("HELLO resp");
    if (strncmp(line, "OK", 2) != 0) { fprintf(stderr, "broker: %s\n", line); exit(2); }

    snprintf(line, sizeof(line), "SUB %s\n", filter);
    akl_send_line(fd, line);

    printf("[CONSUMER] Connected and subscribed to: %s\n", filter);
    printf("[CONSUMER] Receiving historical messages...\n\n");

    int history_count = 0;
    int live_count = 0;
    bool in_live_mode = false;

    // Receive history until ENDHIST, then keep streaming MSG
    while (g_running) {
        int r = akl_read_line(fd, line, sizeof(line));
        if (r <= 0) break;

        if (strcmp(line, "ENDHIST") == 0) {
            printf("\n========== END OF HISTORY (%d messages) ==========\n", history_count);
            printf("========== LIVE STREAM ==========\n\n");
            in_live_mode = true;
            continue;
        }
        
        if (strncmp(line, "MSG ", 4) == 0) {
            print_message(line);
            if (in_live_mode) {
                live_count++;
            } else {
                history_count++;
            }
            continue;
        }
        
        if (strncmp(line, "ERR ", 4) == 0) {
            fprintf(stderr, "[ERROR] %s\n", line + 4);
            continue;
        }
        
        if (strcmp(line, "OK") == 0) {
            continue;
        }
        
        // Unknown message
        printf("[?] %s\n", line);
    }

    printf("\n[CONSUMER] Disconnecting. History: %d, Live: %d\n", 
           history_count, live_count);

    close(fd);
    return 0;
}
