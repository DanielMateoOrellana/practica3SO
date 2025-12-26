#include "common.h"
#include "protocol.h"
#include "utils.h"
#include <sys/statvfs.h>
#include <sys/sysinfo.h>
#include <netdb.h>
#include <unistd.h>

// ============================================================================
// METRIC COLLECTION FUNCTIONS
// ============================================================================

static double read_container_memory_bytes(void) {
    // cgroup v2
    FILE *f = fopen("/sys/fs/cgroup/memory.current", "r");
    if (f) {
        double v = -1;
        if (fscanf(f, "%lf", &v) == 1) { fclose(f); return v; }
        fclose(f);
    }

    // cgroup v1
    f = fopen("/sys/fs/cgroup/memory/memory.usage_in_bytes", "r");
    if (f) {
        double v = -1;
        if (fscanf(f, "%lf", &v) == 1) { fclose(f); return v; }
        fclose(f);
    }

    // fallback: RSS del proceso
    f = fopen("/proc/self/statm", "r");
    if (f) {
        long pages = 0;
        if (fscanf(f, "%*s %ld", &pages) == 1) {
            fclose(f);
            return (double)pages * (double)sysconf(_SC_PAGESIZE);
        }
        fclose(f);
    }

    return 0;
}

static double read_memory_limit_bytes(void) {
    // cgroup v2
    FILE *f = fopen("/sys/fs/cgroup/memory.max", "r");
    if (f) {
        char buf[64];
        if (fgets(buf, sizeof(buf), f)) {
            fclose(f);
            if (strcmp(buf, "max\n") == 0 || strcmp(buf, "max") == 0) {
                // No limit
                struct sysinfo si;
                if (sysinfo(&si) == 0) return (double)si.totalram;
                return -1;
            }
            return atof(buf);
        }
        fclose(f);
    }

    // cgroup v1
    f = fopen("/sys/fs/cgroup/memory/memory.limit_in_bytes", "r");
    if (f) {
        double v = -1;
        if (fscanf(f, "%lf", &v) == 1) { fclose(f); return v; }
        fclose(f);
    }

    return -1;
}

static double read_memory_percent(void) {
    double used = read_container_memory_bytes();
    double limit = read_memory_limit_bytes();
    if (used < 0 || limit <= 0) return -1;
    return (used / limit) * 100.0;
}

static double read_disk_used_percent(void) {
    struct statvfs st;
    if (statvfs("/", &st) != 0) return -1;
    double total = (double)st.f_blocks * (double)st.f_frsize;
    double freeb = (double)st.f_bfree  * (double)st.f_frsize;
    if (total <= 0) return -1;
    double used = total - freeb;
    return (used / total) * 100.0;
}

static double read_disk_available_bytes(void) {
    struct statvfs st;
    if (statvfs("/", &st) != 0) return -1;
    return (double)st.f_bavail * (double)st.f_frsize;
}

static double read_cpu_usage_percent(void) {
    // Read CPU usage from /proc/stat
    static long long prev_total = 0;
    static long long prev_idle = 0;
    
    FILE *f = fopen("/proc/stat", "r");
    if (!f) return -1;
    
    char line[256];
    if (!fgets(line, sizeof(line), f)) {
        fclose(f);
        return -1;
    }
    fclose(f);
    
    long long user, nice, system, idle, iowait, irq, softirq, steal;
    if (sscanf(line, "cpu %lld %lld %lld %lld %lld %lld %lld %lld",
               &user, &nice, &system, &idle, &iowait, &irq, &softirq, &steal) < 4) {
        return -1;
    }
    
    long long total = user + nice + system + idle + iowait + irq + softirq + steal;
    long long idle_time = idle + iowait;
    
    double cpu_pct = 0;
    if (prev_total > 0) {
        long long total_diff = total - prev_total;
        long long idle_diff = idle_time - prev_idle;
        if (total_diff > 0) {
            cpu_pct = 100.0 * (double)(total_diff - idle_diff) / (double)total_diff;
        }
    }
    
    prev_total = total;
    prev_idle = idle_time;
    
    return cpu_pct;
}

static double read_uptime_seconds(void) {
    FILE *f = fopen("/proc/uptime", "r");
    if (!f) return -1;
    double uptime = 0;
    if (fscanf(f, "%lf", &uptime) != 1) uptime = -1;
    fclose(f);
    return uptime;
}

static long read_num_processes(void) {
    FILE *f = fopen("/proc/loadavg", "r");
    if (!f) return -1;
    
    double load1, load5, load15;
    int running, total;
    if (fscanf(f, "%lf %lf %lf %d/%d", &load1, &load5, &load15, &running, &total) != 5) {
        fclose(f);
        return -1;
    }
    fclose(f);
    return total;
}

static double read_load_average(void) {
    FILE *f = fopen("/proc/loadavg", "r");
    if (!f) return -1;
    double load1 = 0;
    if (fscanf(f, "%lf", &load1) != 1) load1 = -1;
    fclose(f);
    return load1;
}

// ============================================================================
// NETWORK CONNECTION
// ============================================================================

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

// ============================================================================
// MAIN
// ============================================================================

int main(int argc, char **argv) {
    (void)argc; (void)argv;

    const char *host = getenv("BROKER_HOST");
    const char *port_s = getenv("BROKER_PORT");
    const char *client = getenv("CLIENT_ID");
    const char *interval_s = getenv("INTERVAL_MS");
    const char *use_key_s = getenv("USE_PARTITION_KEY");  // 0 or 1

    if (!host) host = "broker";
    int port = port_s ? atoi(port_s) : 1883;
    if (!client) client = "producer1";
    int interval_ms = interval_s ? atoi(interval_s) : 1000;
    if (interval_ms < 200) interval_ms = 200;
    int use_key = use_key_s ? atoi(use_key_s) : 0;

    printf("======================================================\n");
    printf("  AKLight Producer v2.0\n");
    printf("======================================================\n");
    printf("  Client ID:       %s\n", client);
    printf("  Broker:          %s:%d\n", host, port);
    printf("  Interval:        %d ms\n", interval_ms);
    printf("  Use Key:         %s\n", use_key ? "yes" : "no (round-robin)");
    printf("======================================================\n");

    // Retry connection with backoff
    int fd = -1;
    int retry = 0;
    while (fd < 0 && retry < 30) {
        fd = connect_to_broker(host, port);
        if (fd < 0) {
            printf("[PRODUCER] Waiting for broker... (attempt %d)\n", retry + 1);
            sleep(2);
            retry++;
        }
    }
    if (fd < 0) die("connect");

    char line[AKL_MAX_LINE];

    // cleanSession doesn't matter for producers, set 1
    snprintf(line, sizeof(line), "HELLO %s PRODUCER 1\n", client);
    akl_send_line(fd, line);
    if (akl_read_line(fd, line, sizeof(line)) <= 0) die("HELLO resp");
    if (strncmp(line, "OK", 2) != 0) { fprintf(stderr, "broker: %s\n", line); exit(2); }

    printf("[PRODUCER] Connected to broker. Starting metrics collection...\n\n");

    // Initialize CPU reading (needs two samples)
    read_cpu_usage_percent();
    usleep(100000);

    while (1) {
        // Collect metrics
        double mem_bytes = read_container_memory_bytes();
        double mem_percent = read_memory_percent();
        double disk_percent = read_disk_used_percent();
        double disk_avail = read_disk_available_bytes();
        double cpu_percent = read_cpu_usage_percent();
        double uptime = read_uptime_seconds();
        double load_avg = read_load_average();
        
        if (mem_bytes < 0) mem_bytes = 0;
        if (mem_percent < 0) mem_percent = 0;
        if (disk_percent < 0) disk_percent = 0;
        if (disk_avail < 0) disk_avail = 0;
        if (cpu_percent < 0) cpu_percent = 0;
        if (uptime < 0) uptime = 0;
        if (load_avg < 0) load_avg = 0;

        // Build topics with multiple levels
        // Format: docker/<producer_id>/<category>/<metric>
        char cmd[AKL_MAX_LINE];
        
        // Metric 1: Memory usage in bytes
        if (use_key) {
            snprintf(cmd, sizeof(cmd), "PUB docker/%s/memory/bytes :%s %.0f\n", 
                     client, client, mem_bytes);
        } else {
            snprintf(cmd, sizeof(cmd), "PUB docker/%s/memory/bytes %.0f\n", 
                     client, mem_bytes);
        }
        akl_send_line(fd, cmd);
        akl_read_line(fd, line, sizeof(line));
        
        // Metric 2: Memory usage percentage
        if (use_key) {
            snprintf(cmd, sizeof(cmd), "PUB docker/%s/memory/percent :%s %.2f\n", 
                     client, client, mem_percent);
        } else {
            snprintf(cmd, sizeof(cmd), "PUB docker/%s/memory/percent %.2f\n", 
                     client, mem_percent);
        }
        akl_send_line(fd, cmd);
        akl_read_line(fd, line, sizeof(line));

        // Metric 3: Disk usage percentage
        if (use_key) {
            snprintf(cmd, sizeof(cmd), "PUB docker/%s/disk/used_percent :%s %.2f\n", 
                     client, client, disk_percent);
        } else {
            snprintf(cmd, sizeof(cmd), "PUB docker/%s/disk/used_percent %.2f\n", 
                     client, disk_percent);
        }
        akl_send_line(fd, cmd);
        akl_read_line(fd, line, sizeof(line));

        // Metric 4: Disk available bytes
        if (use_key) {
            snprintf(cmd, sizeof(cmd), "PUB docker/%s/disk/available_bytes :%s %.0f\n", 
                     client, client, disk_avail);
        } else {
            snprintf(cmd, sizeof(cmd), "PUB docker/%s/disk/available_bytes %.0f\n", 
                     client, disk_avail);
        }
        akl_send_line(fd, cmd);
        akl_read_line(fd, line, sizeof(line));

        // Metric 5: CPU usage percentage
        if (use_key) {
            snprintf(cmd, sizeof(cmd), "PUB docker/%s/cpu/percent :%s %.2f\n", 
                     client, client, cpu_percent);
        } else {
            snprintf(cmd, sizeof(cmd), "PUB docker/%s/cpu/percent %.2f\n", 
                     client, cpu_percent);
        }
        akl_send_line(fd, cmd);
        akl_read_line(fd, line, sizeof(line));

        // Metric 6: System uptime
        if (use_key) {
            snprintf(cmd, sizeof(cmd), "PUB docker/%s/system/uptime_sec :%s %.0f\n", 
                     client, client, uptime);
        } else {
            snprintf(cmd, sizeof(cmd), "PUB docker/%s/system/uptime_sec %.0f\n", 
                     client, uptime);
        }
        akl_send_line(fd, cmd);
        akl_read_line(fd, line, sizeof(line));

        // Metric 7: Load average (1min)
        if (use_key) {
            snprintf(cmd, sizeof(cmd), "PUB docker/%s/system/load_avg :%s %.2f\n", 
                     client, client, load_avg);
        } else {
            snprintf(cmd, sizeof(cmd), "PUB docker/%s/system/load_avg %.2f\n", 
                     client, load_avg);
        }
        akl_send_line(fd, cmd);
        akl_read_line(fd, line, sizeof(line));

        printf("[%s] mem=%.0f bytes (%.1f%%), disk=%.1f%%, cpu=%.1f%%, load=%.2f\n",
               client, mem_bytes, mem_percent, disk_percent, cpu_percent, load_avg);

        usleep((useconds_t)interval_ms * 1000);
    }

    close(fd);
    return 0;
}
