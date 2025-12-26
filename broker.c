#include "common.h"
#include "protocol.h"
#include "utils.h"
#include <netdb.h>

// ============================================================================
// DATA STRUCTURES
// ============================================================================

typedef struct Subscriber {
    int fd;
    char client_id[AKL_MAX_ID];
    char filter[AKL_MAX_TOPIC];
    bool clean_session;     // 1 = non-persistent, 0 = persistent
    int64_t last_id;        // last delivered message id (persistent sessions)
    struct Subscriber *next;
} Subscriber;

typedef struct TopicPartition {
    char topic_prefix[AKL_MAX_TOPIC];  // base topic (without partition suffix)
    int num_partitions;
    int round_robin_counter;           // for round-robin when no key
    struct TopicPartition *next;
} TopicPartition;

typedef struct PeerBroker {
    int fd;
    char broker_id[AKL_MAX_ID];
    char host[256];
    int port;
    bool connected;
    struct PeerBroker *next;
} PeerBroker;

// ============================================================================
// GLOBAL STATE
// ============================================================================

static pthread_mutex_t g_subs_mu = PTHREAD_MUTEX_INITIALIZER;
static Subscriber *g_subs = NULL;

static pthread_mutex_t g_topics_mu = PTHREAD_MUTEX_INITIALIZER;
static TopicPartition *g_topics = NULL;

static pthread_mutex_t g_peers_mu = PTHREAD_MUTEX_INITIALIZER;
static PeerBroker *g_peers = NULL;

static const char *DATA_DIR = "data";
static const char *LOG_PATH = "data/broker.log";
static const char *SESS_DIR = "data/sessions";

static int g_retention_sec = 300;       // default 5 minutes
static int g_default_partitions = 2;    // default partitions per topic
static int64_t g_next_id = 1;
static char g_broker_id[AKL_MAX_ID] = "broker1";
static int g_broker_port = 1883;

// ============================================================================
// DIRECTORY & SESSION MANAGEMENT
// ============================================================================

static void ensure_dirs(void) {
    mkdir(DATA_DIR, 0777);
    mkdir(SESS_DIR, 0777);
}

static int64_t read_last_id_from_log(void) {
    FILE *f = fopen(LOG_PATH, "r");
    if (!f) return 0;
    char line[AKL_MAX_LINE];
    int64_t last = 0;
    while (fgets(line, sizeof(line), f)) {
        char *p = strchr(line, '|');
        if (!p) continue;
        *p = '\0';
        int64_t id = atoll(line);
        if (id > last) last = id;
        *p = '|';
    }
    fclose(f);
    return last;
}

static void session_path(char *out, size_t cap, const char *client_id) {
    char safe[AKL_MAX_ID];
    size_t j = 0;
    for (size_t i = 0; client_id[i] && j + 1 < sizeof(safe); i++) {
        char c = client_id[i];
        if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
            (c >= '0' && c <= '9') || c == '_' || c == '-') {
            safe[j++] = c;
        }
    }
    safe[j] = '\0';
    snprintf(out, cap, "%s/%s.state", SESS_DIR, safe[0] ? safe : "anon");
}

static int64_t load_session_last_id(const char *client_id) {
    char path[512];
    session_path(path, sizeof(path), client_id);
    FILE *f = fopen(path, "r");
    if (!f) return 0;
    long long v = 0;
    if (fscanf(f, "%lld", &v) != 1) v = 0;
    fclose(f);
    return (int64_t)v;
}

static void save_session_last_id(const char *client_id, int64_t last_id) {
    char path[512];
    session_path(path, sizeof(path), client_id);
    FILE *f = fopen(path, "w");
    if (!f) return;
    fprintf(f, "%lld\n", (long long)last_id);
    fclose(f);
}

// ============================================================================
// PARTITION MANAGEMENT
// ============================================================================

static TopicPartition* get_or_create_topic(const char *topic_prefix) {
    pthread_mutex_lock(&g_topics_mu);
    
    TopicPartition *tp = g_topics;
    while (tp) {
        if (strcmp(tp->topic_prefix, topic_prefix) == 0) {
            pthread_mutex_unlock(&g_topics_mu);
            return tp;
        }
        tp = tp->next;
    }
    
    // Create new topic partition config
    tp = (TopicPartition*)calloc(1, sizeof(TopicPartition));
    if (!tp) {
        pthread_mutex_unlock(&g_topics_mu);
        return NULL;
    }
    snprintf(tp->topic_prefix, sizeof(tp->topic_prefix), "%s", topic_prefix);
    tp->num_partitions = g_default_partitions;
    tp->round_robin_counter = 0;
    tp->next = g_topics;
    g_topics = tp;
    
    pthread_mutex_unlock(&g_topics_mu);
    return tp;
}

static int select_partition(const char *topic_prefix, const char *key) {
    TopicPartition *tp = get_or_create_topic(topic_prefix);
    if (!tp) return 0;
    
    int partition;
    if (key && key[0] != '\0') {
        // Key-based partition selection
        partition = (int)(akl_hash(key) % (uint32_t)tp->num_partitions);
    } else {
        // Round-robin partition selection
        pthread_mutex_lock(&g_topics_mu);
        partition = tp->round_robin_counter % tp->num_partitions;
        tp->round_robin_counter++;
        pthread_mutex_unlock(&g_topics_mu);
    }
    return partition;
}

// ============================================================================
// SUBSCRIBER MANAGEMENT
// ============================================================================

static void subs_add(Subscriber *s) {
    pthread_mutex_lock(&g_subs_mu);
    s->next = g_subs;
    g_subs = s;
    pthread_mutex_unlock(&g_subs_mu);
}

static void subs_remove_fd(int fd) {
    pthread_mutex_lock(&g_subs_mu);
    Subscriber **pp = &g_subs;
    while (*pp) {
        if ((*pp)->fd == fd) {
            Subscriber *victim = *pp;
            *pp = victim->next;
            close(victim->fd);
            free(victim);
            break;
        }
        pp = &(*pp)->next;
    }
    pthread_mutex_unlock(&g_subs_mu);
}

// ============================================================================
// CLUSTER / PEER BROKER MANAGEMENT
// ============================================================================

static int connect_to_host(const char *host, int port) {
    char portstr[16];
    snprintf(portstr, sizeof(portstr), "%d", port);

    struct addrinfo hints, *res = NULL, *rp = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    int gai = getaddrinfo(host, portstr, &hints, &res);
    if (gai != 0 || !res) return -1;

    int fd = -1;
    for (rp = res; rp != NULL; rp = rp->ai_next) {
        fd = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd < 0) continue;
        if (connect(fd, rp->ai_addr, rp->ai_addrlen) == 0) {
            freeaddrinfo(res);
            return fd;
        }
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    return -1;
}

static void sync_to_peer(PeerBroker *peer, int64_t id, int64_t ts, 
                         const char *topic, int partition, 
                         const char *key, const char *payload) {
    if (!peer->connected || peer->fd < 0) return;
    
    char cmd[AKL_MAX_LINE];
    snprintf(cmd, sizeof(cmd), "CLUSTER_SYNC %lld %lld %s %d %s %s\n",
             (long long)id, (long long)ts, topic, partition,
             (key && key[0]) ? key : "-", payload);
    
    if (akl_send_line(peer->fd, cmd) != 0) {
        peer->connected = false;
        close(peer->fd);
        peer->fd = -1;
    }
}

static void sync_to_all_peers(int64_t id, int64_t ts, const char *topic,
                              int partition, const char *key, const char *payload) {
    pthread_mutex_lock(&g_peers_mu);
    PeerBroker *peer = g_peers;
    while (peer) {
        sync_to_peer(peer, id, ts, topic, partition, key, payload);
        peer = peer->next;
    }
    pthread_mutex_unlock(&g_peers_mu);
}

static void *peer_connect_thread(void *arg) {
    PeerBroker *peer = (PeerBroker*)arg;
    
    while (1) {
        if (!peer->connected) {
            int fd = connect_to_host(peer->host, peer->port);
            if (fd >= 0) {
                char hello[256];
                snprintf(hello, sizeof(hello), "CLUSTER_HELLO %s %d\n", 
                         g_broker_id, g_broker_port);
                if (akl_send_line(fd, hello) == 0) {
                    char resp[256];
                    if (akl_read_line(fd, resp, sizeof(resp)) > 0 &&
                        strncmp(resp, "CLUSTER_OK", 10) == 0) {
                        peer->fd = fd;
                        peer->connected = true;
                        printf("[CLUSTER] Connected to peer %s:%d\n", 
                               peer->host, peer->port);
                    } else {
                        close(fd);
                    }
                } else {
                    close(fd);
                }
            }
        }
        sleep(5); // Retry every 5 seconds
    }
    return NULL;
}

static void add_peer_broker(const char *host, int port) {
    PeerBroker *peer = (PeerBroker*)calloc(1, sizeof(PeerBroker));
    if (!peer) return;
    
    snprintf(peer->host, sizeof(peer->host), "%s", host);
    peer->port = port;
    peer->connected = false;
    peer->fd = -1;
    
    pthread_mutex_lock(&g_peers_mu);
    peer->next = g_peers;
    g_peers = peer;
    pthread_mutex_unlock(&g_peers_mu);
    
    pthread_t t;
    pthread_create(&t, NULL, peer_connect_thread, peer);
    pthread_detach(t);
}

// ============================================================================
// MESSAGE BROADCAST & PERSISTENCE
// ============================================================================

static void broadcast_msg(int64_t id, int64_t ts_ms, const char *topic, 
                          int partition, const char *payload) {
    char out[AKL_MAX_LINE];
    snprintf(out, sizeof(out), "MSG %lld %lld %s %d %s\n",
             (long long)id, (long long)ts_ms, topic, partition, payload);

    pthread_mutex_lock(&g_subs_mu);
    Subscriber *cur = g_subs;
    while (cur) {
        if (akl_topic_match(cur->filter, topic)) {
            if (akl_send_line(cur->fd, out) == 0) {
                if (!cur->clean_session) {
                    cur->last_id = id;
                    save_session_last_id(cur->client_id, cur->last_id);
                }
            } else {
                int badfd = cur->fd;
                pthread_mutex_unlock(&g_subs_mu);
                subs_remove_fd(badfd);
                pthread_mutex_lock(&g_subs_mu);
                cur = g_subs;
                continue;
            }
        }
        cur = cur->next;
    }
    pthread_mutex_unlock(&g_subs_mu);
}

static int append_log(int64_t id, int64_t ts_ms, const char *topic, 
                      int partition, const char *key, const char *payload) {
    FILE *f = fopen(LOG_PATH, "a");
    if (!f) return -1;
    fprintf(f, "%lld|%lld|%s|%d|%s|%s\n", 
            (long long)id, (long long)ts_ms, topic, partition,
            (key && key[0]) ? key : "-", payload);
    fclose(f);
    return 0;
}

static void send_history(int fd, const char *filter, int64_t after_id) {
    FILE *f = fopen(LOG_PATH, "r");
    if (!f) {
        akl_send_line(fd, "ENDHIST\n");
        return;
    }

    int64_t cutoff_ms = now_ms() - (int64_t)g_retention_sec * 1000LL;

    char line[AKL_MAX_LINE];
    while (fgets(line, sizeof(line), f)) {
        // Format: id|ts|topic|partition|key|payload
        char *p1 = strchr(line, '|');
        if (!p1) continue;
        *p1 = '\0';
        int64_t id = atoll(line);
        *p1 = '|';

        if (id <= after_id) continue;

        char *p2 = strchr(p1 + 1, '|');
        if (!p2) continue;
        *p2 = '\0';
        int64_t ts = atoll(p1 + 1);
        *p2 = '|';

        if (ts < cutoff_ms) continue;

        char *p3 = strchr(p2 + 1, '|');
        if (!p3) continue;
        *p3 = '\0';
        char *topic = p2 + 1;
        
        char *p4 = strchr(p3 + 1, '|');
        if (!p4) { *p3 = '|'; continue; }
        *p4 = '\0';
        int partition = atoi(p3 + 1);
        
        char *p5 = strchr(p4 + 1, '|');
        if (!p5) { *p4 = '|'; *p3 = '|'; continue; }
        *p5 = '\0';
        // key is p4+1 (we don't need it for output)
        
        char *payload = p5 + 1;
        payload[strcspn(payload, "\r\n")] = '\0';

        if (akl_topic_match(filter, topic)) {
            char out[AKL_MAX_LINE];
            snprintf(out, sizeof(out), "MSG %lld %lld %s %d %s\n",
                     (long long)id, (long long)ts, topic, partition, payload);
            if (akl_send_line(fd, out) != 0) break;
        }

        *p5 = '|'; *p4 = '|'; *p3 = '|'; *p2 = '|'; *p1 = '|';
    }
    fclose(f);
    akl_send_line(fd, "ENDHIST\n");
}

// ============================================================================
// RETENTION THREAD
// ============================================================================

static void *retention_thread(void *arg) {
    (void)arg;
    while (1) {
        sleep(10);

        int64_t cutoff_ms = now_ms() - (int64_t)g_retention_sec * 1000LL;

        FILE *in = fopen(LOG_PATH, "r");
        if (!in) continue;

        FILE *out = fopen("data/broker.tmp", "w");
        if (!out) { fclose(in); continue; }

        char line[AKL_MAX_LINE];
        while (fgets(line, sizeof(line), in)) {
            char *p1 = strchr(line, '|');
            if (!p1) continue;
            char *p2 = strchr(p1 + 1, '|');
            if (!p2) continue;
            *p2 = '\0';
            int64_t ts = atoll(p1 + 1);
            *p2 = '|';

            if (ts >= cutoff_ms) fputs(line, out);
        }

        fclose(in);
        fclose(out);

        rename("data/broker.tmp", LOG_PATH);
    }
    return NULL;
}

// ============================================================================
// CLIENT HANDLER THREAD
// ============================================================================

static void parse_pub_command(const char *input, char *topic, char *key, char *payload) {
    // Format: PUB <topic> [:<key>] <payload>
    // Examples:
    //   PUB docker/p1/mem :mykey 12345
    //   PUB docker/p1/mem 12345
    
    topic[0] = '\0';
    key[0] = '\0';
    payload[0] = '\0';
    
    const char *p = input + 4; // skip "PUB "
    while (*p == ' ') p++;
    
    // Read topic
    size_t i = 0;
    while (*p && *p != ' ' && i < AKL_MAX_TOPIC - 1) {
        topic[i++] = *p++;
    }
    topic[i] = '\0';
    
    while (*p == ' ') p++;
    
    // Check for key (starts with ':')
    if (*p == ':') {
        p++; // skip ':'
        i = 0;
        while (*p && *p != ' ' && i < AKL_MAX_KEY - 1) {
            key[i++] = *p++;
        }
        key[i] = '\0';
        while (*p == ' ') p++;
    }
    
    // Rest is payload
    snprintf(payload, AKL_MAX_PAYLOAD, "%s", p);
}

static void *client_thread(void *arg) {
    int fd = *(int*)arg;
    free(arg);

    char line[AKL_MAX_LINE];
    char client_id[AKL_MAX_ID] = {0};
    char client_type[32] = {0};
    int clean = 1;

    // Expect HELLO or CLUSTER_HELLO first
    int r = akl_read_line(fd, line, sizeof(line));
    if (r <= 0) { close(fd); return NULL; }

    // Handle cluster connection
    if (strncmp(line, "CLUSTER_HELLO ", 14) == 0) {
        char peer_id[AKL_MAX_ID];
        int peer_port;
        if (sscanf(line, "CLUSTER_HELLO %127s %d", peer_id, &peer_port) == 2) {
            printf("[CLUSTER] Peer broker connected: %s\n", peer_id);
            akl_send_line(fd, "CLUSTER_OK\n");
            
            // Handle cluster sync messages
            while (1) {
                r = akl_read_line(fd, line, sizeof(line));
                if (r <= 0) break;
                
                if (strncmp(line, "CLUSTER_SYNC ", 13) == 0) {
                    int64_t id, ts;
                    char topic[AKL_MAX_TOPIC], key[AKL_MAX_KEY], payload[AKL_MAX_PAYLOAD];
                    int partition;
                    if (sscanf(line, "CLUSTER_SYNC %lld %lld %255s %d %63s %511[^\n]",
                               (long long*)&id, (long long*)&ts, topic, &partition, 
                               key, payload) >= 5) {
                        // Don't re-persist or re-sync, just broadcast to local subscribers
                        broadcast_msg(id, ts, topic, partition, payload);
                    }
                }
            }
        }
        close(fd);
        return NULL;
    }

    if (sscanf(line, "HELLO %127s %31s %d", client_id, client_type, &clean) != 3) {
        akl_send_line(fd, "ERR expected HELLO\n");
        close(fd);
        return NULL;
    }
    if (strcmp(client_type, "PRODUCER") != 0 && strcmp(client_type, "CONSUMER") != 0) {
        akl_send_line(fd, "ERR type must be PRODUCER or CONSUMER\n");
        close(fd);
        return NULL;
    }
    
    printf("[%s] %s connected (cleanSession=%d)\n", client_type, client_id, clean);
    akl_send_line(fd, "OK\n");

    if (strcmp(client_type, "CONSUMER") == 0) {
        // Expect SUB
        r = akl_read_line(fd, line, sizeof(line));
        if (r <= 0) { close(fd); return NULL; }

        char filter[AKL_MAX_TOPIC] = {0};
        if (sscanf(line, "SUB %255s", filter) != 1) {
            akl_send_line(fd, "ERR expected SUB\n");
            close(fd);
            return NULL;
        }

        Subscriber *s = (Subscriber*)calloc(1, sizeof(Subscriber));
        if (!s) { close(fd); return NULL; }
        s->fd = fd;
        snprintf(s->client_id, sizeof(s->client_id), "%s", client_id);
        snprintf(s->filter, sizeof(s->filter), "%s", filter);
        s->clean_session = (clean != 0);
        s->last_id = (!s->clean_session) ? load_session_last_id(s->client_id) : 0;

        printf("[CONSUMER] %s subscribed to: %s (persistent=%s, last_id=%lld)\n",
               client_id, filter, s->clean_session ? "no" : "yes", (long long)s->last_id);

        // Send history first (after last_id if persistent)
        send_history(fd, s->filter, s->last_id);

        subs_add(s);

        // Keep-alive loop
        while (1) {
            r = akl_read_line(fd, line, sizeof(line));
            if (r <= 0) break;
            if (strcmp(line, "PING") == 0) {
                akl_send_line(fd, "OK\n");
            } else if (strncmp(line, "SUB ", 4) == 0) {
                char nf[AKL_MAX_TOPIC] = {0};
                if (sscanf(line, "SUB %255s", nf) == 1) {
                    pthread_mutex_lock(&g_subs_mu);
                    snprintf(s->filter, sizeof(s->filter), "%s", nf);
                    pthread_mutex_unlock(&g_subs_mu);
                    printf("[CONSUMER] %s re-subscribed to: %s\n", client_id, nf);
                    send_history(fd, s->filter, s->last_id);
                }
            } else {
                akl_send_line(fd, "ERR unknown command\n");
            }
        }

        subs_remove_fd(fd);
        printf("[CONSUMER] %s disconnected\n", client_id);
        return NULL;
    }

    // PRODUCER loop
    while (1) {
        r = akl_read_line(fd, line, sizeof(line));
        if (r <= 0) break;

        if (strncmp(line, "PUB ", 4) == 0) {
            char topic[AKL_MAX_TOPIC] = {0};
            char key[AKL_MAX_KEY] = {0};
            char payload[AKL_MAX_PAYLOAD] = {0};

            parse_pub_command(line, topic, key, payload);
            
            if (topic[0] == '\0' || payload[0] == '\0') {
                akl_send_line(fd, "ERR malformed PUB\n");
                continue;
            }

            // Determine partition
            int partition = select_partition(topic, key);

            int64_t ts = now_ms();
            int64_t id = __sync_fetch_and_add(&g_next_id, 1);

            if (append_log(id, ts, topic, partition, key, payload) == 0) {
                broadcast_msg(id, ts, topic, partition, payload);
                sync_to_all_peers(id, ts, topic, partition, key, payload);
                akl_send_line(fd, "OK\n");
            } else {
                akl_send_line(fd, "ERR persist\n");
            }
        } else if (strcmp(line, "PING") == 0) {
            akl_send_line(fd, "OK\n");
        } else {
            akl_send_line(fd, "ERR unknown command\n");
        }
    }

    close(fd);
    printf("[PRODUCER] %s disconnected\n", client_id);
    return NULL;
}

// ============================================================================
// MAIN
// ============================================================================

int main(int argc, char **argv) {
    int port = 1883;
    if (argc >= 2) port = atoi(argv[1]);
    g_broker_port = port;

    // Environment configuration
    const char *ret = getenv("RETENTION_SEC");
    if (ret) g_retention_sec = atoi(ret);
    if (g_retention_sec <= 0) g_retention_sec = 300;

    const char *parts = getenv("DEFAULT_PARTITIONS");
    if (parts) g_default_partitions = atoi(parts);
    if (g_default_partitions <= 0) g_default_partitions = 2;

    const char *bid = getenv("BROKER_ID");
    if (bid) snprintf(g_broker_id, sizeof(g_broker_id), "%s", bid);

    // Peer broker configuration (comma-separated: host1:port1,host2:port2)
    const char *peers = getenv("PEER_BROKERS");
    if (peers && peers[0]) {
        char peers_copy[1024];
        snprintf(peers_copy, sizeof(peers_copy), "%s", peers);
        char *saveptr = NULL;
        char *token = strtok_r(peers_copy, ",", &saveptr);
        while (token) {
            char host[256];
            int pport;
            if (sscanf(token, "%255[^:]:%d", host, &pport) == 2) {
                add_peer_broker(host, pport);
                printf("[CLUSTER] Will connect to peer: %s:%d\n", host, pport);
            }
            token = strtok_r(NULL, ",", &saveptr);
        }
    }

    ensure_dirs();
    int64_t last = read_last_id_from_log();
    g_next_id = last + 1;

    pthread_t rt;
    pthread_create(&rt, NULL, retention_thread, NULL);
    pthread_detach(rt);

    int s = socket(AF_INET, SOCK_STREAM, 0);
    if (s < 0) die("socket");

    int opt = 1;
    setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    addr.sin_addr.s_addr = INADDR_ANY;

    if (bind(s, (struct sockaddr*)&addr, sizeof(addr)) < 0) die("bind");
    if (listen(s, 64) < 0) die("listen");

    printf("======================================================\n");
    printf("  AKLight Broker v2.0\n");
    printf("======================================================\n");
    printf("  Broker ID:      %s\n", g_broker_id);
    printf("  Port:           %d\n", port);
    printf("  Retention:      %d seconds\n", g_retention_sec);
    printf("  Partitions:     %d (default per topic)\n", g_default_partitions);
    printf("======================================================\n");

    while (1) {
        struct sockaddr_in caddr;
        socklen_t clen = sizeof(caddr);
        int c = accept(s, (struct sockaddr*)&caddr, &clen);
        if (c < 0) {
            if (errno == EINTR) continue;
            perror("accept");
            continue;
        }

        int *fdp = (int*)malloc(sizeof(int));
        *fdp = c;

        pthread_t t;
        pthread_create(&t, NULL, client_thread, fdp);
        pthread_detach(t);
    }

    close(s);
    return 0;
}
