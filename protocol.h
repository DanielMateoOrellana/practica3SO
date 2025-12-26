#ifndef AKLIGHT_PROTOCOL_H
#define AKLIGHT_PROTOCOL_H

/*
================================================================================
                        AKLight Protocol v2.0
================================================================================

Text protocol (one command per line, UTF-8 compatible):

================================================================================
CLIENT -> BROKER COMMANDS:
================================================================================

1. HELLO <clientId> <PRODUCER|CONSUMER> <cleanSession:0|1>
   - Handshake to identify client type and session preference
   - cleanSession=0: persistent (resume from last message)
   - cleanSession=1: non-persistent (start fresh)

2. SUB <topicFilter>
   - Subscribe to a topic (consumers only)
   - Supports multi-level wildcard '#'

3. PUB <topic> [key] <payload>
   - Publish a message to a topic
   - key (optional): determines partition; if omitted, round-robin is used
   - Format: PUB topic :key payload  (key prefixed with ':')
   -     or: PUB topic payload       (no key, round-robin)

4. PING
   - Keep-alive heartbeat

================================================================================
BROKER -> CLIENT RESPONSES:
================================================================================

1. OK
   - Command succeeded

2. ERR <reason>
   - Command failed with reason

3. MSG <id> <ts_ms> <topic> <partition> <payload>
   - Message delivery to subscriber
   - id: unique message identifier
   - ts_ms: timestamp in milliseconds
   - topic: full topic path
   - partition: partition number (0-N)
   - payload: message content

4. ENDHIST
   - End of historical messages marker

================================================================================
CLUSTER PROTOCOL (BROKER <-> BROKER):
================================================================================

1. CLUSTER_HELLO <brokerId> <port>
   - Broker announces itself to the cluster

2. CLUSTER_SYNC <id> <ts_ms> <topic> <partition> <key> <payload>
   - Synchronize message to peer broker

3. CLUSTER_OK
   - Cluster command acknowledged

================================================================================
TOPIC FORMAT:
================================================================================

- Topics support N levels separated by '/'
- Example: docker/producer1/memory/bytes (4 levels)
- Example: sistema/monitoreo/cpu/uso (4 levels)

================================================================================
WILDCARD SUBSCRIPTIONS:
================================================================================

- '#' matches all remaining levels
- Examples:
    docker/#           -> matches docker/p1/memory, docker/p2/disk, etc.
    docker/p1/#        -> matches docker/p1/anything/...
    #                  -> matches everything

================================================================================
PARTITIONING:
================================================================================

- Each topic can have 1-N partitions (default: 2)
- Partition selection:
    - With key:    partition = hash(key) % num_partitions
    - Without key: partition = round_robin_counter++ % num_partitions
- Messages in same partition are ordered

================================================================================
*/

#endif
