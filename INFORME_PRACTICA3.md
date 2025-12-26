# INFORME DE PRÁCTICA 3
## Sistema de Monitoreo de Contenedores - AKLight

---

**Materia:** Sistemas Operativos  
**Institución:** Escuela Superior Politécnica del Litoral (ESPOL)  
**Fecha:** 26 de Diciembre de 2025  

**Integrantes:**
- [Nombre del estudiante 1]
- [Nombre del estudiante 2]
- [Nombre del estudiante 3]

---

## TABLA DE CONTENIDOS

1. [Introducción](#1-introducción)
2. [Objetivos](#2-objetivos)
3. [Diagrama de la Solución](#3-diagrama-de-la-solución)
4. [Arquitectura del Sistema](#4-arquitectura-del-sistema)
5. [Implementación](#5-implementación)
   - 5.1 Broker
   - 5.2 Productor
   - 5.3 Consumidor
   - 5.4 Sistema de Tópicos
   - 5.5 Particiones
   - 5.6 Clúster
6. [Despliegue con Docker](#6-despliegue-con-docker)
7. [Pruebas y Resultados](#7-pruebas-y-resultados)
8. [Conclusiones](#8-conclusiones)

---

## 1. INTRODUCCIÓN

El presente informe documenta el desarrollo de **AKLight**, una versión ligera del sistema Apache Kafka diseñada para el monitoreo de contenedores Docker en tiempo real. El sistema implementa un modelo de mensajería publish/subscribe (pub/sub) que permite recolectar métricas de diferentes contenedores y distribuirlas a consumidores interesados.

La solución está desarrollada en lenguaje **C** para máximo rendimiento y mínimo consumo de recursos, cumpliendo con el concepto de "ligero" que caracteriza al proyecto. El despliegue se realiza mediante **Docker Compose** para facilitar la orquestación de los múltiples componentes del sistema.

---

## 2. OBJETIVOS

### Objetivo General
Desarrollar y desplegar una solución de monitoreo de contenedores Docker utilizando un sistema de mensajería tipo Kafka simplificado.

### Objetivos Específicos
- Implementar un broker que gestione mensajes con persistencia y retención configurable
- Desarrollar productores que envíen métricas del contenedor (CPU, memoria, disco)
- Crear consumidores que reciban mensajes mediante suscripción a tópicos
- Implementar tópicos de N niveles con soporte para wildcards
- Configurar particiones y distribución de mensajes
- Desplegar un clúster de 2 brokers con sincronización
- Manejar sesiones persistentes y no persistentes

---

## 3. DIAGRAMA DE LA SOLUCIÓN

### 3.1 Diagrama de Arquitectura General

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           SISTEMA AKLIGHT                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│    ┌──────────────────┐              ┌──────────────────┐                   │
│    │   PRODUCER 1     │              │   PRODUCER 2     │                   │
│    │   (Container)    │              │   (Container)    │                   │
│    │                  │              │                  │                   │
│    │  • Memoria       │              │  • Memoria       │                   │
│    │  • Disco         │              │  • Disco         │                   │
│    │  • CPU           │              │  • CPU           │                   │
│    │  • Load Avg      │              │  • Load Avg      │                   │
│    │  • Uptime        │              │  • Uptime        │                   │
│    └────────┬─────────┘              └────────┬─────────┘                   │
│             │                                  │                             │
│             │ PUB docker/p1/...               │ PUB docker/p2/...           │
│             │ (con clave)                      │ (round-robin)               │
│             ▼                                  ▼                             │
│    ┌────────────────────────────────────────────────────────────────┐       │
│    │                    BROKER CLUSTER                               │       │
│    │  ┌─────────────────────┐     ┌─────────────────────┐           │       │
│    │  │     BROKER 1        │◄───►│     BROKER 2        │           │       │
│    │  │     :1883           │SYNC │     :1884           │           │       │
│    │  │                     │     │                     │           │       │
│    │  │  ┌───────────────┐  │     │  ┌───────────────┐  │           │       │
│    │  │  │ Partición 0   │  │     │  │ Partición 0   │  │           │       │
│    │  │  ├───────────────┤  │     │  ├───────────────┤  │           │       │
│    │  │  │ Partición 1   │  │     │  │ Partición 1   │  │           │       │
│    │  │  └───────────────┘  │     │  └───────────────┘  │           │       │
│    │  │                     │     │                     │           │       │
│    │  │  📁 broker.log     │     │  📁 broker.log     │           │       │
│    │  │  (Persistencia)    │     │  (Persistencia)    │           │       │
│    │  └─────────────────────┘     └─────────────────────┘           │       │
│    └────────────────────────────────────────────────────────────────┘       │
│                              │                                               │
│                              │ MSG (broadcast)                               │
│                              ▼                                               │
│                   ┌──────────────────────┐                                  │
│                   │     CONSUMER         │                                  │
│                   │     (Container)      │                                  │
│                   │                      │                                  │
│                   │  SUB: docker/#       │                                  │
│                   │  Session: Persistent │                                  │
│                   │                      │                                  │
│                   │  Recibe métricas de  │                                  │
│                   │  TODOS los producers │                                  │
│                   └──────────────────────┘                                  │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 3.2 Diagrama de Flujo de Mensajes

```
┌──────────────┐                                           ┌──────────────┐
│  PRODUCER    │                                           │  CONSUMER    │
└──────┬───────┘                                           └──────▲───────┘
       │                                                          │
       │ 1. PUB docker/p1/memory/bytes :key 123456               │
       ▼                                                          │
┌──────────────────────────────────────────────────────────────────┐
│                           BROKER                                 │
│                                                                  │
│  2. Selección de Partición:                                     │
│     ┌─────────────────────────────────────────────────┐         │
│     │ if (key exists):                                │         │
│     │     partition = hash(key) % num_partitions     │         │
│     │ else:                                           │         │
│     │     partition = round_robin++ % num_partitions │         │
│     └─────────────────────────────────────────────────┘         │
│                          │                                       │
│                          ▼                                       │
│  3. Persistencia:                                               │
│     ┌─────────────────────────────────────────────────┐         │
│     │ broker.log:                                     │         │
│     │ id|timestamp|topic|partition|key|payload        │         │
│     │ 1|1703567890123|docker/p1/mem|0|key|123456     │         │
│     └─────────────────────────────────────────────────┘         │
│                          │                                       │
│                          ▼                                       │
│  4. Broadcast a Suscriptores:                                   │
│     ┌─────────────────────────────────────────────────┐         │
│     │ for each subscriber:                            │         │
│     │     if topic_match(sub.filter, msg.topic):     │         │
│     │         send(MSG id ts topic partition payload) │─────────┼──► 5. MSG
│     └─────────────────────────────────────────────────┘         │
│                          │                                       │
│                          ▼                                       │
│  6. Sincronización Clúster:                                     │
│     ┌─────────────────────────────────────────────────┐         │
│     │ CLUSTER_SYNC id ts topic partition key payload  │         │
│     │         ───────────────────►  BROKER 2          │         │
│     └─────────────────────────────────────────────────┘         │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘
```

### 3.3 Diagrama de Componentes Docker

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        DOCKER COMPOSE                                        │
│                                                                              │
│   ┌─────────────────────────────────────────────────────────────────────┐   │
│   │                    Network: aklight_net (172.28.0.0/16)             │   │
│   │                                                                      │   │
│   │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│   │  │  broker1    │  │  broker2    │  │  producer1  │  │  producer2  │ │   │
│   │  │  :1883      │  │  :1884      │  │             │  │             │ │   │
│   │  │             │  │             │  │             │  │             │ │   │
│   │  │ Volume:     │  │ Volume:     │  │ Env:        │  │ Env:        │ │   │
│   │  │ broker1_data│  │ broker2_data│  │ USE_KEY=1   │  │ USE_KEY=0   │ │   │
│   │  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘ │   │
│   │         │                │                │                │        │   │
│   │         └────────────────┴────────────────┴────────────────┘        │   │
│   │                                   │                                  │   │
│   │                          ┌────────┴────────┐                        │   │
│   │                          │    consumer     │                        │   │
│   │                          │                 │                        │   │
│   │                          │ TOPIC: docker/# │                        │   │
│   │                          │ SESSION: persist│                        │   │
│   │                          └─────────────────┘                        │   │
│   └─────────────────────────────────────────────────────────────────────┘   │
│                                                                              │
│   Puertos Expuestos:                                                        │
│   • 1883 → broker1                                                          │
│   • 1884 → broker2                                                          │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 4. ARQUITECTURA DEL SISTEMA

### 4.1 Protocolo de Comunicación

El sistema utiliza un protocolo de texto plano sobre TCP para máxima simplicidad y facilidad de depuración.

**Comandos Cliente → Broker:**

| Comando | Formato | Descripción |
|---------|---------|-------------|
| HELLO | `HELLO <clientId> <PRODUCER\|CONSUMER> <cleanSession>` | Handshake inicial |
| PUB | `PUB <topic> [:<key>] <payload>` | Publicar mensaje |
| SUB | `SUB <topicFilter>` | Suscribirse a tópico |
| PING | `PING` | Keep-alive |

**Respuestas Broker → Cliente:**

| Respuesta | Formato | Descripción |
|-----------|---------|-------------|
| OK | `OK` | Comando exitoso |
| ERR | `ERR <reason>` | Error con razón |
| MSG | `MSG <id> <ts> <topic> <partition> <payload>` | Mensaje entrante |
| ENDHIST | `ENDHIST` | Fin de histórico |

**[CAPTURA 1: Insertar captura del archivo protocol.h mostrando la documentación del protocolo]**

---

### 4.2 Estructura de Archivos

```
PRACTICA 3 OPERATIVOS/
├── broker.c              # Servidor broker principal
├── producer.c            # Cliente productor de métricas
├── consumer.c            # Cliente consumidor
├── common.h              # Definiciones comunes
├── protocol.h            # Documentación del protocolo
├── utils.c               # Funciones de utilidad
├── utils.h               # Headers de utilidades
├── Makefile              # Compilación local
├── Dockerfile.broker     # Imagen Docker del broker
├── Dockerfile.producer   # Imagen Docker del productor
├── Dockerfile.consumer   # Imagen Docker del consumidor
├── docker-compose.yml    # Orquestación de contenedores
└── README.md             # Documentación
```

---

## 5. IMPLEMENTACIÓN

### 5.1 Broker

El broker es el componente central del sistema, responsable de:
- Recibir conexiones de productores y consumidores
- Persistir mensajes en disco
- Distribuir mensajes a suscriptores
- Sincronizar con otros brokers del clúster

**Estructuras de datos principales:**

```c
typedef struct Subscriber {
    int fd;                     // File descriptor del socket
    char client_id[AKL_MAX_ID]; // Identificador del cliente
    char filter[AKL_MAX_TOPIC]; // Filtro de suscripción
    bool clean_session;         // Tipo de sesión
    int64_t last_id;            // Último mensaje entregado
    struct Subscriber *next;    // Lista enlazada
} Subscriber;

typedef struct TopicPartition {
    char topic_prefix[AKL_MAX_TOPIC];
    int num_partitions;           // Número de particiones
    int round_robin_counter;      // Contador para round-robin
    struct TopicPartition *next;
} TopicPartition;
```

**Función de selección de partición:**

```c
static int select_partition(const char *topic_prefix, const char *key) {
    TopicPartition *tp = get_or_create_topic(topic_prefix);
    
    if (key && key[0] != '\0') {
        // Selección por clave (hash)
        partition = (int)(akl_hash(key) % (uint32_t)tp->num_partitions);
    } else {
        // Round-robin cuando no hay clave
        partition = tp->round_robin_counter % tp->num_partitions;
        tp->round_robin_counter++;
    }
    return partition;
}
```

**[CAPTURA 2: Insertar captura del código del broker mostrando la función select_partition()]**

**[CAPTURA 3: Insertar captura de los logs del broker mostrando conexiones de clientes]**

---

### 5.2 Productor

El productor recolecta métricas del sistema y las envía al broker. Se implementaron **7 métricas**:

| Métrica | Tópico | Fuente de Datos |
|---------|--------|-----------------|
| Memoria (bytes) | `docker/<id>/memory/bytes` | `/sys/fs/cgroup/memory.current` |
| Memoria (%) | `docker/<id>/memory/percent` | Calculado |
| Disco usado (%) | `docker/<id>/disk/used_percent` | `statvfs("/")` |
| Disco disponible | `docker/<id>/disk/available_bytes` | `statvfs("/")` |
| CPU (%) | `docker/<id>/cpu/percent` | `/proc/stat` |
| Uptime | `docker/<id>/system/uptime_sec` | `/proc/uptime` |
| Load Average | `docker/<id>/system/load_avg` | `/proc/loadavg` |

**Ejemplo de recolección de memoria:**

```c
static double read_container_memory_bytes(void) {
    // cgroup v2
    FILE *f = fopen("/sys/fs/cgroup/memory.current", "r");
    if (f) {
        double v = -1;
        if (fscanf(f, "%lf", &v) == 1) { fclose(f); return v; }
        fclose(f);
    }
    // Fallback a cgroup v1 o /proc/self/statm
    // ...
}
```

**[CAPTURA 4: Insertar captura del código del producer mostrando las funciones de métricas]**

**[CAPTURA 5: Insertar captura de los logs del producer mostrando el envío de métricas]**

---

### 5.3 Consumidor

El consumidor se suscribe a tópicos y recibe mensajes en tiempo real. Soporta:
- Suscripción con wildcards (`docker/#`)
- Sesiones persistentes (reanuda desde último mensaje)
- Sesiones no persistentes (inicia desde cero)

**Flujo de recepción:**

```c
// Recibir histórico y luego stream en vivo
while (g_running) {
    int r = akl_read_line(fd, line, sizeof(line));
    
    if (strcmp(line, "ENDHIST") == 0) {
        printf("---- END OF HISTORY ----\n");
        in_live_mode = true;
        continue;
    }
    
    if (strncmp(line, "MSG ", 4) == 0) {
        print_message(line);  // Mostrar mensaje
    }
}
```

**[CAPTURA 6: Insertar captura de los logs del consumer mostrando mensajes recibidos]**

---

### 5.4 Sistema de Tópicos

Los tópicos siguen una estructura jerárquica de N niveles separados por `/`:

```
docker/producer1/memory/bytes      → 4 niveles
docker/producer1/disk/used_percent → 4 niveles
docker/producer2/cpu/percent       → 4 niveles
```

**Wildcard Multi-nivel (#):**

El wildcard `#` permite suscribirse a todo un subárbol de tópicos:

```c
bool akl_topic_match(const char *filter, const char *topic) {
    // "#" coincide con todo
    if (strcmp(filter, "#") == 0) return true;
    
    // "docker/#" coincide con docker/producer1/memory/bytes
    const char *hash = strstr(filter, "/#");
    if (hash && hash[2] == '\0') {
        size_t prefix_len = (size_t)(hash - filter);
        // Verificar si el tópico comienza con el prefijo
        // ...
    }
    
    return strcmp(filter, topic) == 0;  // Coincidencia exacta
}
```

**Ejemplos de matching:**

| Filtro | Tópico | ¿Coincide? |
|--------|--------|------------|
| `docker/#` | `docker/producer1/memory/bytes` | ✅ Sí |
| `docker/producer1/#` | `docker/producer1/cpu/percent` | ✅ Sí |
| `docker/producer1/#` | `docker/producer2/memory/bytes` | ❌ No |
| `#` | cualquier tópico | ✅ Sí |

**[CAPTURA 7: Insertar captura del archivo utils.c mostrando la función akl_topic_match()]**

---

### 5.5 Particiones

Cada tópico se divide en particiones para distribuir la carga:

**Configuración:** `DEFAULT_PARTITIONS=2`

**Métodos de asignación:**

1. **Por clave (hash):** Mensajes con la misma clave van a la misma partición
   ```
   PUB docker/p1/memory/bytes :producer1 123456
   partition = hash("producer1") % 2 = 0
   ```

2. **Round-robin:** Sin clave, distribución cíclica
   ```
   Mensaje 1 → Partición 0
   Mensaje 2 → Partición 1
   Mensaje 3 → Partición 0
   ...
   ```

**[CAPTURA 8: Insertar captura mostrando mensajes con diferentes particiones (P0, P1)]**

---

### 5.6 Clúster

El clúster consiste en 2 brokers que se sincronizan mutuamente:

**Configuración:**
```yaml
broker1:
  environment:
    - PEER_BROKERS=broker2:1884
    
broker2:
  environment:
    - PEER_BROKERS=broker1:1883
```

**Protocolo de sincronización:**

```
CLUSTER_HELLO <brokerId> <port>     # Handshake
CLUSTER_SYNC <id> <ts> <topic> <partition> <key> <payload>  # Sync mensaje
CLUSTER_OK                           # Confirmación
```

**[CAPTURA 9: Insertar captura de los logs mostrando "[CLUSTER] Connected to peer"]**

---

## 6. DESPLIEGUE CON DOCKER

### 6.1 Dockerfiles

**Dockerfile.broker:**
```dockerfile
FROM alpine:3.20 AS build
RUN apk add --no-cache build-base
WORKDIR /src
COPY . .
RUN make broker

FROM alpine:3.20
WORKDIR /app
RUN apk add --no-cache netcat-openbsd
COPY --from=build /src/broker /app/broker
EXPOSE 1883
CMD ["/app/broker", "1883"]
```

### 6.2 Docker Compose

El archivo `docker-compose.yml` define los 5 contenedores:

```yaml
services:
  broker1:
    build:
      context: .
      dockerfile: Dockerfile.broker
    ports:
      - "1883:1883"
    environment:
      - BROKER_ID=broker1
      - PEER_BROKERS=broker2:1884
      
  broker2:
    # Similar a broker1, puerto 1884
    
  producer1:
    environment:
      - BROKER_HOST=broker1
      - USE_PARTITION_KEY=1  # Usa clave
      
  producer2:
    environment:
      - BROKER_HOST=broker2
      - USE_PARTITION_KEY=0  # Round-robin
      
  consumer:
    environment:
      - TOPIC_FILTER=docker/#
      - CLEAN_SESSION=0  # Sesión persistente
```

**[CAPTURA 10: Insertar captura del docker-compose.yml completo]**

### 6.3 Comandos de Despliegue

```bash
# Construir e iniciar todos los contenedores
docker compose up --build

# Ver estado de los contenedores
docker ps

# Ver logs de un servicio específico
docker compose logs -f consumer

# Detener todos los contenedores
docker compose down
```

**[CAPTURA 11: Insertar captura del comando "docker compose up --build" en ejecución]**

**[CAPTURA 12: Insertar captura del comando "docker ps" mostrando los 5 contenedores activos]**

---

## 7. PRUEBAS Y RESULTADOS

### 7.1 Verificación de Contenedores

Al ejecutar `docker ps`:

| NAMES | STATUS | PORTS |
|-------|--------|-------|
| aklight-broker1 | Up X minutes (healthy) | 0.0.0.0:1883→1883/tcp |
| aklight-broker2 | Up X minutes (healthy) | 0.0.0.0:1884→1884/tcp |
| aklight-producer1 | Up X minutes | |
| aklight-producer2 | Up X minutes | |
| aklight-consumer | Up X minutes | |

**[CAPTURA 13: Insertar captura de "docker ps" con todos los contenedores corriendo]**

### 7.2 Recepción de Mensajes

El consumidor recibe mensajes de ambos productores en tiempo real:

```
[04:20:50] #658 P0 | docker/producer1/system/load_avg = 0.08
[04:20:51] #659 P0 | docker/producer2/system/load_avg = 0.07
[04:20:52] #660 P1 | docker/producer1/memory/bytes = 2867200
[04:20:53] #661 P0 | docker/producer2/disk/used_percent = 45.23
```

**Observe:**
- `#658`: ID único del mensaje
- `P0`/`P1`: Número de partición (0 o 1)
- `docker/producer1/...`: Tópico de 4 niveles
- Valor numérico de la métrica

**[CAPTURA 14: Insertar captura de los logs del consumer mostrando mensajes de ambos producers]**

### 7.3 Verificación de Persistencia

Los mensajes se almacenan en `data/broker.log`:

```
1|1703567890123|docker/producer1/memory/bytes|0|producer1|2867200
2|1703567890234|docker/producer1/disk/used_percent|0|producer1|45.23
3|1703567891123|docker/producer2/memory/bytes|1|-|3145728
```

Formato: `id|timestamp|topic|partition|key|payload`

**[CAPTURA 15: Insertar captura del contenido del archivo broker.log]**

### 7.4 Verificación de Sesiones Persistentes

Al reiniciar el consumidor con `CLEAN_SESSION=0`:
1. Se reconecta al broker
2. El broker envía el historial desde el último mensaje recibido
3. Se muestra "END OF HISTORY" 
4. Continúa recibiendo mensajes en vivo

**[CAPTURA 16: Insertar captura mostrando el historial al reconectar]**

### 7.5 Tabla de Cumplimiento

| Requisito | Estado | Evidencia |
|-----------|--------|-----------|
| 5 contenedores Docker | ✅ | 2 brokers + 2 producers + 1 consumer |
| Clúster de 2 brokers | ✅ | broker1:1883 y broker2:1884 sincronizados |
| Tópicos N niveles | ✅ | `docker/producer1/memory/bytes` (4 niveles) |
| Wildcard # | ✅ | Suscripción a `docker/#` |
| Particiones | ✅ | 2 particiones con hash/round-robin |
| Clave para partición | ✅ | producer1 usa clave |
| Round-robin | ✅ | producer2 sin clave |
| Sesión persistente | ✅ | `CLEAN_SESSION=0` |
| Sesión no persistente | ✅ | `CLEAN_SESSION=1` configurable |
| Mínimo 2 métricas | ✅ | 7 métricas implementadas |
| Persistencia | ✅ | broker.log con retención |

---

## 8. CONCLUSIONES

### 8.1 Logros Alcanzados

1. **Sistema Funcional:** Se desarrolló un sistema de mensajería pub/sub completamente funcional inspirado en Apache Kafka.

2. **Alta Modularidad:** La arquitectura permite agregar fácilmente nuevos brokers, productores o consumidores.

3. **Eficiencia:** El uso de C garantiza bajo consumo de recursos, ideal para monitoreo de contenedores.

4. **Escalabilidad:** El sistema de particiones y clúster permite distribuir la carga.

5. **Persistencia:** Los mensajes sobreviven reinicios del broker gracias al almacenamiento en disco.

### 8.2 Lecciones Aprendidas

- La importancia de un protocolo simple y bien documentado
- Manejo de concurrencia con pthreads en C
- Orquestación de múltiples servicios con Docker Compose
- Diseño de sistemas distribuidos con sincronización

### 8.3 Trabajo Futuro

- Implementar replicación completa entre brokers
- Agregar autenticación y cifrado TLS
- Desarrollar una interfaz web de monitoreo
- Implementar compresión de mensajes

---

## ANEXOS

### Anexo A: Código Fuente

El código fuente completo está disponible en los siguientes archivos:
- `broker.c` (~600 líneas)
- `producer.c` (~280 líneas)
- `consumer.c` (~160 líneas)

### Anexo B: Comandos Útiles

```bash
# Iniciar sistema
docker compose up --build

# Ver todos los logs
docker compose logs -f

# Ver logs de un servicio
docker compose logs -f consumer

# Entrar a un contenedor
docker exec -it aklight-broker1 sh

# Ver mensajes persistidos
docker exec aklight-broker1 cat /app/data/broker.log

# Detener sistema
docker compose down

# Limpiar volúmenes
docker compose down -v
```

---

**FIN DEL INFORME**
