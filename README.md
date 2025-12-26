# AKLight v2.0 - Sistema de Monitoreo de Contenedores

**AKLight** es una implementación ligera inspirada en Apache Kafka para monitoreo de contenedores Docker en tiempo real.

## 📋 Descripción del Proyecto

Este proyecto implementa un sistema de mensajería pub/sub con las siguientes características:

| Componente | Descripción |
|------------|-------------|
| **Broker** | Servicio que gestiona mensajes con persistencia y retención configurable |
| **Productor** | Sistema que envía métricas del contenedor al broker |
| **Consumidor** | Sistema que recibe mensajes mediante suscripción a tópicos |
| **Tópicos** | Identificadores jerárquicos de N niveles para categorizar mensajes |
| **Particiones** | División de tópicos para distribución de carga |
| **Clúster** | Agrupación de brokers para alta disponibilidad |

## 🏗️ Arquitectura

```
┌─────────────┐     ┌─────────────┐
│  Producer 1 │     │  Producer 2 │
│  (metrics)  │     │  (metrics)  │
└──────┬──────┘     └──────┬──────┘
       │                   │
       ▼                   ▼
┌─────────────────────────────────────┐
│           BROKER CLUSTER            │
│  ┌──────────┐     ┌──────────┐     │
│  │ Broker 1 │◄───►│ Broker 2 │     │
│  │ :1883    │sync │ :1884    │     │
│  └──────────┘     └──────────┘     │
│       │                            │
│  ┌────┴────┐                       │
│  │Partitions│   (Persistence)      │
│  │ P0 | P1  │   broker.log         │
│  └─────────┘                       │
└──────────────────┬──────────────────┘
                   │
                   ▼
         ┌─────────────────┐
         │    Consumer     │
         │ (docker/#)      │
         └─────────────────┘
```

## 🐳 Despliegue con Docker

### Requisitos
- Docker 20.10+
- Docker Compose v2+

### Iniciar el sistema

```bash
docker compose up --build
```

Esto desplegará **5 contenedores**:
- `aklight-broker1` - Broker principal (puerto 1883)
- `aklight-broker2` - Broker secundario (puerto 1884)
- `aklight-producer1` - Productor con clave de partición
- `aklight-producer2` - Productor con round-robin
- `aklight-consumer` - Consumidor suscrito a `docker/#`

### Ver logs en tiempo real

```bash
# Todos los servicios
docker compose logs -f

# Solo el consumidor
docker compose logs -f consumer

# Solo los brokers
docker compose logs -f broker1 broker2
```

### Detener el sistema

```bash
docker compose down

# Con limpieza de volúmenes
docker compose down -v
```

## 📊 Métricas Recolectadas

Cada productor envía las siguientes métricas:

| Tópico | Descripción | Unidad |
|--------|-------------|--------|
| `docker/<id>/memory/bytes` | Uso de memoria | bytes |
| `docker/<id>/memory/percent` | % de memoria usada | % |
| `docker/<id>/disk/used_percent` | % de disco usado | % |
| `docker/<id>/disk/available_bytes` | Espacio disponible | bytes |
| `docker/<id>/cpu/percent` | Uso de CPU | % |
| `docker/<id>/system/uptime_sec` | Tiempo activo | segundos |
| `docker/<id>/system/load_avg` | Carga promedio (1min) | ratio |

## 📡 Protocolo de Comunicación

### Cliente → Broker

```
HELLO <clientId> <PRODUCER|CONSUMER> <cleanSession:0|1>
SUB <topicFilter>
PUB <topic> [:<key>] <payload>
PING
```

### Broker → Cliente

```
OK
ERR <reason>
MSG <id> <ts_ms> <topic> <partition> <payload>
ENDHIST
```

## 🔀 Tópicos y Wildcards

### Estructura de Tópicos (N niveles)

```
docker/producer1/memory/bytes      (4 niveles)
docker/producer1/disk/used_percent (4 niveles)
sistema/monitoreo/cpu/uso/percent  (5 niveles)
```

### Wildcard Multi-nivel (#)

```
docker/#                → coincide con todo bajo docker/
docker/producer1/#      → coincide con todo bajo docker/producer1/
#                       → coincide con todos los tópicos
```

## 📦 Particionamiento

### Selección por Clave
```
PUB docker/p1/mem :producer1 12345
# partition = hash("producer1") % num_partitions
```

### Round-Robin (sin clave)
```
PUB docker/p1/mem 12345
# partition = counter++ % num_partitions
```

## 💾 Sesiones

| Tipo | cleanSession | Comportamiento |
|------|--------------|----------------|
| Persistente | 0 | Reanuda desde el último mensaje recibido |
| No Persistente | 1 | Comienza desde el inicio (sin histórico personal) |

## ⚙️ Configuración

### Variables de Entorno del Broker

| Variable | Descripción | Default |
|----------|-------------|---------|
| `BROKER_ID` | Identificador único del broker | `broker1` |
| `RETENTION_SEC` | Tiempo de retención de mensajes | `300` |
| `DEFAULT_PARTITIONS` | Particiones por defecto por tópico | `2` |
| `PEER_BROKERS` | Brokers del clúster (host:port,...) | `""` |

### Variables de Entorno del Productor

| Variable | Descripción | Default |
|----------|-------------|---------|
| `BROKER_HOST` | Host del broker | `broker` |
| `BROKER_PORT` | Puerto del broker | `1883` |
| `CLIENT_ID` | ID del cliente | `producer1` |
| `INTERVAL_MS` | Intervalo de envío (ms) | `1000` |
| `USE_PARTITION_KEY` | Usar clave para partición | `0` |

### Variables de Entorno del Consumidor

| Variable | Descripción | Default |
|----------|-------------|---------|
| `BROKER_HOST` | Host del broker | `broker` |
| `BROKER_PORT` | Puerto del broker | `1883` |
| `CLIENT_ID` | ID del cliente | `consumer1` |
| `TOPIC_FILTER` | Filtro de suscripción | `docker/#` |
| `CLEAN_SESSION` | Sesión no persistente | `0` |

## 🔧 Compilar Localmente (sin Docker)

```bash
make

# Ejecutar broker
./broker 1883

# En otra terminal - productor
BROKER_HOST=127.0.0.1 CLIENT_ID=producer1 ./producer

# En otra terminal - consumidor
BROKER_HOST=127.0.0.1 TOPIC_FILTER=docker/# CLEAN_SESSION=0 ./consumer
```

## 📁 Estructura del Proyecto

```
├── broker.c              # Servidor broker con particiones y clúster
├── producer.c            # Cliente productor de métricas
├── consumer.c            # Cliente consumidor
├── common.h              # Definiciones y utilidades comunes
├── protocol.h            # Documentación del protocolo
├── utils.c               # Funciones de utilidad (red, matching)
├── utils.h               # Headers de utilidades
├── Makefile              # Compilación local
├── Dockerfile.broker     # Imagen Docker del broker
├── Dockerfile.producer   # Imagen Docker del productor
├── Dockerfile.consumer   # Imagen Docker del consumidor
├── docker-compose.yml    # Orquestación de contenedores
└── README.md             # Este archivo
```

## ✅ Requisitos Cumplidos

- [x] Broker con persistencia de mensajes
- [x] Tópicos de N niveles (`docker/producer1/memory/bytes`)
- [x] Wildcard multi-nivel (`docker/#`)
- [x] Particiones por tópico
- [x] Selección de partición por clave (hash)
- [x] Round-robin cuando no hay clave
- [x] Sesiones persistentes y no persistentes
- [x] Clúster de 2 brokers
- [x] 2 productores enviando métricas
- [x] 1 consumidor recibiendo mensajes
- [x] Mínimo 5 contenedores Docker
- [x] Mínimo 2 métricas por productor (7 implementadas)
- [x] Retención configurable

## 📝 Notas Técnicas

- Los mensajes se almacenan en `/app/data/broker.log` dentro de cada broker
- El formato del log es: `id|timestamp|topic|partition|key|payload`
- La sincronización entre brokers es asíncrona (eventual consistency)
- Los productores reintentan la conexión automáticamente

---

**Desarrollado para la Práctica 3 - Sistemas Operativos**  
*Escuela Superior Politécnica del Litoral (ESPOL)*
