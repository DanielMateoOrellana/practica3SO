# AKLight - Demo (PowerShell) + Guion (5 min)

Este README lo escribí como mi **chuleta** para grabar el video de la demo del proyecto AKLight. La idea es que yo solo siga estos pasos en **PowerShell** y vaya diciendo el guion mientras ejecuto los comandos.

---

## Demo paso a paso (comandos listos para copiar/pegar)

### Paso 1) Levantar el sistema
Levanto todo con build incluido:

```bash
"docker compose up -d --build"
```

---

### Paso 2) Verificar contenedores
Reviso que todo esté arriba:

```bash
"docker compose ps"
```

Aquí debo ver (Running):
- `aklight-broker1`
- `aklight-broker2`
- `aklight-producer1`
- `aklight-producer2`

---

### Paso 3) Abrir logs de brokers (2 terminales)
Abro 2 ventanas de PowerShell y dejo corriendo los logs.

**Terminal A (broker1):**
```bash
"docker logs -f aklight-broker1"
```

**Terminal B (broker2):**
```bash
"docker logs -f aklight-broker2"
```

Estas ventanas las dejo abiertas para luego evidenciar actividad de publicaciones y sincronización del clúster.

---

### Paso 4) Abrir logs de producers (2 terminales)
Abro 2 ventanas más (o reutilizo cuando ya tomé capturas).

**Terminal C (producer1):**
```bash
"docker logs -f aklight-producer1"
```

**Terminal D (producer2):**
```bash
"docker logs -f aklight-producer2"
```

Qué tengo que ver:
- 10+ líneas con métricas cambiando (memoria, disco, CPU, uptime, load).
- Producer1 indicando uso de **key/hash**.
- Producer2 indicando publicación **round-robin** (sin key).

---

### Paso 5) Wildcard `docker/#` + histórico + ENDHIST + live
Ahora ejecuto el consumer con wildcard para recibir todo:

```bash
"docker compose run --rm -e CLIENT_ID=cons_wild -e CLEAN_SESSION=1 -e TOPIC_FILTER=docker/# consumer"
```

En pantalla debo ver:
- `Topic Filter: docker/#`
- `Receiving historical messages...`
- `END OF HISTORY (...)`
- `LIVE STREAM`

---

### Paso 6) Particiones P0/P1 (key/hash vs round-robin)
Esto lo evidencio en la misma salida del consumer (Paso 5), fijándome en el prefijo `P0`/`P1` de cada mensaje.

Lo que debo mostrar:
- Producer1 (con key) cae consistentemente en una misma partición (por hash).
- Producer2 (round-robin) alterna particiones (aparecen `P0` y `P1`).

---

### Paso 7) Sincronización de clúster
Para probar el clúster, ejecuto un consumer conectado a **broker1**, pero filtrando solo los tópicos de producer2:

```bash
"docker compose run --rm -e CLIENT_ID=cons_sync -e CLEAN_SESSION=1 -e BROKER_HOST=broker1 -e BROKER_PORT=1883 -e TOPIC_FILTER=docker/producer2/# consumer"
```

Qué debo ver:
- Encabezado indicando `Broker: broker1:1883`
- Mensajes llegando con tópicos `docker/producer2/...`

Esto me sirve para demostrar que aunque producer2 publique hacia broker2, yo igual recibo esos mensajes consumiendo desde broker1 (sincronización/replicación entre brokers).

---

### Paso 8) Sesión persistente (CLEAN_SESSION=0)
1) Corro un consumer persistente:

```bash
"docker compose run --rm -e CLIENT_ID=cons_persist -e CLEAN_SESSION=0 -e TOPIC_FILTER=docker/# consumer"
```

Lo dejo 5–10 segundos y lo corto con **Ctrl+C**.

2) Verifico que el broker guardó el estado en archivos:

```bash
"docker exec -it aklight-broker1 sh -lc 'ls -la data/sessions'"
```

Aquí debo ver un archivo tipo `cons_persist.state` (o similar).

3) Corro otra vez el mismo consumer persistente (misma sesión):

```bash
"docker compose run --rm -e CLIENT_ID=cons_persist -e CLEAN_SESSION=0 -e TOPIC_FILTER=docker/# consumer"
```

---

### Paso 9) Sesión NO persistente (CLEAN_SESSION=1)
1) Corro el consumer no persistente:

```bash
"docker compose run --rm -e CLIENT_ID=cons_nopersist -e CLEAN_SESSION=1 -e TOPIC_FILTER=docker/# consumer"
```

Lo corto con **Ctrl+C**.

2) Lo corro nuevamente (mismo comando):

```bash
"docker compose run --rm -e CLIENT_ID=cons_nopersist -e CLEAN_SESSION=1 -e TOPIC_FILTER=docker/# consumer"
```

Qué debo evidenciar:
- Encabezado: `Session: non-persistent`
- Comportamiento “como nuevo” (por ejemplo, histórico reinicia desde `#1`)
- `END OF HISTORY` y luego `LIVE STREAM`

---

### Paso 10) Apagar (si hace falta)
Al final, si necesito, bajo todo:

```bash
"docker compose down"
```

---
