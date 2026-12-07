---
title: "NUC1 — Kafka 4.4.0 in Docker: deployment and tuning plan"
aliases:
  - "Kafka NUC1 deployment plan"
  - "Kafka Docker near-native tuning"
tags:
  - master-thesis
  - kafka
  - docker
  - gnmi
  - sflow
  - performance
status: proposed-baseline
date: 2026-11-23
---

# NUC1 — Kafka 4.4.0 in Docker: near-native deployment and tuning plan

> [!abstract] Goal and recommendation
> Run **Apache Kafka 4.4.0 (official JVM image)** as a **single KRaft broker/controller** on Ubuntu Server using **Docker Engine + Compose**, **host networking**, and a **direct bind mount for Kafka's log data**. Give Kafka a reasonable fixed JVM heap but **no arbitrary Docker CPU/memory quotas** initially. Use **separate topics and separate producer/consumer policies** for high-rate sFlow and latency-sensitive control. Measure **p99 command-delivery latency during sFlow bursts** before further tuning.
>
> “Optimal” is **not** a universal list of maxed-out parameters. The configurations below are a **defensible, reproducible starting point**; measured workload, memory, and storage performance determine later changes.

**Scope:** one *new* Kafka 4.4.0 deployment on **NUC1**, not a migration of the old data. The previous **native Kafka 4.3.1** installation is for configuration reference only. No ZooKeeper is required. Commands assume your administrative account has `sudo` rights.

> [!warning] Verify which machine is NUC1
> An earlier hardware report in this project described a **dual AMD EPYC, 128 GiB RAM, two SATA-SSD server**. A machine referred to as a “NUC” may have very different hardware. **Do not assume those specifications belong to NUC1.** Confirm CPU, RAM, disk layout and link speed using the preflight commands below. The example heap and topic partitions are conservative *starting values*, not claims about actual NUC1 resources.

## 0 — Architecture and non-goals

```mermaid
flowchart LR
  A[Juniper QFX gNMI] --> B[Telegraf]
  B --> T[telemetry topics]
  S[sFlow] --> G[GoFlow2]
  G --> F[flows.sflow]
  T --> D[Digital twin]
  F --> C[Flow consumers]
  D --> X[control.commands]
  X --> V[Validator]
  V --> Y[control.validated]
  Y --> R[Ryu adapter]
  R --> Q[Switch]
  Q --> A
  T --> E[Verifier]
  E --> Z[verification.events]
```

All topics share **one broker's CPU, RAM, network and physical disk**. Separate topics/partitions do **not** provide hard resource isolation or a priority lane. No Kafka setting can force sFlow writes to leave the SSD or broker request queues entirely free for control. A second broker/storage device or explicit rate controls may be needed **if measurements show contention**.

**Success criteria** (define actual acceptable absolute latency with thesis requirements):

- Control publication → Ryu adapter receives command: **p50/p95/p99**, especially the **increase during sFlow bursts**.
- Control publication → switch state *verified* via telemetry: end-to-end latency, reported separately.
- No unexplained drops, timeouts, stuck consumers or uncontrolled growth of Kafka storage.
- Reproducible pinned images, configuration snapshots, traffic replay and run metadata.

## 1 — Audit NUC1 before changing anything

Run on **NUC1 over SSH**:

```bash
hostnamectl
cat /etc/os-release
lscpu | grep -E 'Model name|CPU\(s\)|Socket|NUMA'
free -h
lsblk -o NAME,SIZE,TYPE,FSTYPE,MOUNTPOINTS,MODEL
findmnt -T /srv
findmnt -T /
df -h /
ip -br address
ip route
sudo ss -ltnp | grep -E ':(9092|9093|8080)\b' || true
sudo systemctl status kafka --no-pager
sudo systemctl cat kafka
sudo grep -E '^[[:space:]]*(listeners|advertised.listeners|log.dirs|metadata.log.dir|process.roles|node.id|controller.quorum.voters|controller.listener.names)=' /opt/kafka/config/server.properties
sudo docker version
sudo docker compose version
```

If Docker is not installed, install Docker Engine + the Compose plugin first. The installation command depends on whether Docker comes from Ubuntu's repository or Docker's repository; **do not mix the packages blindly**. See [official Docker Ubuntu instructions](https://docs.docker.com/engine/install/ubuntu/).

**Write down:** NUC1 management IP/DNS reachable by *all Kafka clients*, RAM, SSD capacity/free space, mountpoint, filesystem (typically ext4 or XFS), whether another experiment process writes to the same SSD, Docker/Compose versions, and old Kafka listener/topic settings.

> [!important] Old Kafka port conflict
> From your shared service unit, old Kafka runs via `/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/server.properties`, under user `ubuntu`, with application logs at `/var/log/kafka`. The *actual topic data* location comes from `log.dirs`/`metadata.log.dir` in `server.properties`, **not** from `LOG_DIR`.
>
> Before starting the new broker on 9092/9093, **stop the old one**:
>
> ```bash
> sudo systemctl stop kafka
> sudo systemctl is-active kafka   # should say inactive
> sudo ss -ltnp | grep -E ':(9092|9093)\b' || true
> ```
>
> Optionally run `sudo systemctl disable kafka` to keep it from restarting on boot. **Do not delete `/opt/kafka`, old config files, or old data** until documented. Never run the old and new instances simultaneously on the same listener ports.

## 2 — Docker configuration: close to native, without risky tricks

| Docker choice | Initial configuration | Reason / qualification |
|---|---|---|
| Runtime | Docker Engine on Linux, not Docker Desktop VM | Containers use the host kernel. |
| Image | `apache/kafka:4.4.0` | Official JVM Kafka, explicit version. Pin image **digest** after verification for final benchmark campaigns. |
| Networking | `network_mode: host` | No separate Docker bridge or port publishing/NAT. **No `ports:` block**. |
| Data | `/srv/kafka44/data:/var/lib/kafka/data` | Bind mount bypasses container writable layer for Kafka records/metadata. `/srv` is organizational, **not** a faster disk. |
| Filesystem | Use an appropriate locally mounted SSD, ext4/XFS | Verify with `findmnt`; shared I/O can dominate tail latency. |
| UID/GID | Official image normally runs `1000:1000`; **verify** | Host bind mount must be writable by that numeric account. |
| Docker limits | No `mem_limit`, `cpus`, `cpu_quota` initially | Tight limits can cause throttling and constrain cgroup-charged filesystem cache. |
| Heap | Start at **2 GiB only if NUC1 has ≥8 GiB RAM** | Increase based on workload/JVM metrics; leave room for page cache. Use ~1 GiB as a first test if RAM is smaller. |
| File descriptors | `nofile=100000` | Matches old systemd service setting. |
| Restart | `unless-stopped` | Convenient server startup; not a substitute for readiness checks. |
| Logging | Docker `local` driver with bounded rotation | Avoid unbounded container stdout logs filling disk. |
| Privileges | No `privileged`, `--cap-add`, host PID or special capabilities | Unnecessary for Kafka, increases risk. |
| CPU affinity / NUMA | Leave default during baseline | Consider only if actual CPU topology and measurements demonstrate a reason. |

> [!note] Disk and memory details
> - A **bind mount** and a native process use the same underlying kernel filesystem path; Docker does not virtualize the SSD. **File ownership and filesystem options still matter**.
> - Linux page cache is valuable to Kafka. Restrictive container memory limits can force reclaim and worsen burst-time p99. Without a hard container cap, host memory is still finite: monitor memory pressure and OOM events.
> - Do **not** set `flush.messages=1`, force `fsync` for every message, disable page cache, turn swap off blindly, enable realtime CPU scheduling, or modify a dozen `sysctl`s just to call it “optimized.” Those changes need an explicit benchmark and durability analysis.

## 3 — Directory structure and first-time preparation

Target structure:

```text
/srv/kafka44/
├── compose.yaml       # Compose + broker settings
├── .env               # host IP, cluster ID, heap size
└── data/              # persistent topic logs + KRaft metadata
```

**Check free space first**, then create directories:

```bash
sudo mkdir -p /srv/kafka44/data
findmnt -T /srv/kafka44/data
df -h /srv/kafka44/data
sudo docker pull apache/kafka:4.4.0
sudo docker run --rm --entrypoint id apache/kafka:4.4.0
```

The last command should report `uid=1000(appuser) gid=1000(appuser)` for this image. **Only after verifying**:

```bash
sudo chown 1000:1000 /srv/kafka44/data
ls -ldn /srv/kafka44/data
```

Generate a **new** KRaft cluster ID (do not reuse the example ID from tutorials):

```bash
sudo docker run --rm \
  --entrypoint /opt/kafka/bin/kafka-storage.sh \
  apache/kafka:4.4.0 random-uuid
```

Copy the generated ID to the `.env` file below. The ID is **part of the persisted cluster identity**: **do not regenerate it** whenever you restart or recreate the same broker and data directory.

### `/srv/kafka44/.env`

```dotenv
# Replace with NUC1's real client-reachable management IP or DNS name.
NUC1_IP=REPLACE_WITH_NUC1_IP

# One-time value printed by kafka-storage.sh random-uuid.
KAFKA_CLUSTER_ID=REPLACE_WITH_GENERATED_CLUSTER_ID

# Conservative starting point if RAM >= 8 GiB; change after observing memory.
HEAP_SIZE=2g
```

Write it with `sudo nano /srv/kafka44/.env`, save it, and avoid committing it to Git. The IP used in `advertised.listeners` must be reachable from Telegraf, GoFlow2, the twin, validator and Ryu adapter — **not just from the Kafka host**.

### `/srv/kafka44/compose.yaml` — complete baseline

```yaml
services:
  kafka:
    image: apache/kafka:4.4.0
    container_name: kafka44
    restart: unless-stopped
    network_mode: host
    stop_grace_period: 90s

    ulimits:
      nofile:
        soft: 100000
        hard: 100000

    volumes:
      - type: bind
        source: /srv/kafka44/data
        target: /var/lib/kafka/data

    environment:
      # The official image's single-node, static-quorum KRaft model.
      KAFKA_NODE_ID: "1"
      KAFKA_PROCESS_ROLES: "broker,controller"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@127.0.0.1:9093"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT"
      KAFKA_LISTENERS: "PLAINTEXT://0.0.0.0:9092,CONTROLLER://127.0.0.1:9093"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://${NUC1_IP:?Set NUC1_IP in .env}:9092"
      CLUSTER_ID: "${KAFKA_CLUSTER_ID:?Set KAFKA_CLUSTER_ID in .env}"

      # All broker records and KRaft metadata live on the host SSD bind mount.
      KAFKA_LOG_DIRS: "/var/lib/kafka/data"

      # Single broker: replication factor 1 (NO high availability).
      KAFKA_DEFAULT_REPLICATION_FACTOR: "1"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: "1"
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: "1"
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: "1"
      KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR: "1"
      KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR: "1"
      KAFKA_MIN_INSYNC_REPLICAS: "1"

      # Force deliberate topic creation, important for reproducible experiments.
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"

      # Fallback retention: per-topic overrides are defined below.
      KAFKA_LOG_RETENTION_HOURS: "72"

      # Fixed heap; Kafka's filesystem cache uses RAM outside the JVM heap.
      KAFKA_HEAP_OPTS: "-Xms${HEAP_SIZE:?Set HEAP_SIZE in .env} -Xmx${HEAP_SIZE}"

    logging:
      driver: local
      options:
        max-size: "20m"
        max-file: "5"

  # Optional UI. Only starts when the 'ui' profile is explicitly enabled.
  # Turn it off during latency benchmark runs to reduce observer overhead.
  kafka-ui:
    image: ghcr.io/kafbat/kafka-ui:v1.5.0
    container_name: kafka-ui
    profiles: ["ui"]
    restart: unless-stopped
    network_mode: host
    depends_on:
      - kafka
    environment:
      KAFKA_CLUSTERS_0_NAME: "NUC1-Kafka-4.4"
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: "127.0.0.1:9092"
      SERVER_PORT: "8080"
      SERVER_ADDRESS: "127.0.0.1"
    logging:
      driver: local
      options:
        max-size: "10m"
        max-file: "3"
```

> [!warning] Listener security and Kafbat UI
> This baseline uses **PLAINTEXT** Kafka on port 9092; anyone who can reach it may be able to produce/read/manage Kafka topics. Restrict Kafka access to a **trusted management network using host/network firewall policy**, or add TLS/SASL before exposing the port to a broader network. **Host networking exposes a listener directly on the host.**
>
> Kafbat is configured to listen on **127.0.0.1:8080** on NUC1. Access it using an SSH tunnel — do not open an unauthenticated management UI to the public internet. Verify the effective binding with `sudo ss -ltnp | grep 8080`.

**No `ports:`, `privileged:`, or explicit Docker memory/CPU quota is needed here.** The controller listener is loopback-only because this design uses a *single* combined-mode node; a multi-node deployment would require a different quorum/listener plan.

### First startup and smoke test

```bash
cd /srv/kafka44
sudo docker compose config                    # check interpolation and YAML
sudo docker compose pull
sudo docker compose up -d                      # starts broker ONLY
sudo docker compose ps
sudo docker compose logs --tail=120 kafka
sudo ss -ltnp | grep -E ':(9092|9093)\b'
```

When Kafka is ready, list topics:

```bash
sudo docker compose exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 127.0.0.1:9092 --list
```

A fresh cluster with auto-create disabled can legitimately return **no user topics**. A startup failure is not fixed by regenerating `CLUSTER_ID` repeatedly: inspect logs, mounted files, ports, permissions and the original cluster ID first.

### UI (optional)

```bash
cd /srv/kafka44
sudo docker compose --profile ui up -d
sudo docker compose ps
```

On **your own computer** (not inside NUC1's SSH session):

```bash
ssh -L 8080:127.0.0.1:8080 ubuntu@NUC1_IP
```

Keep the tunnel open, and open **http://localhost:8080** in the browser on your own PC. To leave only the broker running:

```bash
sudo docker compose stop kafka-ui
```

The UI's client first connects to `127.0.0.1:9092` on NUC1; Kafka can then direct it to the advertised NUC1 IP. Ensure that advertised IP is also reachable locally.

## 4 — The three Kafka configuration levels (do not confuse them)

| Level | Example | Who controls it | Typical effects |
|---|---|---|---|
| **Broker-wide** | `num.io.threads`, `log.retention.hours`, `auto.create.topics.enable` | Kafka server / Compose `KAFKA_...` settings | Broker scheduling, defaults, global behavior. |
| **Per-topic** | `retention.ms`, `segment.bytes`, `cleanup.policy`, `compression.type` | `kafka-topics.sh`, `kafka-configs.sh`, Kafbat | How **that topic** stores and retains data. |
| **Per producer/consumer** | `linger.ms`, `batch.size`, `acks`, `enable.idempotence`, `fetch.min.bytes`, commit strategy | Your Telegraf/GoFlow2/twin/Ryu clients | Often the **largest direct effect** on end-to-end latency and batching. |

**Important:** Topics **do not** have a magic “priority=high” setting in standard Kafka. Separate topics make traffic manageable but **do not reserve request threads, page cache, SSD IOPS or network bandwidth**. Apply workload-specific producer behavior and, if needed, **client quotas** or physical separation.

## 5 — Broker-level configuration: what to set now, what to leave alone

### Set immediately (included in Compose)

| Property | Baseline | Reason |
|---|---|---|
| `process.roles` | `broker,controller` | One-node KRaft. |
| `node.id` | `1` | Stable node identity. |
| `controller.quorum.voters` | `1@127.0.0.1:9093` | Static single-controller quorum for this image/example. |
| `listeners` | host port 9092 and loopback controller 9093 | Fast direct host networking. |
| `advertised.listeners` | NUC1 client-facing address | Remote clients need a resolvable/reachable endpoint. |
| `log.dirs` | `/var/lib/kafka/data` | Persistent bind-mounted data and metadata. |
| `default.replication.factor` | `1` | Only one broker exists. **No redundancy**. |
| Internal offsets/transactions/shared-coordinator replication | `1` | Single-node compatibility. |
| `auto.create.topics.enable` | `false` | Avoid typos silently creating accidental topics and default partitions. |
| `log.retention.hours` | `72` fallback | Storage guardrail; topic overrides come later. |

### Leave default until monitoring indicates otherwise

| Property | Kafka 4.4 default / approach | Change only if… |
|---|---|---|
| `num.network.threads` | default **3** | Network request handling saturates or queues. |
| `num.io.threads` | default **8** | Request processing becomes limiting, verified by metrics. |
| `queued.max.requests` | default; do not blindly enlarge queues | Queue growth causes unacceptable tail latency. |
| `socket.send.buffer.bytes` / `socket.receive.buffer.bytes` | defaults | NIC/kernel socket buffers prove limiting. |
| `message.max.bytes` | default | Actual record batches exceed the limit; update producer/consumer limits together. |
| `log.flush.interval.*` | defaults | You have quantified durability vs fsync latency requirements. |
| `log.cleaner.*` | defaults | Compacted topics dominate workloads (unlikely initially). |
| OS CPU pinning / NUMA | none | Measured migration or remote-memory effects justify it. |

**Durability caveat:** `acks=all` with **replication factor 1** means the single in-sync broker acknowledges the write; it is **not multi-node fault tolerance** and does not mean each record has been synchronously forced to physical media. Do not treat Kafka as a safety-critical sole authority for switch state.

### Heap and filesystem cache

- Initial suggestion: **2 GiB heap on a host with ≥8 GiB RAM**. On a small host, reassess; on a large host, don't automatically give Kafka 16–32 GiB of heap.
- Monitor **heap utilization, GC pauses, native/direct memory, OS available memory, page-cache usage and reclaim** while running real bursts.
- Change **only** if heap/GC metrics show a reason. More heap can mean **less** RAM for disk cache.
- No restrictive container memory limit initially. Compare Linux cgroup memory pressure under heavy burst workloads if you later impose limits.

## 6 — Topic plan tailored to the digital twin

**Initial topic names are proposals.** If your existing producers/consumers already use different topic names, preserve their expected names or change clients deliberately and document the mapping. Topics have independent settings, but no independent hardware isolation.

| Topic | Source → consumer | Starting partitions | Retention proposal | Rationale |
|---|---|---:|---|---|
| `telemetry.interfaces` | Telegraf → twin/verifier | 2 | 24 h | Interface status, counters; per-device ordering via keyed messages. |
| `telemetry.queues` | Telegraf → twin/verifier | 2 | 24 h | Separate queue statistics and consumer workloads. |
| `flows.sflow` | GoFlow2 → flow consumers | 4 | **6 h** | Bursty, likely biggest write volume; short on-broker buffer. |
| `control.commands` | twin → validator | **1** | 24 h (adjust to outage tolerance) | Small volume, global topic order; deterministic command path. |
| `control.validated` | validator → Ryu adapter | **1** | 24 h | Validated commands only; clear downstream processing stage. |
| `verification.events` | verifier → monitoring/results | **1** | 7 d | Small result events; preserve experimental evidence. |

**Why these partition counts?** One control partition avoids cross-partition ordering ambiguity for the initial experiment. A few telemetry/flow partitions support independent consumers. However, more partitions **do not** give the control topics resource priority. Increase partition count only when consumer parallelism or throughput demands it; changing counts can change key→partition mapping and ordering assumptions.

**Keying:** key telemetry by `device_id` (or `device_id/interface_id` if per-interface order is what consumers need); key flows by a stable flow/device identity appropriate to your analysis. Put command correlation IDs in payload/headers and, where relevant, key by target switch. One-partition command topics provide total order in each topic, **not** exactly-once execution on the physical switch.

> [!warning] Retention is not a free storage guarantee
> With a sustained **1 MB/s** of Kafka log writes, you consume approximately **86.4 GB/day** *before* index/metadata/overheads. A sustained 5 MB/s is ~432 GB/day — potentially enough to fill a 480 GB SSD within a day. Actual NUC1 disk capacity, RAID and other writes must be measured. Kafka retention deletes **closed segments**, not arbitrary bytes instantly. Leave substantial free-space headroom and monitor it.
>
> If using `retention.bytes`, remember it is a **per-partition** limit, not a topic-wide limit. Topic size limit is approximately partitions × per-partition limit (plus active segments and overhead). Do **not** assume the topic is protected simply because `retention.ms` is configured.

### Create topics deliberately (once)

Run from `/srv/kafka44` after the broker is ready. `--config` flags override the broker defaults *for that topic*. Values are **milliseconds** and **bytes**.

```bash
cd /srv/kafka44

# Shortcut for this SSH shell only:
ktopic() {
  sudo docker compose exec -T kafka \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server 127.0.0.1:9092 "$@"
}

ktopic --create --topic telemetry.interfaces \
  --partitions 2 --replication-factor 1 \
  --config cleanup.policy=delete \
  --config retention.ms=86400000 \
  --config segment.bytes=134217728 \
  --config segment.ms=3600000

ktopic --create --topic telemetry.queues \
  --partitions 2 --replication-factor 1 \
  --config cleanup.policy=delete \
  --config retention.ms=86400000 \
  --config segment.bytes=134217728 \
  --config segment.ms=3600000

ktopic --create --topic flows.sflow \
  --partitions 4 --replication-factor 1 \
  --config cleanup.policy=delete \
  --config retention.ms=21600000 \
  --config segment.bytes=268435456 \
  --config segment.ms=3600000

ktopic --create --topic control.commands \
  --partitions 1 --replication-factor 1 \
  --config cleanup.policy=delete \
  --config retention.ms=86400000 \
  --config segment.bytes=67108864 \
  --config segment.ms=3600000

ktopic --create --topic control.validated \
  --partitions 1 --replication-factor 1 \
  --config cleanup.policy=delete \
  --config retention.ms=86400000 \
  --config segment.bytes=67108864 \
  --config segment.ms=3600000

ktopic --create --topic verification.events \
  --partitions 1 --replication-factor 1 \
  --config cleanup.policy=delete \
  --config retention.ms=604800000 \
  --config segment.bytes=67108864 \
  --config segment.ms=3600000

ktopic --list
ktopic --describe --topic flows.sflow
```

A second run of `--create` fails for existing topics; that's expected. To **change** topic overrides later, use `kafka-configs.sh` (no topic recreation or data deletion). Example:

```bash
sudo docker compose exec -T kafka \
  /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --entity-type topics --entity-name flows.sflow \
  --alter --add-config retention.ms=10800000
```

This example changes sFlow retention to **3 hours**; run it **only if you deliberately want that result**. Do not casually lower retention during an experiment: it can remove data needed for consumers.

### Optional later: compacted *latest-state* topic

If the digital twin needs the **latest value per device/interface** for state reconstruction, consider **a distinct** `twin.state.latest` topic with `cleanup.policy=compact`, a stable entity key, and versioned schemas. Do not compact the raw historical gNMI or sFlow streams if full event history matters to experiments. Compaction is **eventual**, not an instantaneous database update.

## 7 — Producer settings: more important than most broker tweaks

The exact syntax depends on the **client library and integration** (Telegraf, GoFlow2, Python twin, Ryu adapter). The settings below are **Kafka producer concepts**, **not paste-ready Telegraf or GoFlow2 flags**. Confirm which are exposed by your actual installed producer versions.

| Policy | Control (`control.*`) | Device telemetry | sFlow (`flows.sflow`) |
|---|---|---|---|
| Main goal | Low publication latency, ordered/traceable command path | Fresh state with reasonable efficiency | Throughput and absorb bursts |
| `acks` | `all` | Start `all` | Start `all`; compare `1` *only as a documented loss/durability tradeoff* |
| `enable.idempotence` | `true` where supported | `true` where supported | `true` where supported |
| `linger.ms` | **0 initially**; A/B test 0 vs 5 | ~5 ms initially | ~10–20 ms initially |
| `batch.size` | Default (~16 KiB) initially | 64 KiB trial | 64–128 KiB trial |
| `compression.type` | `none` initially (tiny commands) | `lz4` trial | `lz4` trial; compare against no compression and `zstd` for CPU/size |
| Key | Target switch / command ID as appropriate | Device or interface | Stable entity/flow key |
| Bounded timeouts | Explicit max delivery time; observe failures | Observe errors/backpressure | Observe drops/backpressure |

**Why `linger.ms=0` on control?** Kafka 4.x Java clients default to **5 ms** (`linger.ms` changed from 0 in Kafka 4.0). For sporadic latency-sensitive control commands, explicitly compare 0 and 5 ms under low and burst load; **0 is not guaranteed to win every workload** because batching can improve throughput and contention.

**Idempotence note:** Kafka producer idempotence helps avoid duplicate *Kafka writes* from retries; it does **not** prevent a replayed command from being applied twice by Ryu/the switch. Make command handling **application-level idempotent** using command IDs, desired-state checks and a deliberate consumer offset/acknowledgement policy.

**Do not assume** changing per-topic `compression.type` to `lz4` is the same as configuring the producer to compress. Initially leave topic-level `compression.type` as `producer` (default) and set producer compression where supported, to avoid unnecessary broker recompression.

## 8 — Consumer settings and correctness

**Low-latency consumers** (validator, Ryu adapter, verifier):

- Keep consumer handlers lightweight; decouple expensive external calls if necessary, but preserve per-device command ordering.
- Use low-fetch-delay behavior (`fetch.min.bytes=1` is the usual low-latency baseline). Larger `fetch.min.bytes` is for throughput batching, not low-tail-latency delivery.
- Assign stable, **distinct consumer group IDs** per functional service; use `client.id` for metrics and tracing.
- Manage offsets deliberately. For a command handler, **automatic commit before a physical side effect can lose commands; commit after a side effect can replay commands if a crash occurs**. Design Ryu adapter operations to be idempotent and record completion.
- Define how a new group starts: `earliest` can replay historical commands; `latest` can skip existing commands. Neither is universally safe. Specify an explicit startup/recovery policy and prevent accidental actuation during tests.
- If validator/adapter are using transactions, select `isolation.level=read_committed` as required by your transaction design; do not add transactions merely to “speed up” control.

**Flow consumers** may use higher `max.poll.records`, larger fetches and batching **only if** replay rate/CPU/lag justify it. Measure consumer lag separately from broker latency.

## 9 — What actually limits p99 under sFlow bursts?

Potential bottlenecks, in order of **evidence to collect**, not certainty:

1. **Producer-side queueing:** GoFlow2/Telegraf/twin client batching, retries, network buffering and backpressure.
2. **Broker network/request queue:** shared request handlers and heavy produce/fetch requests.
3. **SSD contention/writeback:** the high-volume sFlow topic and low-volume control share the same SSD/page cache.
4. **Consumers:** validator, Ryu adapter or verifier may be busy or blocked, independent of Kafka.
5. **gNMI update schedule:** the switch may apply a command promptly but confirmation arrives on a later telemetry sample; this is **not Kafka delivery time**.
6. **CPU/GC/memory reclaim:** check only after capturing metrics, especially if Docker memory limits were added later.

Kafka UI adds its own metadata/fetch traffic. **Stop it during the controlled p99 campaign**, or keep its exact polling conditions identical across runs.

## 10 — Benchmark and acceptance plan

### Stages to timestamp with correlation IDs

| Stage | Timestamp | Meaning |
|---|---|---|
| Twin publishes command (send invocation) | `t0` | Start of the measured command workflow |
| Producer receives successful Kafka acknowledgement | `t_ack` | Producer + broker/network acknowledgment path |
| Validator receives/handles command | `t1` | Includes first consumption leg |
| Ryu adapter receives validated command | `t2` | **Primary Kafka/control delivery endpoint** |
| Switch applies command | `t3` | Control-plane actuation (if measurable) |
| Telemetry collector receives relevant gNMI update | `t4` | Observation latency |
| Verifier accepts matching state | `t5` | End-to-end *verified* completion |

Core metrics: **`t2 − t0`** (Kafka-based command delivery) and **`t5 − t0`** (full verified loop). Also inspect `t_ack − t0`, `t4 − t3` and `t5 − t4`. Stamp at actual process boundaries and carry one `command_id` end to end. For timestamps across machines, synchronize clocks (NTP/PTP as appropriate) and record uncertainty; use monotonic clocks for local elapsed intervals. `t3` may be an estimate if switch acknowledgement is not a direct applied-state measurement — document that.

### Workload matrix

| Phase | sFlow pressure | Control probes | Questions |
|---|---|---|---|
| Baseline | 0× or idle | Steady | What is unloaded p99? |
| Typical | 1× **measured** rate | Same schedule | What is real operating p99? |
| Burst | 2× typical, bursty | Same schedule | How much does p99 grow? |
| Stress | 5× only if system/data generator supports it | Same schedule | Where does degradation, loss or lag begin? |

Repeat runs, alternate run order and use the **same replay data, producer and consumer configs, heap, partitions, JVM image/version and physical storage**. Start each condition from a documented disk state. Collect sufficient control observations to estimate p99, and report run-to-run variation/confidence intervals rather than relying on one worst-looking run. Avoid comparing full-loop p99 if the underlying gNMI sampling mode differs.

### Metrics to capture

- **Kafka:** produce/fetch request queue/processing times, request handler idle, incoming/outgoing bytes, messages/s, under-replicated partitions (should be 0), active controller status, broker errors, consumer lag.
- **Host:** `iostat -xz 1` (install `sysstat` if needed), `vmstat 1`, `free -h`, `df -h`, CPU/IRQ use, filesystem writeback, available memory, swap/reclaim pressure.
- **Docker:** `sudo docker stats --no-stream`, `sudo docker inspect kafka44`, container restarts/OOM status.
- **JVM:** GC count/pause duration, heap usage, direct/native memory, relevant JMX request metrics. A JMX exporter can help but **adds observation load**; keep it constant across runs.
- **Clients:** Telegraf/GoFlow2 throughput, record sizes, producer retries/errors and buffer utilization, validator/Ryu adapter processing time, gNMI sample/event timestamps.

Useful commands (non-destructive):

```bash
sudo docker compose ps
sudo docker compose logs --tail=100 kafka
sudo docker stats --no-stream
sudo ss -ltnp | grep 9092
df -h /srv/kafka44/data
sudo du -sh /srv/kafka44/data
sudo docker compose exec -T kafka \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server 127.0.0.1:9092 --list
```

**What would justify switching from Docker to native?** Benchmark the **same Kafka version and JDK/runtime** natively versus this Docker configuration on the same disk. Switch only for a **repeatable, practically meaningful improvement in p99 control-delivery latency during bursts**, not for a theoretical 1% CPU difference. As a provisional decision threshold, investigate a consistent **15–20% p99 reduction plus a meaningful absolute-ms improvement**; adjust that criterion to your thesis control deadline before measuring. Also compare loss, errors, CPU/SSD utilization, and reproducibility.

## 11 — Tuning roadmap: change only one thing at a time

| Priority | Change | When | Hypothesis to test |
|---|---|---|---|
| **P0** | Host networking + bind mount | From start | Eliminate avoidable Docker network/storage paths. |
| **P0** | Persist Kafka data; fixed image/JVM versions | From start | Reproducible runs, prevent accidental data loss. |
| **P0** | Explicit control producer linger and acknowledgements | From start | Reduce/control command publication delay. |
| **P0** | Topic partition count and retention budget | From start | No accidental partitions or disk exhaustion. |
| **P0** | Command IDs + safe offset handling | From start | Correctness despite retry/replay. |
| **P1** | sFlow producer batching and `lz4` | After baseline | Lower request rate/bytes per second and reduce interference. |
| **P1** | Change control `linger.ms`: 0 vs 5 ms | A/B benchmark | Identify actual optimal p99 under burst load. |
| **P1** | Tune sFlow retention/partitions | When disk use or lag grows | Avoid SSD fill and underutilized consumers. |
| **P1** | Client quotas/rate limits for sFlow | If sFlow monopolizes broker | Protect control capacity at the cost of delaying/dropping flows upstream. |
| **P2** | More broker I/O/network threads | Only if metrics indicate saturation | Reduce queues **without** excess context switching. |
| **P2** | Heap/GC tuning | Only if measurable GC/reclaim issues | Improve p99, not merely raise memory usage. |
| **P2** | CPU affinity/NUMA or dedicated SSD | Only if hardware/metrics support it | Reduce interference and long-tail jitter. |
| **P2** | Native Kafka comparison | If Docker suspected | Isolate installation effects under identical conditions. |

> [!tip] Experiment bookkeeping
> Save for every run: Git commit, Compose YAML, `docker compose config` output (review for secrets), image digests, Java runtime version, Docker/kernel version, topic `--describe` and `kafka-configs.sh --describe`, client config hashes, workload seeds/rates, host resource state, clock synchronization and latency CSV/plots. Change one parameter family per experiment.

## 12 — Operations, safety and recovery

| Action | Command / caution |
|---|---|
| Start broker | `cd /srv/kafka44 && sudo docker compose up -d` |
| Start optional UI | `sudo docker compose --profile ui up -d` |
| Stop UI for benchmarks | `sudo docker compose stop kafka-ui` |
| View logs | `sudo docker compose logs -f kafka` |
| Gracefully stop broker | `sudo docker compose stop kafka` |
| Recreate after Compose changes | `sudo docker compose up -d --force-recreate kafka` |
| Shut down stack | `sudo docker compose --profile ui down` |
| Inspect disk | `df -h /srv/kafka44/data && sudo du -sh /srv/kafka44/data` |

**`docker compose down` does NOT delete the host bind-mounted `/srv/kafka44/data` directory.** However, manual directory removal or reformatting the backing filesystem **does** destroy records and KRaft metadata. **Never use `sudo rm -rf /srv/kafka44/data` as a routine restart step.** Avoid `docker system prune` during experiments without understanding what it affects.

For truly disposable replay experiments, define a **separate, clearly named reset procedure** after backing up the configuration and ensuring no consumer expects the data. A cluster reset may involve recreating the cluster ID **only if you intentionally destroy the entire old cluster data**; never mismatch the ID with partially retained metadata.

**Security:** host-networked Kafka with PLAINTEXT on `0.0.0.0:9092` is safe only on a trusted, firewalled network. Limit clients to management interfaces/hosts, or implement SASL/TLS. Consider binding the broker listener to the specific management IP if you need stricter interface exposure. Docker host networking uses the host firewall directly; validate firewall changes over SSH to avoid locking yourself out.

**Reliability:** one combined KRaft controller/broker with replication factor 1 is a **single point of failure**. It is acceptable for a disposable, controlled thesis testbed but not a high-availability production architecture. Kafka should not be the only safety interlock for live switch changes.

## 13 — Preflight sign-off checklist

- [ ] Confirm NUC1 CPU/RAM/SSD/free space and management IP; do not assume the older EPYC hardware report is NUC1.
- [ ] Document old native Kafka settings in `/opt/kafka/config/server.properties`; stop old service and confirm 9092/9093 are free.
- [ ] Docker Engine/Compose working; `apache/kafka:4.4.0` image UID/GID checked.
- [ ] `/srv/kafka44/data` lives on intended SSD and is owned by the container UID/GID.
- [ ] New **one-time** KRaft cluster ID generated and preserved in `.env`.
- [ ] `NUC1_IP` set to the address that every producer and consumer can reach.
- [ ] Compose validates; broker starts and remains healthy; KRaft logs/metadata are persistent.
- [ ] Firewall protects 9092; UI reachable via SSH tunnel only.
- [ ] Six proposed topics created (or mapped to actual existing naming); partition/retention configs recorded.
- [ ] Real Telegraf and GoFlow2 client settings captured; control producer `linger.ms` and acknowledgement strategy documented.
- [ ] Command correlation IDs, clock synchronization and safe offset/replay policy ready.
- [ ] Control latency measured with and without sFlow; disk, CPU, memory, JVM and consumer lag monitored.
- [ ] Kafbat UI stopped (or consistently controlled) for formal benchmarks.

## 14 — Official references

1. [Apache Kafka 4.4 — Docker](https://kafka.apache.org/44/getting-started/docker/)
2. [Apache Kafka — official single-node Compose example](https://github.com/apache/kafka/tree/4.4.0/docker/examples/docker-compose-files/single-node/plaintext)
3. [Apache Kafka 4.4 — Broker configurations](https://kafka.apache.org/44/configuration/broker-configs/)
4. [Apache Kafka 4.4 — Topic configurations](https://kafka.apache.org/44/configuration/topic-configs/)
5. [Apache Kafka 4.4 — Producer configurations](https://kafka.apache.org/44/configuration/producer-configs/)
6. [Apache Kafka 4.4 — Consumer configurations](https://kafka.apache.org/44/configuration/consumer-configs/)
7. [Docker Engine — Host network driver](https://docs.docker.com/engine/network/drivers/host/)
8. [Docker — Bind mounts](https://docs.docker.com/engine/storage/bind-mounts/)
9. [Docker Engine — Resource constraints](https://docs.docker.com/engine/containers/resource_constraints/)
10. [Kafbat UI — Repository and Docker images](https://github.com/kafbat/kafka-ui)

---

**Status:** Proposed, measurable initial configuration as of **2026-11-23**. Not yet executed on NUC1; actual hardware, throughput, topic names and client libraries remain to be verified. The next step is to collect NUC1's `lsblk`, `free -h`, `ip -br address`, actual Kafka `server.properties` listener settings and measured sFlow MB/s so retention, memory and partitions can be tuned quantitatively.
