---
title: "Kafka 4.4.0 auf NUC1 — Topic-Initialisierung, Telegraf, GoFlow2 und Performance"
aliases:
  - NDT Kafka Implementierung V1
  - Kafka Topic Init Script NUC1
tags:
  - master-thesis
  - kafka
  - docker
  - kraft
  - gnmi
  - sflow
  - telegraf
  - goflow2
  - obsidian
status: "Umsetzungsleitfaden — Konfiguration mit vorläufigen Startwerten"
created: 2026-11-25
kafka_version: "4.4.0"
server: "NUC1"
---

# Kafka 4.4.0 / Network Digital Twin — Implementierung V1

> [!abstract] Zweck
> Diese Anleitung setzt die **gemeinsam vereinbarte V1-Infrastruktur** um: **15 definierte Topics**, deaktivierte automatische Topic-Erstellung, `cleanup.policy=delete` als Standard, gezielte Compaction für State/Topology/Health, ein **idempotentes, bewusst konservatives Init-Skript**, anschließend echte Telegraf-/GoFlow2-Nachrichten inspizieren und Kafka **ohne bekannte RouteNet-Schnittstelle** belastbar testen.
>
> **Ausgangspunkt:** Kafka 4.4.0 (`apache/kafka:4.4.0`) läuft bereits auf Ubuntu-NUC1 über `docker compose` mit `network_mode: host`; Kafka-Container `kafka44`, Kafbat UI auf `127.0.0.1:8081`, persistent ` /srv/kafka44/data `, Broker-IP `172.20.202.41:9092`. Der alte native Kafka-Broker ist deaktiviert. **Keine Neuinstallation nötig!**

> [!important] Was in V1 bewusst **nicht** gemacht wird
> - Keine Änderungen an RouteNet/NDT, bis der zuständige Kollege die Schnittstellen bestätigen kann.
> - Kein verpflichtender State Builder: **Der NDT soll in V1 seinen State selbst verwalten**, sofern seine tatsächliche Implementierung das erlaubt; bis zur Bestätigung ist das ein Zielbild, keine gesicherte Eigenschaft.
> - Die Topic-Familie `net.state.*` wird vorbereitet, ist zunächst aber **nicht automatisch befüllt**.
> - Kein eigener Health Monitor zwingend erforderlich: Heartbeat- und Health-Topics werden vorbereitet, Überwachungslogik folgt optional.
> - Kein erzwungenes einheitliches Protobuf-/JSON-Schema; zuerst das **tatsächlich vorhandene Format** der Quellen untersuchen. Kafka-Bytes sind nicht automatisch die ursprünglichen gNMI-/sFlow-Netzwerkpakete.
> - Keine ungeprüften Datenlöschungen, Kafka-Tuning-Experimente oder automatischen Topic-Änderungen.

> [!danger] Daten- und Betriebssicherheit
> Ein Topic-Init-Skript ist **kein Backup**. Bei einem vollständigen Verlust von `/srv/kafka44/data` stellt es Topic-Namen und Konfiguration wieder her, **nicht historische Nachrichten, Offsets oder den NDT-State**. Niemals `sudo rm -rf /srv/kafka44/data` ausführen, um einen Fehler zu "reparieren". Vor Änderungen produktive Konfigurationsdateien sichern. Weder PLAINTEXT-Kafka noch Kafbat UI direkt ins öffentliche Internet exponieren.

## Inhalt

1. [Architektur und Zuständigkeiten](#1-architektur-und-zuständigkeiten)
2. [Die 15 Topics mit Parametern](#2-die-15-topics-mit-parametern)
3. [Backup und NUC1-Vorprüfung](#3-backup-und-nuc1-vorprüfung)
4. [Broker: Auto-Topic-Creation ausschalten](#4-broker-auto-topic-creation-ausschalten)
5. [Topic-Dateien installieren](#5-topic-dateien-installieren)
6. [Init-Skript ausführen und testen](#6-init-skript-ausführen-und-testen)
7. [Keys, Header, Formate und Compaction](#7-keys-header-formate-und-compaction)
8. [Telegraf/gNMI anschließen](#8-telegrafgnmi-anschließen)
9. [GoFlow2/sFlow anschließen](#9-goflow2sflow-anschließen)
10. [Heartbeats und Health-Konzept](#10-heartbeats-und-health-konzept)
11. [Unabhängige Kafka-Benchmarks](#11-unabhängige-kafka-benchmarks)
12. [Crash / Restore / Reset](#12-crash--restore--reset)
13. [Troubleshooting](#13-troubleshooting)
14. [Messprotokoll und Abnahme-Checkliste](#14-messprotokoll-und-abnahme-checkliste)
15. [Referenzen](#15-referenzen)
16. [Anhang: vollständige Dateien](#16-anhang-vollständige-dateien)

---

## 1. Architektur und Zuständigkeiten

```mermaid
flowchart TD
    Q[Juniper QFX] -->|gNMI| T[Telegraf]
    Q -->|sFlow/UDP| G[GoFlow2]
    T --> TD[net.telemetry.device.v1]
    T --> TI[net.telemetry.interface.v1]
    G --> FS[net.flow.sample.v1]
    TD --> N[NDT / RouteNet-Integration später]
    TI --> N
    FS --> N
    TO[net.topology.node/link.v1] --> N
    N --> IN[net.control.intent.v1]
    IN --> V[Validator]
    V --> CO[net.control.command.v1]
    CO --> R[Ryu Adapter]
    R --> SW[Switch]
    R --> RE[net.control.result.v1]
    SW -->|gNMI-Beobachtung| VE[Verifier]
    VE --> VF[net.control.verification.v1]
    HB[Spätere Heartbeat-Producer] --> HH[net.health.heartbeat.v1]
    HH --> HM[Optional: Health Monitor]
    HM --> HC[net.health.component.v1]
    N -. spätere Stufe .-> SB[State Builder]
    SB -.-> SS[net.state.device/interface.v1]
```

**Verantwortlichkeiten:**

| Schicht | Aufgabe | Was Kafka **nicht** macht |
|---|---|---|
| Broker | Records speichern, nach Topics/Partitionen bereitstellen, Retention und Compaction ausführen | gNMI-Werte fachlich zu vollständigem State kombinieren |
| Telegraf / GoFlow2 | Messwerte bzw. Flow-Records sammeln und serialisieren | NDT-/RouteNet-Zustand automatisch kennen |
| NDT | Telemetrie interpretieren, internen State verwalten, später Intents erzeugen | Fehlerfreie State-Rekonstruktion ohne geeignete Daten/Logik garantieren |
| Validator / Ryu-Adapter | Steuerbefehle prüfen, weiterreichen und Ausführungsstatus melden | Ausführung und physische Bestätigung gleichsetzen |
| Verifier | Beobachteten Switch-Zustand gegen gewünschten Zustand prüfen | Ein `APPLIED` allein als `VERIFIED` behandeln |
| Health Monitor (optional) | Heartbeat-Alter, Timeout und Freshness auswerten | Automatisch aus Compaction entstehen |

### Warum keine Topics pro Switch?

Wir verwenden **einen Topic-Namen pro Datenklasse**, nicht `sw01.cpu` oder `sw02.port4`. Gerät und Interface stehen in **Kafka Key** und Payload; dadurch bleiben Anzahl und Konfiguration der Topics beherrschbar.

---

## 2. Die 15 Topics mit Parametern

> [!warning] Startwerte, keine endgültigen Messresultate
> Deine Designnotiz schlägt zum Teil **4–8 Partitionen** auch für Control vor. **Für die reproduzierbare Single-Broker-V1** verwende ich bewusst **je 1 Partition für Control, Topology, State und Health** (einfaches Ordering) und **je 4 für Device-/Interface-Telemetrie und sFlow** (Parallelisierung möglich). Das ist eine **konservative Abweichung vom Konzeptentwurf**, keine behauptete optimale Konfiguration. Partitionszahlen ändern wir nach Messungen nur bewusst, weil dies Key→Partition-Zuordnungen verändern kann.

### 2.1 Konfigurationsmatrix

| Topic | Part. | Cleanup | Zeit-Retention | Zusätzliche Maximalgröße | Status in V1 |
|---|---:|---|---|---|---|
| `net.telemetry.device.v1` | 4 | `delete` | 7 Tage | **2 GiB je Partition** | vorbereiten → Telegraf anbinden |
| `net.telemetry.interface.v1` | 4 | `delete` | 7 Tage | **2 GiB je Partition** | vorbereiten → Telegraf anbinden |
| `net.flow.sample.v1` | 4 | `delete` | 24 h | **8 GiB je Partition** | vorbereiten → GoFlow2 anbinden |
| `net.topology.node.v1` | 1 | `compact` | kein Zeitlimit gesetzt | – | vorbereitet; Producer offen |
| `net.topology.link.v1` | 1 | `compact` | kein Zeitlimit gesetzt | – | vorbereitet; Producer offen |
| `net.state.device.v1` | 1 | `compact` | kein Zeitlimit gesetzt | – | **V1 nicht aktiv befüllt** |
| `net.state.interface.v1` | 1 | `compact` | kein Zeitlimit gesetzt | – | **V1 nicht aktiv befüllt** |
| `net.control.intent.v1` | 1 | `delete` | 30 Tage | 512 MiB je Partition | Schnittstelle später |
| `net.control.command.v1` | 1 | `delete` | 30 Tage | 512 MiB je Partition | Schnittstelle später |
| `net.control.result.v1` | 1 | `delete` | 30 Tage | 512 MiB je Partition | Schnittstelle später |
| `net.control.verification.v1` | 1 | `delete` | 30 Tage | 512 MiB je Partition | Schnittstelle später |
| `net.health.heartbeat.v1` | 1 | `delete` | 24 h | 256 MiB je Partition | **optional später aktiv** |
| `net.health.component.v1` | 1 | `compact` | kein Zeitlimit gesetzt | – | **optional später aktiv** |
| `net.experiment.event.v1` | 1 | `delete` | 90 Tage | 1 GiB je Partition | später ExperimentRunner |
| `net.dlq.v1` | 1 | `delete` | 30 Tage | 1 GiB je Partition | Fehlerpfad später |

Überall gilt `replication.factor=1`, weil es **nur einen Broker** gibt. Es existiert keine Kafka-seitige Redundanz. Die SSD-/RAID-Situation separat prüfen.

### 2.2 Warum zusätzlich `retention.bytes`?

Dein sFlow kann so viele Records liefern, dass 24 Stunden Daten deutlich mehr Speicher beanspruchen als erwartet. Mit `retention.bytes=8589934592` und 4 Partitionen erhält `net.flow.sample.v1` eine **ungefähre** Datenobergrenze von **32 GiB über alle Partitionen**. `retention.bytes` gilt **pro Partition**, nicht pro Topic. Kafka löscht alte **Segmente**, nicht einzelne Records exakt an der Grenze; Spitzen, Indexdateien, Cleaner und aktive Segmente können mehr Platz benötigen. `retention.ms` und `retention.bytes` wirken bei `delete` beide als Löschbedingungen: **Der zuerst erreichte Grenzwert gewinnt praktisch**.

Die Limits sind **vorläufige Sicherheitsgrenzen**, keine Garantie auf exakt 7 Tage Historie bei hoher Last. Gerade für Experimente prüfen wir freien Speicher und archivieren wichtige Rohdaten außerhalb von Kafka, wenn sie langfristig ausgewertet werden sollen.

### 2.3 `segment.ms` und `segment.bytes`

Für delete-basierte Topics setzen wir `segment.ms=3600000` (1 h) und üblicherweise `segment.bytes=134217728` (128 MiB); beim kleinen Heartbeat-Topic 64 MiB. Kafka kann alte Daten nur anhand von Log-Segmenten bereinigen. Segment-Rotation erleichtert sinnvoll zeitnahe Retention, aber mehr kleine Segmente erhöhen Dateizahl und Verwaltungsaufwand. Diese Werte sind **Startwerte**.

### 2.4 Warum `compact` nur auf fünf Topics?

- `net.topology.node.v1`: letzter vollständiger Node-Zustand je `device_id`.
- `net.topology.link.v1`: letzter vollständiger Link-Zustand je stabiler `link_id`.
- `net.state.device.v1`: später konsolidierter Device-Snapshot je `device_id`.
- `net.state.interface.v1`: später konsolidierter Interface-Snapshot je `device_id|interface_id`.
- `net.health.component.v1`: letzter **publizierter** Health-Status je `component_id`; zusätzlich muss seine Gültigkeit zeitlich geprüft werden.

**Nicht kompaktieren:** rohe Interface-Messungen und gNMI-Partial-Updates mit Key nur `device|interface`: sonst würden verschiedene Metriken einander als neueste Records verdrängen. `net.health.heartbeat.v1` ist ein kurzlebiger Event-Stream mit `delete`.

> [!important] Alle 15 Topic-Namen anlegen heißt **nicht**, dass alle Komponenten bereits existieren.
> Insbesondere State Builder, Health Monitor, Validator, Verifier und RouteNet-Anbindung können später implementiert werden. In Kafbat erscheinen die Topics vorerst teilweise leer.

---

## 3. Backup und NUC1-Vorprüfung

**Alle folgenden Befehle auf NUC1, sofern nicht ausdrücklich „Heim-PC“ angegeben.**

### Schritt 3.1 — In das vorhandene Projekt wechseln

```bash
ssh -i .ssh/id_ed25519 ubuntu@172.20.202.41
cd /srv/kafka44
pwd
sudo docker compose ps
sudo docker exec kafka44 /opt/kafka/bin/kafka-topics.sh --bootstrap-server 172.20.202.41:9092 --list
```

Wenn du bereits per SSH verbunden bist, entfällt natürlich der erste Befehl.

### Schritt 3.2 — Aktuelle Compose-Datei und Kafka-Zustand sichern

```bash
cd /srv/kafka44
sudo cp -a compose.yaml "compose.yaml.backup.$(date -u +%Y%m%dT%H%M%SZ)"
sudo docker compose config > "${HOME}/kafka-compose-resolved-$(date -u +%Y%m%dT%H%M%SZ).yaml"
sudo docker image inspect apache/kafka:4.4.0 --format '{{index .RepoDigests 0}}' || true
sudo docker compose ps
```

> [!warning] Konfigurations-Snapshot auf sensible Daten prüfen
> Der mit `docker compose config` erzeugte Snapshot kann künftig Kennwörter enthalten. Nicht unkontrolliert veröffentlichen oder in Git pushen. Das Beispiel speichert ihn im Home-Verzeichnis, nicht im öffentlichen Dokumentationsordner.

### Schritt 3.3 — SSD, Container und Netz prüfen

```bash
findmnt -T /srv/kafka44/data
df -h /srv/kafka44/data
sudo du -sh /srv/kafka44/data
sudo ss -lntp | grep -E ':(9092|9093|8081)\b' || true
sudo docker inspect kafka44 --format '{{.HostConfig.NetworkMode}}'
sudo docker inspect kafka44 --format '{{range .Mounts}}{{.Source}} -> {{.Destination}}{{println}}{{end}}'
sudo docker exec kafka44 id
```

Erwartet: `host` als Netzwerkmodus und Bind-Mount `/srv/kafka44/data -> /var/lib/kafka/data`. Die SSD sollte genug freien Platz behalten; für Lasttests ausreichend Reserve einplanen (z. B. **mindestens 20–30 %**, als praktische Faustregel, nicht als Kafka-Vorschrift).

### Schritt 3.4 — Noch keine vorhandenen Topics löschen

Dein Test-Topic `thesis-test` und eventuelle Kafka-Interntopics (`__consumer_offsets`, etc.) dürfen existieren. Unser Skript **löscht nichts** und verwaltet ausschließlich die festgelegten `net.*`-Topics.

---

## 4. Broker: Auto-Topic-Creation ausschalten

### Schritt 4.1 — `compose.yaml` öffnen

```bash
cd /srv/kafka44
sudo nano compose.yaml
```

Im Service `kafka:` unter `environment:` **genau diese zusätzliche Zeile** einfügen:

```yaml
    environment:
      # ... deine bestehenden Kafka-Variablen unverändert lassen ...
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
```

**Wichtig:** Die obige Zeile ist **ein Ausschnitt**, nicht die vollständige Compose-Datei. Bestehende Werte (z. B. `CLUSTER_ID`, Listener, `KAFKA_LOG_DIRS`) beibehalten; keinen zweiten `environment:`-Block anlegen.

### Schritt 4.2 — Compose-Syntax prüfen

```bash
cd /srv/kafka44
sudo docker compose config --quiet
sudo docker compose config | grep -A2 'KAFKA_AUTO_CREATE_TOPICS_ENABLE'
```

### Schritt 4.3 — Nur Kafka-Service neu erstellen

```bash
sudo docker compose up -d --no-deps kafka
sudo docker compose ps
sudo docker compose logs --tail=80 kafka
```

Compose erkennt die geänderte Environment-Konfiguration und erstellt den Kafka-Container bei Bedarf neu. Das ist **ein geplanter kurzer Neustart**, keine Neuformatierung. Der Bind-Mount bleibt erhalten. **Nicht** `docker compose down -v` oder Datenverzeichnis löschen.

Wenn ein Container nicht startet, zuerst die Logs prüfen. Nicht hektisch mehrere Konfigurationen zugleich ändern.

### Schritt 4.4 — Tatsächlich gesetzten Wert prüfen

```bash
sudo docker exec kafka44 sh -c \
  'grep -E "^auto.create.topics.enable=" /opt/kafka/config/server.properties'
```

Soll: `auto.create.topics.enable=false`. Falls die Datei an diesem Pfad nicht existiert: `sudo docker exec kafka44 sh -c 'find /opt/kafka -name server.properties -print'` und die tatsächlich verwendete Konfigurationsdatei prüfen. Außerdem in Compose verifizieren, dass die Environment-Variable beim Container angekommen ist:

```bash
sudo docker inspect kafka44 --format '{{range .Config.Env}}{{println .}}{{end}}' \
  | grep 'KAFKA_AUTO_CREATE_TOPICS_ENABLE'
```

**Auswirkung:** Ein Tippfehler in einem Producer-Topic erzeugt nicht stillschweigend ein neues Topic. Admin-Operationen (`kafka-topics.sh --create`, Kafbat-Admin) können Topics weiterhin absichtlich anlegen. Producer müssen `UNKNOWN_TOPIC_OR_PARTITION` bzw. Timeout-/Metadatenfehler sichtbar loggen.

> [!note] Für reproduzierbare Experimente
> Den festen Zustand von `auto.create.topics.enable=false` vor jeder Messkampagne dokumentieren. Diese Broker-Option erfordert einen Neustart, da sie in Kafka 4.4 als `read-only` konfiguriert ist.

---

## 5. Topic-Dateien installieren

Wir trennen **Sollzustand** von der Ausführungslogik:

```text
/srv/kafka44/
├── compose.yaml
├── data/                           # Kafka-Daten: NICHT mit Git versionieren
├── topics/
│   └── topics.tsv                  # Sollzustand für 15 Topics
├── scripts/
│   └── init-topics.sh              # --check / --apply
├── benchmarks/                     # später Messlogs/Metadaten
└── old-native-reference/           # vorhandene alte Kafka-Konfiguration
```

### Schritt 5.1 — Verzeichnisse anlegen

```bash
sudo install -d -m 755 /srv/kafka44/topics /srv/kafka44/scripts /srv/kafka44/benchmarks
```

### Schritt 5.2 — Dateien übertragen

Die Dokumentation wird zusammen mit einem ZIP mit `topics.tsv`, `init-topics.sh` und `kafka_e2e_probe.py` bereitgestellt.

**Auf deinem Heim-PC** (wo auch dein privater SSH-Key liegt): ZIP lokal entpacken und den Ordner `kafka_ndt_kit` nach NUC1 kopieren:

```bash
scp -i .ssh/id_ed25519 -r kafka_ndt_kit ubuntu@172.20.202.41:~/
```

**Auf NUC1:**

```bash
sudo install -m 644 ~/kafka_ndt_kit/topics.tsv /srv/kafka44/topics/topics.tsv
sudo install -m 755 ~/kafka_ndt_kit/init-topics.sh /srv/kafka44/scripts/init-topics.sh
sudo install -m 644 ~/kafka_ndt_kit/kafka_e2e_probe.py /srv/kafka44/benchmarks/kafka_e2e_probe.py
```

Alternativ kannst du die **vollständigen Dateiinhalte im Anhang** dieser Obsidian-Notiz kopieren. Das ist nützlich, wenn du nur eine `.md` speichern möchtest.

### Schritt 5.3 — Topic-Manifest vor dem Anlegen bewusst prüfen

```bash
cat /srv/kafka44/topics/topics.tsv
awk -F'|' '$1 !~ /^#/ && NF >= 3 {print $1, "partitions=" $2, "cleanup=" $3}' /srv/kafka44/topics/topics.tsv
```

Syntax einer Zeile:

```text
Topic|Partitionen|Cleanup|retention.ms|retention.bytes|segment.ms|segment.bytes
```

`-` bedeutet: **Für diese Einstellung keinen Topic-Override anlegen**. Das verwenden wir bei reiner Compaction für die delete-spezifischen Einstellungen. Es heißt nicht „unendlich viele Daten für alle Event-Topics“. Bei `compact` bleibt der letzte Wert je Key logisch erhalten, solange er nicht durch einen Tombstone gelöscht wird und keine andere Cleanup-Policy aktiv ist.

> [!warning] Vor einer Änderung der vorläufigen Werte
> Wenn du `topics.tsv` **vor dem ersten Apply** anpasst, erstellt das Skript die neuen Werte. Wenn Topics **bereits existieren**, erkennt es eine Abweichung und verändert bestehende Einstellungen **nicht** automatisch. Das verhindert versehentliche Datenverluste durch eine zu kurze neue Retention.

---

## 6. Init-Skript ausführen und testen

### Verhalten des Skripts

| Aufruf | Wirkung |
|---|---|
| `--check` | Verbindet sich mit Kafka, prüft vorhandene Topics/Overrides, schreibt **nichts** |
| `--apply` | Erstellt **nur fehlende** Topics mit ihren individuellen Einstellungen; prüft bereits existierende |
| Noch einmal `--apply` | Keine Neuanlage, wenn alle Topics bereits richtig bestehen: **idempotent** |
| Konfigurations-Drift | Meldet `DRIFT` und endet mit Exitcode `2`; ändert **keine** bestehenden Settings |
| Nicht aufgeführte Topics | Werden ignoriert, nicht gelöscht |
| Verlust des Kafka-Datenverzeichnisses | Nach Wiederaufbau des Brokers können Topics wieder angelegt werden; **Nachrichten bleiben verloren**, falls kein echtes Backup vorliegt |

Das Skript verwendet **die Kafka-CLI im laufenden Container**. Es benötigt auf NUC1 nur Bash, `sudo` und Docker; kein `pip`, kein `jq`, kein neuer Client-Daemon.

### Schritt 6.1 — Shell-Syntax lokal prüfen

```bash
cd /srv/kafka44
bash -n scripts/init-topics.sh
```

### Schritt 6.2 — Read-only Check

```bash
bash scripts/init-topics.sh --check
```

Beim allerersten Lauf erscheinen voraussichtlich `MISSING net...`-Zeilen. **Exitcode 2 ist dann beabsichtigt**, weil noch Topics fehlen.

### Schritt 6.3 — Topics anlegen

```bash
bash scripts/init-topics.sh --apply
```

Erwartete Statuszeilen:

```text
CREATE  net.telemetry.device.v1 (...)
OK      net.telemetry.device.v1 (...)
...
Summary: checked=15 ok=15 created=15 deviations=0
```

Wenn bereits Topics existieren, ist `created` kleiner. Wenn der Broker nicht erreichbar ist, beendet das Skript den Lauf **ohne Topic-Erstellung**.

### Schritt 6.4 — Nochmal Check

```bash
bash scripts/init-topics.sh --check
```

Erwartung:

```text
Summary: checked=15 ok=15 created=0 deviations=0
```

Das ist der gewünschte Nachweis, dass ein Wiederholungslauf weder alle Topics erneut erstellt noch bestehende Konfiguration unbemerkt ändert.

### Schritt 6.5 — Einzelne Topics ansehen

```bash
sudo docker exec kafka44 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 172.20.202.41:9092 --list

sudo docker exec kafka44 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 172.20.202.41:9092 \
  --describe --topic net.flow.sample.v1

sudo docker exec kafka44 /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server 172.20.202.41:9092 \
  --entity-type topics --entity-name net.flow.sample.v1 --describe
```

Unter Kafbat UI per vorhandenem SSH-Tunnel (`http://localhost:8081`) die Topic-Liste prüfen.

### Schritt 6.6 — Semantik der Compaction separat testen (optional)

Nicht mit einem produktiven State-Topic testen, sondern bei Bedarf ein **explizit erzeugtes** Test-Topic nutzen. Compaction ist asynchron: Mehrere Versionen desselben Keys sind kurzfristig normal. **Niemals** erwarten, dass Kafka nach jeder Nachricht sofort nur einen einzigen Record pro Key hält. `null`-Values als Tombstones werden nur mit passenden Serializern und Formatierungen korrekt erzeugt.

### Schritt 6.7 — Vorhandene Topic-Settings später bewusst ändern

**Beispiel: nur nach einer bewussten Entscheidung** die Retention eines bestehenden Topics ändern:

```bash
sudo docker exec kafka44 /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server 172.20.202.41:9092 \
  --entity-type topics --entity-name net.telemetry.device.v1 \
  --alter --add-config retention.ms=604800000
```

Vorher Sollwert in `topics.tsv` festlegen, bestehende Daten-/Retention-Auswirkung prüfen und die Änderung dokumentieren. **Keine automatische Verringerung von Partitionen** (Kafka unterstützt das nicht). `--apply` nimmt diese bestehenden Config-Änderungen bewusst **nicht** vor.

---

## 7. Keys, Header, Formate und Compaction

### 7.1 Key-Regeln pro Topic

| Klasse | Vorläufiger Key | Begründung |
|---|---|---|
| Device Telemetry | `device_id` | Ordering pro Gerät |
| Interface Telemetry | `device_id|interface_id` | Ordering pro Interface |
| Flow Sample | `device_id|flow_hash`, **falls technisch sinnvoll generierbar** | Ordering pro Flow/Beobachtungspunkt; Hot-Key-Risiko prüfen |
| Topology Node | `device_id` | Compaction pro Node |
| Topology Link | deterministische `link_id` | Compaction pro Link; Richtung definieren |
| Device State | `device_id` | später vollständiger Snapshot |
| Interface State | `device_id|interface_id` | später vollständiger Snapshot |
| Control Intent | `target_scope` | Folge von Intents pro Zielbereich |
| Control Command | `target_device` | Reihenfolge pro Gerät; in V1 ohnehin eine Partition |
| Result / Verification | `command_id` | Zuordnung zum Befehl |
| Heartbeat / Component Health | `component_id` | Status pro Dienst/Instanz |
| Experiment | `experiment_id` | Events eines Runs |
| DLQ | `event_id` bzw. Original-Event-ID | Fehleridentifikation |

**Achtung:** Die Schlüssel für Telegraf und GoFlow2 sind **Zielverträge**, noch keine geprüfte Eigenschaft der tatsächlich laufenden Producer. Wir prüfen die realen Tags/Felder und ihre Key-Konfiguration, bevor wir Ordering oder Partitionierung als korrekt annehmen.

### 7.2 Keine erzwungene Formatumwandlung in V1

| Quelle | Vorgehen |
|---|---|
| Telegraf | Bestehendes tatsächlich konfiguriertes `data_format` (häufig Influx Line Protocol, alternativ JSON) untersuchen; nicht blind umstellen |
| GoFlow2 | Vorhandene `-format`-Einstellung ermitteln; `bin` = Protobuf, JSON ist auch möglich |
| NDT / Validator / Ryu | Noch offen; erst Schnittstellen ermitteln |

Kafka speichert **Bytes**. Verschiedene Topics dürfen verschiedene Formate haben. Der Consumer muss den Decoder kennen. **Keine Protobuf-Normalisierung nur um des Formats willen**, solange die Datenquelle bereits korrekt liefert.

### 7.3 gNMI Partial Updates sind okay

Ein gNMI-Update kann nur ein Feld enthalten, z. B. `in_octets`. Ein späterer NDT-Consumer kann es in sein internes vollständiges Objekt einpflegen. Für die spätere Snapshot-/State-Traffic-Schicht müssen wir aber unterscheiden: „nicht gesendet“ vs. `0`, verspätetes Update vs. neuerer Zustand, Delete-Update vs. gültiger alter Wert. Bei gNMI-`ON_CHANGE` ist **kein Update** nicht automatisch **Störung**.

### 7.4 Drei Zeiten und Versionsinformationen

Für reproduzierbare Messungen bevorzugen wir, sofern verfügbar:

- `source_timestamp_ns`: Zeitpunkt am Switch / in der Datenquelle.
- `collector_timestamp_ns`: wann Telegraf/GoFlow2 den Wert erhielt.
- `producer_timestamp_ns`: wann die Anwendung an Kafka übergab.
- Kafka Record Timestamp / Offset: Metadaten beim Broker.

**Nicht** alle Zeitstempel sind automatisch in jeder vorhandenen Nachricht vorhanden. Fehlt einer, dokumentieren wir das, statt ihn rückwirkend zu erfinden. Für hostübergreifende One-Way-Latenzen Uhrensynchronisation (NTP/PTP) kontrollieren.

### 7.5 Key und Payload getrennt von `event_type`

`event_type` im Header hat **keine eigene Compaction-Identität**. Wenn mehrere Metriken mit Key `SW01` in ein `compact`-Topic geschrieben werden, kann langfristig nur der letzte Record für `SW01` übrig bleiben. Deshalb nur **vollständige** State-Objekte in die späteren `net.state.*`-Topics schreiben oder pro Metrik eigene Keys verwenden (falls Konzept geändert wird).

---

## 8. Telegraf/gNMI anschließen

> [!important] Hier bewusst zuerst **Bestandsaufnahme**, dann minimale Änderung
> Wir kennen aus dem Projekt noch nicht die vollständige **laufende** Telegraf-Konfigurationsdatei, die aktiven `inputs.gnmi`-Subscriptions und ob Telegraf bereits andere Outputs/Produktionsziele bedient. Die folgenden Schritte sind deshalb eine **prüfbare Vorgehensweise** mit **Beispiel-Konfiguration**; keine ungetestete 1:1-Änderung an einem laufenden Collectorsystem.

### Schritt 8.1 — Wo läuft Telegraf?

Auf dem betreffenden Collector-Host (möglicherweise NUC1 oder einem anderen Server):

```bash
hostname
command -v telegraf && telegraf --version || true
sudo systemctl status telegraf --no-pager || true
sudo systemctl cat telegraf || true
sudo docker ps --format 'table {{.Names}}\t{{.Image}}\t{{.Status}}' | grep -i telegraf || true
```

Konfigurationspfade aus dem Service bzw. den Container-Volumes ablesen. **Vor dem Teilen von Auszügen Zugangsdaten, Tokens und Switch-Kennwörter entfernen.**

### Schritt 8.2 — gNMI-Subscriptions und Output identifizieren

Für eine Installation mit `/etc/telegraf/telegraf.conf`:

```bash
sudo grep -nE '^\s*\[\[inputs\.gnmi\]\]|^\s*\[\[outputs\.|^\s*data_format\s*=|^\s*topic\s*=|^\s*brokers\s*=' /etc/telegraf/telegraf.conf
```

Wenn `/etc/telegraf/telegraf.d/*.conf` mitgeladen werden, diese Dateien ebenfalls prüfen. Notieren:

- Geräte-/Management-Endpunkte und Subscription-Namen (Secrets nicht kopieren),
- gNMI-Paths, Sample-Intervalle, `ON_CHANGE`/`SAMPLE`,
- vorhandene Measurement-Namen und Tags (`device_id`, `interface_id`, `host` etc.),
- **bestehende** Outputs und deren `data_format`.

### Schritt 8.3 — NUC1 aus dem Collector erreichen

**Auf dem Telegraf-Host**, nicht nur auf NUC1:

```bash
nc -vz 172.20.202.41 9092
```

Fehlt `nc`, alternative Netzdiagnose verwenden. **`network_mode: host` bedeutet nicht**, dass fremde Hosts ohne Routing/Firewall-Regeln den Broker erreichen. Wichtig: Kafka meldet Clients über `advertised.listeners` wieder `172.20.202.41:9092` zurück; dieser Endpoint muss vom Producer-Host erreichbar sein.

### Schritt 8.4 — Topic-Routing nicht überstürzen

Ziel:

```text
Device-Messungen    → net.telemetry.device.v1
Interface-Messungen → net.telemetry.interface.v1
```

Wie sich die beiden Klassen in Telegraf unterscheiden, hängt von `inputs.gnmi` und der realen Konfiguration ab. Es gibt zwei typische Varianten:

1. **Separate `[[outputs.kafka]]`-Blöcke mit passenden Filtern** nach tatsächlichen Measurement-Namen/Tags.
2. `topic_tag`, wenn ein bereits vorhandenes oder vorab gesetztes Tag den erlaubten Zieltopic-Namen enthält.

Der Output unterstützt `topic`, `topic_tag`, `routing_tag` und `data_format`. Ein **nicht vorhandenes** `routing_tag` erzeugt nicht automatisch `device_id|interface_id`: Key-Aufbereitung eventuell später über vorhandene Telegraf-Prozessoren oder einen Adapter ergänzen.

### Schritt 8.5 — Minimale Kafka-Output-Vorlage (erst nach Bestandsaufnahme)

```toml
# Beispiel, NICHT ungeprüft in eine produktive telegraf.conf kopieren!
# Hier wird ausschließlich der Ziel-Broker und ein Topic illustriert.
[[outputs.kafka]]
  brokers = ["172.20.202.41:9092"]
  topic = "net.telemetry.interface.v1"
  # data_format = "influx"  # nur setzen, wenn das absichtlich dein gewünschtes Format ist
  # routing_tag = "kafka_key" # NUR setzen, wenn das Tag vorher wirklich existiert
  # namepass = ["<tatsaechlicher-interface-measurement-name>"]
```

> [!danger] Ohne Filter werden ggf. **alle** an diesen Output gelieferten Telegraf-Metriken in das Interface-Topic geschrieben. Die Vorlage ist deshalb **nicht** direkt die fertige Device-/Interface-Routing-Konfiguration. Ebenso können mehrere aktive Outputs die Daten parallel an mehrere Ziele schicken — zunächst klären, ob das erwünscht ist.

### Schritt 8.6 — Zuerst auf Testhost / kontrolliert testen

```bash
# Nur wenn die tatsächliche Telegraf-Konfiguration bekannt ist:
# telegraf --config /pfad/zur/geprueften.conf --test
```

`--test` eignet sich nur bedingt für lang laufende Streaming-Inputs: Es zeigt nicht unbedingt deren komplettes Verhalten. Besser nach kontrollierter Aktivierung Logs und die neuen Records in Kafbat prüfen. Produktive Konfiguration vorher sichern, Telegraf-Neustart planen und bei Fehlern gezielt zurückrollen.

**Abnahmekriterien:** richtige Topics, erwartetes Format, Nachrichtenrate, Gerät/Interface im Payload, Key vorhanden oder Lücke dokumentiert, keine stillen Producer-Fehler.

---

## 9. GoFlow2/sFlow anschließen

### Schritt 9.1 — Bestehende Instanz finden

Auf dem tatsächlichen GoFlow2-Host:

```bash
command -v goflow2 && goflow2 -h 2>&1 | head -80 || true
pgrep -af 'goflow2' || true
sudo systemctl status goflow2 --no-pager || true
sudo systemctl cat goflow2 || true
sudo docker ps --format 'table {{.Names}}\t{{.Image}}\t{{.Status}}' | grep -i goflow || true
```

Nicht einfach eine zweite GoFlow2-Instanz auf denselben UDP-Ports starten: Standardmäßig lauscht GoFlow2 u. a. auf **UDP/6343 für sFlow** und **UDP/2055 für NetFlow/IPFIX**; ein Portkonflikt oder veränderte Datenflussrichtung könnte die Experimente stören.

### Schritt 9.2 — Tatsächliches Ausgabeformat feststellen

Aus Prozessparametern, Compose-Datei oder systemd-Unit ablesen:

- `-transport=...` bzw. Transport-Konfiguration,
- `-transport.kafka.brokers=...`,
- `-transport.kafka.topic=...`,
- `-format=bin` (binäres Protobuf) oder anderes Ausgabeformat,
- Kafka Key/Formatter, falls konfiguriert,
- ggf. bestehende Mapping-Dateien / Enrichment.

Die offizielle GoFlow2-Dokumentation zeigt Kafka-Transport mit `-transport=kafka`, Broker- und Topic-Optionen und `-format=bin` für Protobuf. **Die von dir verwendete Binary-Version/CLI prüfen, bevor Parameter kopiert werden.**

### Schritt 9.3 — Beispiel für eine **gezielt umgestellte** bestehende GoFlow2-Instanz

```bash
# Beispiel aus der GoFlow2-CLI-Semantik; kein blindes Startkommando!
# Vorher existierende Service-Parameter, Listener, Mapping und Berechtigungen übernehmen.
./goflow2 \
  -transport=kafka \
  -transport.kafka.brokers=172.20.202.41:9092 \
  -transport.kafka.topic=net.flow.sample.v1 \
  -format=bin
```

**Nicht** als zweite parallele Instanz auf produktivem UDP/6343 ausführen. Stattdessen vorhandene Servicekonfiguration mit Sicherung ändern und kontrolliert neu starten.

> [!warning] Flow-Key nicht voraussetzen
> Laut GoFlow2-Dokumentation ist die Verteilung ohne konfigurierte Kafka-Key-Strategie standardmäßig **randomisiert**. `-format=bin` und korrektes Topic bedeuten **noch nicht**, dass der Key `device_id|flow_hash` gesetzt ist. Das ist eine spätere, separate Entscheidung und ggf. Format-/Formatter-Konfiguration. Für erste Rohdaten-Einspeisung mit `delete` ist ein fehlender Key akzeptabel, aber bei per-Flow-Ordering zu dokumentieren.

### Schritt 9.4 — Daten prüfen

```bash
sudo docker exec kafka44 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 172.20.202.41:9092 --describe \
  --topic net.flow.sample.v1
```

Kafbat UI → Topics → `net.flow.sample.v1` → Messages und Partitions/Offsets. Bei binären Protobuf-Bytes kann die UI ohne passendes Schema nur Rohdaten/Hex anzeigen. **Nicht** die rohe Binary-Ausgabe unkontrolliert über einen textbasierten Console-Consumer interpretieren; Newlines und nicht druckbare Bytes können die Anzeige verfälschen.

Messen und notieren: Records/s, ungefähr Bytes/Record, Partitionsverteilung, Broker-Diskwachstum, Producer-Fehlermeldungen, sFlow-UDP-Verluste, Sampleraten.

---

## 10. Heartbeats und Health-Konzept

**Vorbereitet, in V1 nicht zwingend aktiv.** Zwei Topics:

```text
net.health.heartbeat.v1   cleanup.policy=delete   retention ~24h
net.health.component.v1   cleanup.policy=compact
```

```mermaid
flowchart LR
    C[Service / Component] -->|Heartbeat alle X Sekunden| H[net.health.heartbeat.v1]
    H --> M[Später: Health Monitor]
    M -->|HEALTHY, DEGRADED, STALE, FAILED, UNKNOWN| S[net.health.component.v1]
    S --> N[NDT / Grafana-Integration]
```

### Heartbeat-Entwurf

```json
{
  "component_id": "collector:goflow2-nuc1",
  "status_hint": "RUNNING",
  "sent_at": "2026-11-25T12:00:00Z",
  "sequence": 314,
  "heartbeat_interval_ms": 5000
}
```

**Nur ein Beispiel für spätere eigene Services**, keine Behauptung, dass GoFlow2 oder Telegraf dieses Format nativ publizieren. Key `component_id`.

### Auswertung durch Health Monitor oder Grafana-nahe Pipeline

**Nicht** einfach immer den letzten gespeicherten `HEALTHY`-Wert als „aktuell gesund“ anzeigen! Beispielregel für einen Heartbeat alle 5 s (illustrativ):

- `last_seen_age <= 10 s`: `HEALTHY`,
- `10 s < age <= 20 s`: `DEGRADED`,
- `age > 20 s`: `STALE`,
- eindeutiger aktiver Check fehlgeschlagen: `FAILED`,
- noch kein verwertbares Signal: `UNKNOWN`.

Der Monitor kann bei Änderungen neue Records mit **demselben** `component_id`-Key in `net.health.component.v1` schreiben. Zusätzlich sollte jeder Viewer die zeitliche Gültigkeit selbst auswerten: Auch der Monitor kann ausfallen. **Grafana benötigt dafür eine geeignete Datenquelle/Exporter oder einen eigenen Consumer; Grafana liest nicht automatisch Kafka-Topics als frei konfigurierbare Streaming-Datenbank.**

**Monitoring-Hierarchie:**

1. **Service lebendig?** Heartbeat oder Prozess-/HTTP-Check.
2. **Collector bekommt Daten?** gNMI-Subscription/UDP-Empfang und `last_data_age`.
3. **Kafka liefert?** Broker-Verfügbarkeit, Producer-Fehler, Consumer-Lag.
4. **State aktuell?** Freshness pro Metrik/Interface; `ON_CHANGE` nicht wie SAMPLE behandeln.
5. **Closed Loop erfolgreich?** `INTENT → COMMAND → RESULT → VERIFICATION` und Timeouts mit Correlation-ID.

> [!important] Kafka-Ausfall
> Wenn Kafka komplett nicht erreichbar ist, kann der Kafka-basierte Health Monitor keinen `FAILED`-Status mehr in Kafka publizieren. **Externer Broker-Check** (z. B. Prometheus/JMX/Host-Monitoring) bleibt erforderlich. Einen solchen Check können wir später ergänzen.

---

## 11. Unabhängige Kafka-Benchmarks

Ziel: **zunächst den Kafka-Transport selbst untersuchen**, ohne RouteNet zu kennen. Später kommt die vollständige Control- und Verification-Latenz hinzu.

### 11.1 Messgrößen

- Producer-Durchsatz in Records/s und MiB/s,
- Producer-Acknowledgement-Latenz (p50/p95/p99, soweit Tool liefert),
- **Producer→Kafka→Consumer**-Latenz (separater Probe, siehe unten),
- sFlow-ähnliche Last während kleiner Control-Testnachrichten,
- Consumer-Lag, Speicherwachstum, CPU, JVM-Heap, Page Cache, I/O-Wartezeit,
- Disk-Auslastung und mögliche UDP-Verluste **upstream** bei echtem GoFlow2.

**Verzögerungen nicht vermischen:** Producer-ACK-Latenz ist nicht die gleiche Messgröße wie Consumer-Empfang, und beides ist nicht die vollständige `NDT → Switch → gNMI → Verifier`-Zeit.

### 11.2 Zwei dedizierte Benchmark-Topics manuell anlegen

**Nicht** die produktiven Telemetrie-/Control-Topics fluten. Für die Messung erstellen wir zwei **zusätzliche, ausdrücklich verwaltete temporäre Topics**. Damit hat die Grundarchitektur **15** Topics; im Benchmark können **17** sichtbar sein. Das widerspricht nicht der deaktivierten Auto-Creation.

```bash
sudo docker exec kafka44 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 172.20.202.41:9092 --create --if-not-exists \
  --topic bench.flow.v1 --partitions 4 --replication-factor 1 \
  --config cleanup.policy=delete \
  --config retention.ms=3600000 \
  --config retention.bytes=1073741824 \
  --config segment.ms=900000

sudo docker exec kafka44 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 172.20.202.41:9092 --create --if-not-exists \
  --topic bench.control.v1 --partitions 1 --replication-factor 1 \
  --config cleanup.policy=delete \
  --config retention.ms=3600000 \
  --config retention.bytes=268435456 \
  --config segment.ms=900000
```

Bei Wiederholung `--if-not-exists` verhindert einen Creation-Fehler; es ist **keine Drift-Prüfung** für Benchmark-Topics. Nicht denselben Benchmark-Namen für unvereinbare Konfigurationen verwenden.

### 11.3 Erster Producer-Durchsatztest (nur Funktionstest)

```bash
sudo docker exec kafka44 /opt/kafka/bin/kafka-producer-perf-test.sh \
  --topic bench.flow.v1 \
  --num-records 100000 \
  --record-size 256 \
  --throughput 5000 \
  --producer-props \
    bootstrap.servers=172.20.202.41:9092 \
    acks=all \
    linger.ms=5 \
    compression.type=none
```

Das erzeugt 100.000 synthetische Nachrichten von 256 Bytes bei einem Soll-Maximum von ca. 5.000 Records/s. Das Tool berichtet typischerweise Durchsatz und Producer-Latenzen. **Beachte:** Hier läuft der Lastgenerator *im Kafka-Container auf demselben Host* und verbraucht zusätzliche CPU/RAM. Das ist ein **Smoke Test**, **kein sauber isolierter Benchmark** deiner Thesis.

Für belastbare Vergleiche Lastgenerator auf **separater Maschine** ausführen, Versionsstände dokumentieren und Netzwerkpfad/CPU-Auslastung kontrollieren. Ein eigenständiger Kafka-Client kann dabei weiterhin `172.20.202.41:9092` nutzen.

### 11.4 Producer→Consumer-RTT-Test

Der mitgelieferte `kafka_e2e_probe.py` erzeugt jeweils **eine Nachricht**, wartet auf die Broker-Bestätigung und den Empfang durch einen separaten Consumer derselben Probe und misst mit `perf_counter_ns()` auf **einem Host**. Das umgeht hostübergreifende Uhrensynchronisation, enthält jedoch Client- und Roundtrip-Overhead. Das Ergebnis ist **keine reine Kafka-One-Way-Latenz** und **keine physische Switch-Verification**.

Auf einem **Client-Host**, idealerweise getrennt von NUC1:

```bash
python3 -m venv ~/venvs/kafka-probe
source ~/venvs/kafka-probe/bin/activate
python -m pip install confluent-kafka
python kafka_e2e_probe.py --broker 172.20.202.41:9092 \
  --topic bench.control.v1 --messages 500
```

Die `confluent-kafka`-Version mit `python -m pip freeze` dokumentieren. `kafka_e2e_probe.py` liegt im ZIP; du kannst es vom Heim-PC verwenden, sofern dieser NUC1:9092 tatsächlich erreicht. Dein **SSH-Tunnel nur für Kafbat UI** routet **nicht automatisch Kafka-Port 9092**. Auf NUC1 lokal funktioniert der Probe ebenfalls, aber ohne saubere Lastgenerator-Isolation.

### 11.5 Testmatrix für die Masterarbeit

| Szenario | Last | Messung |
|---|---|---|
| A — Idle | Keine zusätzliche Flow-Last | Control-Probe p50/p95/p99 |
| B — Low | z. B. 1.000 Flow-Records/s | Control-Probe und Durchsatz |
| C — Medium | z. B. 5.000 Flow-Records/s | dito |
| D — High | z. B. 20.000 Flow-Records/s | dito + Systemressourcen |
| E — Burst | Kurze Spitzen über Grundlast | besonders p99, Lag, Drops |

**Beispielraten, keine bekannten QFX-Datenraten.** Erst sicherstellen, dass der Generator und die SSD die Rate verkraften. Pro Szenario mehrere Wiederholungen und möglichst Warm-up; Ergebnisse niemals nur aus einer Einzelmessung ableiten. Für sFlow später auch **echte** Traffic-Profile mit TRex verwenden.

Messablauf pro Durchgang:

1. Konfiguration/Versionen fixieren, Uhrensynchronisation dokumentieren.
2. Kafbat UI für saubere Runs bei Bedarf stoppen: `sudo docker compose stop kafka-ui` (Kafka bleibt online).
3. Idle-Baseline messen.
4. Flow-Lastgenerator auf separatem Host starten; gewünschten Lastzustand prüfen.
5. Gleichzeitig Control-Probe laufen lassen.
6. Broker-/Client-/Disk-/CPU-Metriken und Fehlerraten speichern.
7. Gleiches Experiment mehrfach wiederholen.
8. Kafbat UI nach Abschluss wieder starten: `sudo docker compose start kafka-ui`.

**Achtung:** Zwei getrennte Container auf NUC1 hätten zwar getrennte Prozesse, aber **dieselbe CPU, Disk und Netzwerkressourcen**. Bessere wissenschaftliche Isolation kommt durch einen externen Generator, nicht allein durch zusätzliche Container.

### 11.6 Einfache Ressourcenüberwachung

```bash
sudo docker stats kafka44 kafka-ui
# in einem zweiten Terminal:
vmstat 1
# falls installiert:
iostat -xz 1
# Plattenbelegung:
df -h /srv/kafka44/data
sudo du -sh /srv/kafka44/data
```

`docker stats` und Systemmonitoring selbst erzeugen etwas Overhead. Konstante Messmethodik und Samplingintervalle verwenden.

### 11.7 Temporäre Benchmark-Topics aufräumen

Nur nach dem Speichern relevanter Ergebnisse und **nur wenn sicher**, dass keine Daten mehr benötigt werden:

```bash
# Gefährlich für die BENCHMARK-Daten! Nur manuell und bewusst ausführen:
# sudo docker exec kafka44 /opt/kafka/bin/kafka-topics.sh \
#   --bootstrap-server 172.20.202.41:9092 --delete --topic bench.flow.v1
# sudo docker exec kafka44 /opt/kafka/bin/kafka-topics.sh \
#   --bootstrap-server 172.20.202.41:9092 --delete --topic bench.control.v1
```

Das Init-Skript löscht diese Topics **nie**.

---

## 12. Crash / Restore / Reset

| Vorfall | Was normalerweise erhalten bleibt? | Vorgehen |
|---|---|---|
| Kafka-Prozess/Container stürzt ab | Topic-Daten und KRaft-Metadaten im Bind-Mount | Logs prüfen → Kafka neu starten → `--check` |
| Docker-Container wird neu erstellt | Bind-Mount bleibt | Container startet → `--check` |
| NUC1 rebootet | Disk bleibt, Docker `unless-stopped` startet i. d. R. neu | `docker compose ps` → `--check` |
| Eine Topic-Konfiguration wurde manuell verändert | Topic und Records bleiben, sofern Retention es zulässt | `--check` zeigt `DRIFT` → Änderung bewusst rückgängig machen/Manifest aktualisieren |
| Kafka-Datenverzeichnis vollständig verloren | **Daten und Metadaten weg** | Broker-Cluster nur nach bewusstem Recovery-Plan neu initialisieren; `--apply` stellt **nur** Topic-Struktur her |
| Broker/SSD dauerhaft defekt | Ohne externes Backup möglicherweise Datenverlust | Restore aus Backup oder bewusst leer neu aufbauen; NDT-State separat klären |

### Standard-Funktionstest nach einem Neustart

```bash
cd /srv/kafka44
sudo docker compose ps
sudo docker compose logs --tail=80 kafka
bash scripts/init-topics.sh --check
```

Wenn ein Topic fehlt und die Speicherung sonst intakt ist, kann `--apply` es anlegen. Für einen **vollständigen KRaft-Reset** ist dagegen der `CLUSTER_ID`/Storage-Formatierungszustand relevant; **nicht** einfach den Cluster-ID-Wert austauschen. Hier bewusst keine automatischen `rm -rf`-, `kafka-storage.sh format`- oder destruktiven Reset-Befehle.

---

## 13. Troubleshooting

| Symptom | Mögliche Ursache | Prüfung / Maßnahme |
|---|---|---|
| `UNKNOWN_TOPIC_OR_PARTITION` | Auto-Creation aus, Topic fehlt oder falscher Name | Topic-Name exakt prüfen, `--check` / `--apply` |
| `DRIFT retention.ms` | Jemand hat Topic-Override manuell geändert | Topic und Manifest vergleichen; nicht blind automatisieren |
| `DRIFT cleanup.policy` | Compaction/Delete falsch konfiguriert | Vor Änderung Datenverlust-/State-Semantik prüfen |
| `DRIFT partitions` | Andere Partitionszahl | Nicht per Init-Skript ändern; Partitionsänderung kann Key-Ordering beeinflussen |
| `Connection to node ... failed` | Firewall/Routing oder advertised Listener | Producer-Host → `172.20.202.41:9092` prüfen |
| Telegraf publiziert alles ins Interface-Topic | Output-Filter/`topic_tag` fehlt | Measurement-Namen/Tags prüfen, Routing korrigieren |
| Kafka Records ohne Key | `routing_tag` fehlt oder GoFlow2-Formatter random | Vorhandene Key-Strategie dokumentieren; dann bewusst ergänzen |
| GoFlow2 zeigt keine Flows | UDP-Export, Listener, Sampling, Interface/Firewall | sFlow-Port/Logs/Packet-Counters prüfen |
| Kafbat zeigt „unlesbare Zeichen“ | Binär-/Protobuf-Payload | Passendes Protobuf-Schema/Decoder statt Textansicht verwenden |
| SSD wächst stark | Hohe Rate, Retention gilt je Partition, Logsegmente | `df`, `du`, Offsets, Topic-Config, tatsächliche Raten prüfen |
| „HEALTHY“ trotz Service-Ausfall | Letzter compacted Record veraltet | `last_seen` + Gültigkeitsfenster prüfen; Monitor implementieren |
| Kafbat UI erreichbar, Kafka nicht | UI läuft, Broker down oder falsch beworben | `docker compose ps`, Kafka-Logs, advertised.listener |
| RTT plötzlich sehr hoch | CPU, Disk, JVM GC, Netz, Client-Rebalance, UI-Polling | identische Messbedingungen, Systemmetriken, Client-Logs |

---

## 14. Messprotokoll und Abnahme-Checkliste

### 14.1 Konfigurations-Snapshot je Experiment

Empfohlene Notizfelder je Run:

```yaml
experiment_id: exp-YYYY-MM-DD-001
utc_start: "..."
kafka_image: apache/kafka:4.4.0
kafka_image_digest: "..."
compose_git_commit: "..."
topics_manifest_commit: "..."
client_versions: "..."
producer_host: "..."
flow_profile: "..."
flow_target_records_per_second: "..."
control_probe_messages: 500
benchmark_tool: "..."
sampling_interval_s: 1
kafbat_running_during_measurement: false
ntp_sync_checked: false
notes: "..."
```

Keine erfundenen Werte übernehmen; tatsächliche Daten eintragen.

### 14.2 Abnahme

- [ ] Bestehende Kafka-Compose-Datei gesichert; persistentes Data-Directory unverändert.
- [ ] `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"` gesetzt und im Container verifiziert.
- [ ] Kafka-Broker und Kafbat laufen weiterhin.
- [ ] `/srv/kafka44/topics/topics.tsv` liegt auf NUC1.
- [ ] `/srv/kafka44/scripts/init-topics.sh` liegt auf NUC1.
- [ ] `--apply` erzeugt fehlende Topics ohne vorhandene zu überschreiben.
- [ ] `--check` bestätigt **15/15** Topics und meldet keine Drift.
- [ ] Nur State/Topology/Health-Status nutzen `compact`.
- [ ] Telegraf-Host und echte `inputs.gnmi`/`outputs.*`-Konfiguration identifiziert.
- [ ] Telegraf publiziert ausschließlich die für den jeweiligen Topic bestimmten Messungen.
- [ ] GoFlow2-Host und CLI/Transport/Format identifiziert.
- [ ] Flow-Records kommen im Topic an; Payload-Format und Key-Verhalten dokumentiert.
- [ ] Producer-Fehler und fehlende Topic-Namen werden sichtbar protokolliert.
- [ ] sFlow-Datenrate und SSD-Verbrauch gemessen, Retention-Grenzen bewertet.
- [ ] Separate Bench-Topics angelegt, Idle- und Flow-Lasttest durchgeführt.
- [ ] Messwerte **nicht** als vollständige NDT-Closed-Loop-Latenz bezeichnet.
- [ ] NDT-/RouteNet-Version und Integrationsschnittstelle als **offene Abhängigkeit** dokumentiert.
- [ ] Später: Heartbeat-Producer/Health Monitor und State Builder separat geplant.

### 14.3 Nach Rückkehr des NDT-Kollegen klären

1. Welche RouteNet-Variante läuft, wo läuft sie und wo liegt der Quellcode?
2. Welche Daten nimmt sie entgegen (Format, Topologie, Interface-/Queue-/Flow-Merkmale)?
3. Gibt es bereits einen internen, inkrementell aktualisierten State und Snapshot-/Replay-Mechanismus?
4. Gibt es bereits Kafka-Consumer, APIs oder Datenbankadapter?
5. Kann sie Intents erzeugen und wie sieht der Ryu-/Control-Pfad aus?
6. Sind die Zeitstempel und Korrelations-IDs für eine Closed-Loop-Messung verfügbar?

---

## 15. Referenzen

**Projektbasis:** Nutzerdatei `NDT_Kafka_Topic_Architecture_Obsidian.md`, Stand 25.11.2026. Deren Topic-Namen, Key-Konzept, zeitliche Retention und Closed-Loop-Aufteilung sind Ausgangspunkt; abweichende Start-Partitionszahlen und sFlow-Speicherobergrenzen sind in diesem Guide ausdrücklich als vorläufig markiert.

- [Apache Kafka 4.4 — Broker-Konfiguration](https://kafka.apache.org/44/configuration/broker-configs/) — u. a. `auto.create.topics.enable`.
- [Apache Kafka 4.4 — Topic-Konfiguration](https://kafka.apache.org/44/configuration/topic-configs/) — Cleanup, Retention und Segment-Parameter.
- [Apache Kafka 4.4 — Grundlegende Admin-Operationen](https://kafka.apache.org/44/operations/basic-kafka-operations/) — Topic-Erstellung und `kafka-configs`.
- [Apache Kafka 4.4 — Docker](https://kafka.apache.org/44/getting-started/docker/) — offizielles Kafka-Image.
- [Telegraf `outputs.kafka`](https://docs.influxdata.com/telegraf/v1/output-plugins/kafka/) — Broker, Topic, Topic-Tag, Routing-Tag, Ausgabeformat.
- [GoFlow2 — README](https://github.com/netsampler/goflow2/blob/main/README.md) — Kafka-Transport, Protobuf und CLI-Optionen.
- [Apache Kafka 4.4 — Producer Configs](https://kafka.apache.org/44/configuration/producer-configs/) — `acks`, `linger.ms`, Idempotence, Compression.
- [Apache Kafka 4.4 — Consumer Configs](https://kafka.apache.org/44/configuration/consumer-configs/) — Consumer Groups und Offset-Handling.

> [!note] Was ist verifiziert?
> Diese Anleitung wurde anhand der offiziellen öffentlichen Dokumentation und deiner bisherigen Projektkonfiguration ausgearbeitet. **Die hier gezeigten Befehle wurden nicht auf deinem NUC1 ausgeführt**, und die konkrete Telegraf-/GoFlow2-Installation sowie der bestehende RouteNet-Code sind noch nicht eingesehen. Der Bash- und Python-Code wurde lokal auf Syntax geprüft; auf NUC1 müssen wir `--check`/`--apply` und die tatsächlichen Producer-Versionen weiterhin überprüfen.

---

## 16. Anhang: vollständige Dateien

> [!tip]
> Wenn du nur die `.md`-Datei nach Obsidian übernehmen möchtest, kannst du **die folgenden Codeblöcke direkt als Dateien auf NUC1 speichern**. Komfortabler sind die zusätzlich beigelegten Originaldateien im ZIP. Alle Werte sind identisch.

### Datei A — `/srv/kafka44/topics/topics.tsv`

```text
# Source of truth: Topic|Partitions|Cleanup|Retention_ms|Retention_bytes_per_partition|Segment_ms|Segment_bytes
# '-' = don't set that config (Kafka default). All 15 topics, RF=1 on the single broker.
# Values are safe STARTING HYPOTHESES, not measured requirements. Adjust before production.
net.telemetry.device.v1|4|delete|604800000|2147483648|3600000|134217728
net.telemetry.interface.v1|4|delete|604800000|2147483648|3600000|134217728
net.flow.sample.v1|4|delete|86400000|8589934592|3600000|134217728
net.topology.node.v1|1|compact|-|-|-|-
net.topology.link.v1|1|compact|-|-|-|-
net.state.device.v1|1|compact|-|-|-|-
net.state.interface.v1|1|compact|-|-|-|-
net.control.intent.v1|1|delete|2592000000|536870912|3600000|134217728
net.control.command.v1|1|delete|2592000000|536870912|3600000|134217728
net.control.result.v1|1|delete|2592000000|536870912|3600000|134217728
net.control.verification.v1|1|delete|2592000000|536870912|3600000|134217728
net.health.heartbeat.v1|1|delete|86400000|268435456|3600000|67108864
net.health.component.v1|1|compact|-|-|-|-
net.experiment.event.v1|1|delete|7776000000|1073741824|3600000|134217728
net.dlq.v1|1|delete|2592000000|1073741824|3600000|134217728
```

### Datei B — `/srv/kafka44/scripts/init-topics.sh`

```bash
#!/usr/bin/env bash
# Kafka 4.4.0 single-broker NDT topic initializer / drift detector.
# Read-only: --check | Create only missing topics: --apply
# Never deletes topics, never changes existing topic settings or partition counts.
set -Eeuo pipefail

MODE="${1:-}"
case "$MODE" in
  --check|--apply) ;;
  *) echo "Usage: $0 --check | --apply" >&2; exit 64 ;;
esac

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
MANIFEST="${TOPICS_FILE:-${SCRIPT_DIR}/../topics/topics.tsv}"
# Also work directly from the unpacked kit, where topics.tsv is next to this script.
if [[ -z "${TOPICS_FILE:-}" && ! -r "$MANIFEST" && -r "${SCRIPT_DIR}/topics.tsv" ]]; then
  MANIFEST="${SCRIPT_DIR}/topics.tsv"
fi
KAFKA_CONTAINER="${KAFKA_CONTAINER:-kafka44}"
BOOTSTRAP="${KAFKA_BOOTSTRAP:-172.20.202.41:9092}"
KAFKA_BIN="/opt/kafka/bin"

[[ -r "$MANIFEST" ]] || { echo "ERROR: manifest not readable: $MANIFEST" >&2; exit 1; }
command -v sudo >/dev/null && command -v docker >/dev/null || {
  echo 'ERROR: this script needs sudo and docker on NUC1' >&2; exit 1;
}

kafka_topics() { sudo docker exec "$KAFKA_CONTAINER" "$KAFKA_BIN/kafka-topics.sh" "$@"; }
kafka_configs() { sudo docker exec "$KAFKA_CONTAINER" "$KAFKA_BIN/kafka-configs.sh" "$@"; }

# Fail before modifying anything if the broker is unreachable.
if ! existing_topics="$(kafka_topics --bootstrap-server "$BOOTSTRAP" --list)"; then
  echo "ERROR: Kafka not reachable via $BOOTSTRAP (container $KAFKA_CONTAINER)" >&2
  exit 1
fi

# Extract a token of the form key=value from kafka-configs --describe output.
# Only explicit topic overrides are matched; missing override => drift.
config_value() {
  local raw="$1" wanted="$2"
  printf '%s\n' "$raw" | awk -v key="$wanted" '
    {
      for (i=1; i<=NF; i++) {
        p=index($i,"=");
        if (p>0 && substr($i,1,p-1)==key) {
          print substr($i,p+1); exit
        }
      }
    }'
}

# A Kafka topic's first --describe line includes PartitionCount and ReplicationFactor.
field_value() {
  local raw="$1" field="$2"
  printf '%s\n' "$raw" | awk -v field="$field" '
    {
      p=index($0,field ":");
      if (p>0) {
        t=substr($0,p+length(field)+1);
        sub(/^[[:space:]]*/,"",t);
        sub(/[^0-9].*$/,"",t);
        print t; exit
      }
    }'
}

check_config() {
  local topic="$1" actual_description="$2" expected_key="$3" expected_val="$4"
  local actual
  [[ "$expected_val" == '-' ]] && return 0
  actual="$(config_value "$actual_description" "$expected_key")"
  if [[ "$actual" != "$expected_val" ]]; then
    echo "  DRIFT $expected_key: actual=${actual:-<no-topic-override>} wanted=$expected_val"
    return 1
  fi
  return 0
}

created=0
ok=0
errors=0
checked=0
while IFS='|' read -r topic partitions cleanup retention_ms retention_bytes segment_ms segment_bytes; do
  [[ -z "${topic//[[:space:]]/}" || "$topic" == \#* ]] && continue
  ((checked+=1))
  if [[ ! "$topic" =~ ^net\.[a-z0-9.]+\.v[0-9]+$ || ! "$partitions" =~ ^[1-9][0-9]*$ ||
        ! "$cleanup" =~ ^(delete|compact)$ ]]; then
    echo "ERROR: invalid row for topic '$topic'" >&2
    ((errors+=1)); continue
  fi
  config_pairs=("cleanup.policy=$cleanup")
  for spec in "retention.ms:$retention_ms" "retention.bytes:$retention_bytes" \
              "segment.ms:$segment_ms" "segment.bytes:$segment_bytes"; do
    key="${spec%%:*}"; value="${spec#*:}"
    if [[ "$value" != '-' ]]; then
      if [[ ! "$value" =~ ^[0-9]+$ ]]; then
        echo "ERROR: invalid numeric config $key=$value ($topic)" >&2
        ((errors+=1)); continue 2
      fi
      config_pairs+=("$key=$value")
    fi
  done

  if ! grep -Fxq -- "$topic" <<< "$existing_topics"; then
    if [[ "$MODE" == '--check' ]]; then
      echo "MISSING $topic (run --apply to create)"
      ((errors+=1)); continue
    fi
    echo "CREATE  $topic (partitions=$partitions, RF=1, policy=$cleanup)"
    create_args=(--bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
                 --topic "$topic" --partitions "$partitions" --replication-factor 1)
    for pair in "${config_pairs[@]}"; do create_args+=(--config "$pair"); done
    if ! kafka_topics "${create_args[@]}"; then
      echo "ERROR: topic creation failed: $topic" >&2
      ((errors+=1)); continue
    fi
    ((created+=1))
  fi

  if ! topic_info="$(kafka_topics --bootstrap-server "$BOOTSTRAP" --describe --topic "$topic")"; then
    echo "ERROR: cannot describe topic $topic" >&2; ((errors+=1)); continue
  fi
  pc="$(field_value "$topic_info" PartitionCount)"
  rf="$(field_value "$topic_info" ReplicationFactor)"
  if [[ "$pc" != "$partitions" || "$rf" != '1' ]]; then
    echo "DRIFT   $topic: partitions=${pc:-?} wanted=$partitions, RF=${rf:-?} wanted=1"
    ((errors+=1)); continue
  fi
  if ! overrides="$(kafka_configs --bootstrap-server "$BOOTSTRAP" --entity-type topics --entity-name "$topic" --describe)"; then
    echo "ERROR: cannot read config for $topic" >&2; ((errors+=1)); continue
  fi

  drift=0
  for pair in "${config_pairs[@]}"; do
    key="${pair%%=*}"; value="${pair#*=}"
    if ! check_config "$topic" "$overrides" "$key" "$value"; then drift=1; fi
  done
  if (( drift )); then
    echo "DRIFT   $topic — manual review required; no automatic changes"
    ((errors+=1))
  else
    echo "OK      $topic (partitions=$partitions, RF=1, policy=$cleanup)"
    ((ok+=1))
  fi
done < "$MANIFEST"

printf '\nSummary: checked=%d ok=%d created=%d deviations=%d\n' "$checked" "$ok" "$created" "$errors"
if (( errors > 0 )); then
  echo 'At least one topic is missing/misconfigured. Nothing existing was deleted or altered.' >&2
  exit 2
fi
```

### Datei C — Optional `kafka_e2e_probe.py`

```python
#!/usr/bin/env python3
"""Sequential producer->broker->consumer latency smoke probe (NOT NDT closed-loop).

Requires: python3 -m pip install confluent-kafka
Use ONLY an explicitly created benchmark topic (default bench.control.v1).
Run from a separate host when measuring NUC1 performance to avoid load-generator bias.
"""
import argparse
import math
import statistics
import time
import uuid
from confluent_kafka import Producer, Consumer, KafkaException


def percentile(values, p):
    sorted_values = sorted(values)
    index = max(0, math.ceil((p / 100) * len(sorted_values)) - 1)
    return sorted_values[index]


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--broker', default='172.20.202.41:9092')
    ap.add_argument('--topic', default='bench.control.v1')
    ap.add_argument('--messages', type=int, default=500)
    ap.add_argument('--timeout', type=float, default=10.0)
    args = ap.parse_args()
    if args.messages < 1:
        ap.error('--messages must be positive')

    run_id = str(uuid.uuid4())
    consumer = Consumer({
        'bootstrap.servers': args.broker,
        'group.id': 'bench-control-' + run_id,
        'auto.offset.reset': 'latest',
        'enable.auto.commit': False,
    })
    producer = Producer({
        'bootstrap.servers': args.broker,
        'acks': 'all',
        'enable.idempotence': True,
        'linger.ms': 0,
        'client.id': 'bench-control-probe-' + run_id,
    })
    consumer.subscribe([args.topic])
    try:
        # Assignment must exist before publishing. Otherwise 'latest' can miss messages.
        deadline = time.monotonic() + args.timeout
        while not consumer.assignment() and time.monotonic() < deadline:
            consumer.poll(0.2)
        if not consumer.assignment():
            raise TimeoutError('Consumer could not obtain partition assignment')

        latency_ms = []
        for seq in range(args.messages):
            key = f'{run_id}:{seq}'.encode()
            value = b'control-probe-only'
            t0 = time.perf_counter_ns()
            producer.produce(args.topic, key=key, value=value)
            # Wait for produce acknowledgements. Next wait for this exact record.
            remaining = producer.flush(args.timeout)
            if remaining:
                raise TimeoutError(f'Producer did not ack message {seq}')
            deadline = time.monotonic() + args.timeout
            while True:
                remaining_time = deadline - time.monotonic()
                if remaining_time <= 0:
                    raise TimeoutError(f'Consumer did not receive message {seq}')
                msg = consumer.poll(min(0.5, remaining_time))
                if msg is None:
                    continue
                if msg.error():
                    raise KafkaException(msg.error())
                if msg.key() == key:
                    latency_ms.append((time.perf_counter_ns() - t0) / 1e6)
                    break
        print(f'run_id={run_id} broker={args.broker} topic={args.topic} messages={len(latency_ms)}')
        print('Measurement: single-client sequential send + broker ack + consumer receive;'
              ' includes client overhead and is NOT one-way Kafka latency or switch verification.')
        print(f'p50={percentile(latency_ms, 50):.3f} ms  '
              f'p95={percentile(latency_ms, 95):.3f} ms  '
              f'p99={percentile(latency_ms, 99):.3f} ms  '
              f'mean={statistics.mean(latency_ms):.3f} ms')
    finally:
        consumer.close()
        producer.flush(5)


if __name__ == '__main__':
    main()
```

---

> [!summary] Ergebnis
> Nach Durchführung der Schritte 3–6 besitzt dein laufender Broker eine **explizit definierte 15-Topic-Grundstruktur**, automatische Erstellungen sind deaktiviert, Compaction ist auf die ausgewählten State-/Health-/Topology-Topics begrenzt, und `--check` / `--apply` können nach Neustarts wiederholt genutzt werden. Die Telegraf-/GoFlow2-Abschnitte liefern einen **sicheren Integrationsablauf**, ohne unbekannte produktive Konfigurationen zu überschreiben. Die RouteNet-/NDT-Anbindung bleibt bewusst offen.
