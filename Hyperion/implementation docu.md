---
title: "Kafka NDT V1 – Go + JSON: Einrichtung, Topics, gNMI, sFlow, E2E-Benchmark"
aliases:
  - "Kafka NUC1 V1 Go Guide"
tags:
  - master-thesis
  - kafka
  - go
  - docker
  - gnmi
  - sflow
  - obsidian
status: "V1 Implementierungspaket – Startkonfiguration, auf NUC1 noch abzunehmen"
updated: 2026-11-26
kafka_version: "4.4.0"
server: "NUC1"
---

# Kafka 4.4.0 auf NUC1 — vollständige Schritt-für-Schritt-Anleitung (Go + JSON)

> [!abstract] Ziel
> **Eine deklarative, idempotente Kafka-Infrastruktur** für den Network Digital Twin. Die **15 vereinbarten Fach-Topics** sind in `config/topics.json` individuell konfiguriert. Zwei **zusätzliche Benchmark-Topics** sind separat in `config/bench.topics.json` definiert. Das Tool `kafka-topics` (Go) validiert, prüft und erstellt Topics. `kafka-probe` (Go) misst send→ack und send→consumer auf demselben Client-Host; `kafka-load` (Go) erzeugt synthetische konkurrierende Last. Anschließend lassen sich Telegraf/gNMI und GoFlow2/sFlow kontrolliert anbinden. Alle Go-Tools verwenden `franz-go`.

> [!important] Bekannter Stand und bewusste Grenzen
> NUC1: Ubuntu 22.04, Docker Engine, `apache/kafka:4.4.0`, Container `kafka44`, Kafbat UI auf **NUC1 `127.0.0.1:8081`**, Kafka-Management-IP **`172.20.202.41:9092`**, Docker-Host-Networking, Kafka-Daten im Bind Mount `/srv/kafka44/data`. Die alte native Installation ist deaktiviert und bleibt als Referenz. **Kein Reinstall des Brokers.**
>
> Die RouteNet-/NDT-Version und Integration sind noch **unbekannt**. **V1-Zielbild:** NDT hält seinen State selbst; die `net.state.*`-Topics sind vorbereitet, aber **ohne aktiven State Builder leer**. Heartbeats über Kafka (Variante B) sind vorgesehen; ein Health Monitor ist erst eine spätere Erweiterung. Telegraf-/GoFlow2-Nachrichten werden vor einer eventuellen Format-Konvertierung im vorhandenen Ausgabeformat untersucht.

> [!danger] Sicherheit und keine automatischen Datenlöschungen
> **Weder dieses Init-Tool noch die E2E-Probe löschen bestehende Topics.** `--apply` legt fehlende Topics an und **meldet** Drift bei bestehenden, statt sie heimlich zu überschreiben. Kafka mit `PLAINTEXT` niemals ins öffentliche Internet stellen. Kafbat UI an `127.0.0.1` belassen und per SSH-Tunnel nutzen. Nie `/srv/kafka44/data` oder `CLUSTER_ID` ohne separaten Recovery-Plan ändern. **Topic-Init ist kein Datenbackup.**

## Inhalt

1. [Architektur und Dateien](#1-architektur-und-dateien)
2. [V1-Topic-Matrix und Kafka-Configs](#2-v1-topic-matrix-und-kafka-configs)
3. [NUC1 vorbereiten, sichern und Auto-Creation deaktivieren](#3-nuc1-vorbereiten-sichern-und-auto-creation-deaktivieren)
4. [Go-Tools kopieren, bauen und testen](#4-go-tools-kopieren-bauen-und-testen)
5. [JSON validieren und Topics initialisieren](#5-json-validieren-und-topics-initialisieren)
6. [Telegraf/gNMI einbinden](#6-telegrafgnmi-einbinden)
7. [GoFlow2/sFlow einbinden](#7-goflow2sflow-einbinden)
8. [Keys, Formate, Health und NDT-Zustand](#8-keys-formate-health-und-ndt-zustand)
9. [E2E-Probe und Load-Generator](#9-e2e-probe-und-load-generator)
10. [Wissenschaftlich saubere Experimente](#10-wissenschaftlich-saubere-experimente)
11. [Recovery, Betrieb und Troubleshooting](#11-recovery-betrieb-und-troubleshooting)
12. [Abnahme-Checkliste und nächste Ausbaustufe](#12-abnahme-checkliste-und-nächste-ausbaustufe)
13. [Quellen, Audit und Grenzen der Validierung](#13-quellen-audit-und-grenzen-der-validierung)
14. [Anhang: vollständige Quelldateien](#14-anhang-vollständige-quelldateien)

---

## 1. Architektur und Dateien

```mermaid
flowchart TD
  Q[Juniper QFX] -->|gNMI| T[Telegraf]
  Q -->|sFlow| G[GoFlow2]
  T --> D[net.telemetry.device.v1]
  T --> I[net.telemetry.interface.v1]
  G --> F[net.flow.sample.v1]
  D --> N[NDT-State V1 / Integration offen]
  I --> N
  F --> N
  TP[net.topology.node/link.v1] --> N
  N --> IN[net.control.intent.v1]
  IN --> V[Validator später]
  V --> CMD[net.control.command.v1]
  CMD --> R[Ryu-Adapter später]
  R --> Q
  R --> RE[net.control.result.v1]
  Q -->|gNMI-Beobachtung| VR[Verifier später]
  VR --> VF[net.control.verification.v1]
  H[Heartbeat-Producer später] --> HB[net.health.heartbeat.v1]
  HB --> HM[Health Monitor später]
  HM --> HS[net.health.component.v1]
  N -. erst später .-> SB[State Builder]
  SB -.-> S[net.state.device/interface.v1]
```

Das **ZIP-Implementierungspaket** enthält:

```text
kafka_ndt_go_kit/
├── go.mod                         # Go-Module und franz-go-Version
├── config/
│   ├── topics.json                # GENAU 15 NDT-Topics
│   └── bench.topics.json          # 2 zusätzliche, isolierte Test-Topics
├── cmd/
│   ├── kafka-topics/main.go       # --validate / --check / --apply
│   ├── kafka-probe/main.go        # ACK und Send→Consumer-Latenz
│   └── kafka-load/main.go         # synthetische Kafka-Flow-Last
├── internal/
│   └── topicconfig/
│       ├── config.go              # striktes JSON-Schema/Validierung
│       └── config_test.go         # Unit Tests
├── README.md
└── .gitignore
```

Die Kafka-Host-Dateien bleiben getrennt:

```text
/srv/kafka44/
├── compose.yaml                   # bestehende Docker-Services
├── data/                          # !!! persistente Kafka-Daten !!!
├── tools/                         # neue Go-Tools (kopierte Kit-Dateien)
└── old-native-reference/          # frühere native Konfiguration
```

### Was ist die Quelle der Wahrheit?

**`config/topics.json`** definiert *einzeln pro Topic*: Name, Anzahl Partitionen, Replication Factor und Kafka-Topic-Einstellungen. Der Broker liest **nicht selbst JSON**: `kafka-topics` übersetzt dieses Manifest in Kafka-Admin-API-Aufrufe.

**`config/bench.topics.json`** ist getrennt, damit Benchmarks nur bei Bedarf ihre Topics erhalten. `bench.control.v1` hat genau eine Partition (Voraussetzung der aktuellen sequential Probe); `bench.flow.v1` hat vier Partitionen.

**Nicht** von diesem Tool verwaltet: weitere Topics wie dein vorhandenes `thesis-test`, interne Kafka-Topics und Topics, die du bewusst mit anderen Manifests verwaltest. Sie werden nicht gelöscht.

---

## 2. V1-Topic-Matrix und Kafka-Configs

Die Werte sind **aus dem bisherigen gemeinsamen Implementierungskonzept übernommen**, **keine gemessenen Optima**. Sie sind pro Topic ausdrücklich im JSON definiert.

| Topic | Part. | Cleanup | Retention | `retention.bytes` pro Partition | Phase |
|---|---:|---|---|---:|---|
| `net.telemetry.device.v1` | 4 | delete | 7 Tage | 2 GiB | Telegraf später anbinden |
| `net.telemetry.interface.v1` | 4 | delete | 7 Tage | 2 GiB | Telegraf später anbinden |
| `net.flow.sample.v1` | 4 | delete | 24 h | 8 GiB | GoFlow2 später anbinden |
| `net.topology.node.v1` | 1 | compact | — | — | Topologie-Service später |
| `net.topology.link.v1` | 1 | compact | — | — | Topologie-Service später |
| `net.state.device.v1` | 1 | compact | — | — | **V1 nur vorbereitet** |
| `net.state.interface.v1` | 1 | compact | — | — | **V1 nur vorbereitet** |
| `net.control.intent.v1` | 1 | delete | 30 Tage | 512 MiB | NDT-Schnittstelle offen |
| `net.control.command.v1` | 1 | delete | 30 Tage | 512 MiB | Validator/Ryu später |
| `net.control.result.v1` | 1 | delete | 30 Tage | 512 MiB | Ryu-Adapter später |
| `net.control.verification.v1` | 1 | delete | 30 Tage | 512 MiB | Verifier später |
| `net.health.heartbeat.v1` | 1 | delete | 24 h | 256 MiB | Health-Variante B vorbereitet |
| `net.health.component.v1` | 1 | compact | — | — | Monitor später |
| `net.experiment.event.v1` | 1 | delete | 90 Tage | 1 GiB | ExperimentRunner später |
| `net.dlq.v1` | 1 | delete | 30 Tage | 1 GiB | Fehlerbehandlung später |

**Replikation:** Alle `replication_factor=1`, da nur ein Broker. Es gibt keine Kafka-seitige Redundanz.

**Warum `delete` Standard ist:** Es speichert die Event-Historie bis zur durch Zeit oder Größe ausgelösten segmentweisen Bereinigung. **Nur fünf Topics** sind `compact`: die zwei Topologie-, zwei späteren State- und das abgeleitete Component-Health-Topic. In kompaktierten Topics muss ein stabiler, nicht-null Key je *vollständiger Zustandsentität* verwendet werden. Compaction ist asynchron, nicht sofort.

**Warum `retention.bytes` zusätzlich:** Bei 4 Flow-Partitionen × 8 GiB ergibt sich eine ungefähre konfigurierte Schwelle von 32 GiB für Flow-Logdaten. Das ist **kein harter physischer Disk-Limit-Schalter**: Segment-Rotation, aktive Segmente, Indexdateien und andere Topics brauchen zusätzliche Kapazität. Beide Delete-Retention-Grenzen wirken unabhängig; bei sehr hoher Last bleiben möglicherweise **weniger** als 24 Stunden verfügbar.

**Log-Segmente:** Für delete-Topics überwiegend `segment.ms=3600000` und `segment.bytes=134217728`; Heartbeat 64 MiB. Diese Grenzen beeinflussen die Granularität der Bereinigung und Dateianzahl. Zunächst nicht aggressiver tunen.

**Compacted Topics:** Es wird absichtlich kein `retention.ms`/`retention.bytes` festgelegt, und wir ersetzen diese Policies nicht durch `compact,delete`.

### Beispiel eines einzelnen JSON-Eintrags

```json
{
  "name": "net.flow.sample.v1",
  "partitions": 4,
  "replication_factor": 1,
  "config": {
    "cleanup.policy": "delete",
    "retention.ms": "86400000",
    "retention.bytes": "8589934592",
    "segment.ms": "3600000",
    "segment.bytes": "134217728"
  }
}
```

**Wichtig:** Kafka-Config-Werte stehen als JSON-Strings, weil Kafka-Admin-Konfigurationen Werte als Strings übergibt. Du kannst **jedem Topic andere Werte geben**. Der Go-Validator akzeptiert absichtlich nur eine überprüfte V1-Whitelist. Neue Config-Namen dürfen nach bewusster Code-Erweiterung ergänzt werden.

---

## 3. NUC1 vorbereiten, sichern und Auto-Creation deaktivieren

### Schritt 3.1 — SSH und Serverstatus

**Auf deinem Heim-PC:**

```bash
ssh -i .ssh/id_ed25519 ubuntu@172.20.202.41
```

**Auf NUC1:**

```bash
cd /srv/kafka44
sudo docker compose ps
sudo docker compose logs --tail=50 kafka
sudo docker exec kafka44 /opt/kafka/bin/kafka-topics.sh --bootstrap-server 172.20.202.41:9092 --list
sudo ss -lntp | grep -E ':(9092|9093|8081)\b' || true
```

Wenn Broker oder UI fehlen, **erst Logs prüfen**, nichts neu formatieren.

### Schritt 3.2 — Konfiguration sicherungskopieren

```bash
cd /srv/kafka44
sudo cp -a compose.yaml "compose.yaml.backup.$(date -u +%Y%m%dT%H%M%SZ)"
findmnt -T /srv/kafka44/data
df -h /srv/kafka44/data
sudo du -sh /srv/kafka44/data
sudo docker inspect kafka44 --format '{{.HostConfig.NetworkMode}}'
sudo docker inspect kafka44 --format '{{range .Mounts}}{{.Source}} -> {{.Destination}}{{println}}{{end}}'
```

Erwartung: `host` und `/srv/kafka44/data -> /var/lib/kafka/data`. **Dieses Backup umfasst nur Compose**, nicht die Kafka-Messages. Original `CLUSTER_ID` nicht ändern.

### Schritt 3.3 — Auto-Topic-Creation ausschalten

```bash
cd /srv/kafka44
sudo nano compose.yaml
```

Im **bestehenden** `kafka`-Service und dessen **einzigem** `environment:`-Block genau diese Zeile ergänzen:

```yaml
KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
```

Nicht versehentlich den restlichen Compose-Block/`CLUSTER_ID` ersetzen oder die YAML-Einrückung verlieren.

```bash
sudo docker compose config --quiet
sudo docker compose up -d --no-deps kafka
sudo docker compose ps
sudo docker compose logs --tail=80 kafka
```

Danach tatsächlich kontrollieren, ob die neue Umgebungsvariable ankam:

```bash
sudo docker inspect kafka44 --format '{{range .Config.Env}}{{println .}}{{end}}' | grep KAFKA_AUTO_CREATE_TOPICS_ENABLE
```

Und die generierte Kafka-Server-Konfiguration suchen und prüfen:

```bash
sudo docker exec kafka44 sh -c 'grep -R "^auto.create.topics.enable=" /opt/kafka/config 2>/dev/null | head'
```

Wenn keine Zeile erscheint, den vom Image tatsächlich verwendeten Config-Pfad und die Kafka-Logs untersuchen. Bitte **nicht automatisch davon ausgehen**, dass das Fehlen der grep-Ausgabe bedeutet, Kafka habe den Wert korrekt übernommen.

**Wirkung:** Clients sollen bei unbekannten Topic-Namen einen Fehler erhalten statt implizit Topics anzulegen. Ein Admin kann weiterhin bewusst per Go-Tool oder Kafbat neue Topics erstellen. Logging/Fehlerbehandlung bei Telegraf/GoFlow2 prüfen.

### Schritt 3.4 — Kafbat UI vom Heim-PC

Dein laufender SSH-Tunnel:

```bash
ssh -N -i .ssh/id_ed25519 -L 8081:127.0.0.1:8081 ubuntu@172.20.202.41
```

Browser: `http://localhost:8081`. Dieser Tunnel **leitet NICHT automatisch Port 9092 weiter**. Für Go-Benchmark-Clients benötigst du direkte Erreichbarkeit von `172.20.202.41:9092` (oder eine separate, passend geplante Kafka-Zugriffslösung).

---

## 4. Go-Tools kopieren, bauen und testen

### Schritt 4.1 — Dateien des ZIPs auf NUC1 übertragen

Das beiliegende ZIP `Kafka_NDT_V1_Go_JSON_Implementation_Kit.zip` auf dem **Heim-PC entpacken**. Es enthält den Ordner `kafka_ndt_go_kit/`.

Vom Heim-PC (im Ordner mit `kafka_ndt_go_kit/`):

```bash
scp -i .ssh/id_ed25519 -r kafka_ndt_go_kit ubuntu@172.20.202.41:~/
```

Auf NUC1:

```bash
sudo install -d -o ubuntu -g ubuntu -m 755 /srv/kafka44/tools
cp -a ~/kafka_ndt_go_kit/. /srv/kafka44/tools/
cd /srv/kafka44/tools
ls -la
```

Nur **`tools/`** wird von `ubuntu` verwaltet; Besitzrechte des Kafka-Datenordners `/srv/kafka44/data` **nicht** ändern.

### Schritt 4.2 — Go-Verfügbarkeit überprüfen

```bash
go version
```

Die gelieferte `go.mod` verwendet `franz-go v1.18.1` und `go 1.21` als Mindestanforderung. Mit Go 1.21 oder neuer sollte die API zum Build zur Verfügung stehen. Da NUC1 Ubuntu 22.04 nutzt, kann das Ubuntu-Paket `golang-go` älter sein; **nicht blind davon ausgehen**, dass `apt install golang-go` eine ausreichend neue Version liefert.

**Variante A (empfohlen):** Mit installiertem Go >= 1.21 auf NUC1 kompilieren:

```bash
cd /srv/kafka44/tools
go mod tidy
go test ./...
mkdir -p bin
go build -o bin/kafka-topics ./cmd/kafka-topics
go build -o bin/kafka-probe ./cmd/kafka-probe
go build -o bin/kafka-load ./cmd/kafka-load
```

Bei `go mod tidy` muss der Rechner Go-Module herunterladen können. `go.sum` entsteht dabei und wird zusammen mit `go.mod` in Git versioniert. **Das KIT liefert aus Gründen der hier fehlenden Paket-Downloadmöglichkeit noch keine generierte `go.sum`.** Nach erfolgreichem Download `go mod tidy` und Builds ohne Fehlermeldungen kontrollieren.

**Variante B (wenn kein Go auf NUC1 installiert ist):** Nur zum Bauen den offiziellen Go-Container verwenden:

```bash
cd /srv/kafka44/tools
sudo docker run --rm \
  --user "$(id -u):$(id -g)" \
  -e HOME=/tmp -e GOCACHE=/tmp/go-cache -e GOPATH=/tmp/go \
  -v "$PWD:/src" -w /src \
  golang:1.25-bookworm \
  sh -c 'go mod tidy && go test ./... && mkdir -p bin && go build -o bin/kafka-topics ./cmd/kafka-topics && go build -o bin/kafka-probe ./cmd/kafka-probe && go build -o bin/kafka-load ./cmd/kafka-load'
```

Diese Variante benötigt Docker-Image- und Go-Modul-Downloads. Das Go-Image läuft **nur kurz als Build-Container**; Kafka bleibt im bestehenden Container. Für einen eingeschränkten Netzwerkzugang können die Tools stattdessen auf dem Heim-PC für `linux/amd64` kompiliert und per `scp` übertragen werden. Prüfe die Zielarchitektur auf NUC1 vorher mit `uname -m`.

### Schritt 4.3 — Binärdateien prüfen

```bash
cd /srv/kafka44/tools
ls -lh bin/
./bin/kafka-topics --validate --file config/topics.json
./bin/kafka-topics --validate --file config/bench.topics.json
```

Diese beiden `--validate`-Befehle brauchen **keine Verbindung zu Kafka**. Sie prüfen die Dateistruktur, Topic-Namen, doppelte Einträge, Partitionszahlen, Cleanup und erlaubte Config-Werte. Bei Fehler: JSON korrigieren, **vor `--apply`**.

---

## 5. JSON validieren und Topics initialisieren

### Schritt 5.1 — Vor dem Apply die Config bewusst lesen

```bash
cd /srv/kafka44/tools
cat config/topics.json
```

Wichtige Zahlen:

- `604800000` ms = 7 Tage.
- `86400000` ms = 24 Stunden.
- `2592000000` ms = 30 Tage.
- `7776000000` ms = 90 Tage.
- `retention.bytes` gilt **pro Partition** und ist keine exakte maximale Festplattenbelegung.
- `replication_factor=1` ist der für deinen einzelnen Broker technisch mögliche Wert.

Zum manuellen Editieren:

```bash
nano config/topics.json
```

JSON erlaubt **keine Kommentare**. Verwende das `description`-Feld für übergeordnete Hinweise und diese Dokumentation für die Topic-Erläuterungen.

### Schritt 5.2 — Nur prüfen, ohne Änderungen

```bash
cd /srv/kafka44/tools
./bin/kafka-topics --check --file config/topics.json --broker 172.20.202.41:9092
```

Beim ersten Lauf sind `MISSING`-Meldungen **erwartet**. Exitcode **2** bedeutet fehlende Topics oder Drift; Exitcode **1** bedeutet Konfigurations-/Kafka-Fehler; Exitcode **0** bedeutet alles stimmt.

### Schritt 5.3 — Die 15 Topic-Definitionen anwenden

```bash
./bin/kafka-topics --apply --file config/topics.json --broker 172.20.202.41:9092
```

**Verhalten:**

- Fehlende Topics werden mit **individueller JSON-Konfiguration** erstellt.
- Vorhandene Topics werden **nicht überschrieben**.
- Der Soll-/Ist-Vergleich kontrolliert Partitionszahl, Replikas pro Partition und die **explizit** gesetzten Topic-Konfigurationswerte.
- Ein manueller Konfigurationswechsel bei einem bestehenden Topic erscheint als `DRIFT` und führt zu Exitcode 2.
- Nicht im Manifest aufgeführte Topics werden ignoriert.
- **Kein Delete, kein automatisches Ändern von bestehenden Topic-Configs oder Partitionszahlen.**

### Schritt 5.4 — Wiederholung prüfen (Idempotenz)

```bash
./bin/kafka-topics --check --file config/topics.json --broker 172.20.202.41:9092
./bin/kafka-topics --apply --file config/topics.json --broker 172.20.202.41:9092
```

Im Normalfall alle `OK`, keine neuen `CREATED`. Das ist der gewünschte Ist-Zustand.

### Schritt 5.5 — Broker-seitig verifizieren

```bash
sudo docker exec kafka44 /opt/kafka/bin/kafka-topics.sh --bootstrap-server 172.20.202.41:9092 --list
sudo docker exec kafka44 /opt/kafka/bin/kafka-topics.sh --bootstrap-server 172.20.202.41:9092 --describe --topic net.flow.sample.v1
sudo docker exec kafka44 /opt/kafka/bin/kafka-configs.sh --bootstrap-server 172.20.202.41:9092 --entity-type topics --entity-name net.flow.sample.v1 --describe
```

Kafbat UI: Topics → zum Beispiel `net.flow.sample.v1`; Retention und Cleanup prüfen.

### Schritt 5.6 — Extra: nur die Benchmark-Topics erstellen

Erst **nach** den 15 Fach-Topics:

```bash
./bin/kafka-topics --validate --file config/bench.topics.json
./bin/kafka-topics --apply --file config/bench.topics.json --broker 172.20.202.41:9092
./bin/kafka-topics --check --file config/bench.topics.json --broker 172.20.202.41:9092
```

Damit existieren **15 NDT-Topics plus zwei optionale Benchmark-Topics = 17** von unseren Manifesten verwaltete Topics. Kafka-interne und früher manuell angelegte Topics zählen separat.

### Schritt 5.7 — Was passiert bei Config-Drift?

Beispiel:

```text
DRIFT net.flow.sample.v1: retention.ms actual="604800000" expected="86400000"
```

Das ist **absichtlich kein automatisches Fixing**. Bei geänderter Retention könnten Records früher gelöscht werden. Zuerst Ursache klären, Auswirkungen prüfen, JSON-Version in Git dokumentieren und ggf. über eine explizite administrative Änderung beheben:

```bash
# NUR BEWUSST NACH REVIEW – Beispiel, nicht ungeprüft ausführen:
# sudo docker exec kafka44 /opt/kafka/bin/kafka-configs.sh \
#   --bootstrap-server 172.20.202.41:9092 \
#   --entity-type topics --entity-name net.flow.sample.v1 \
#   --alter --add-config retention.ms=86400000
```

**Partitionszahl reduzieren ist nicht unterstützt**, und Erhöhen kann die Key→Partition-Zuordnung ändern. Das Tool ändert deshalb keine Partitionszahlen.

---

## 6. Telegraf/gNMI einbinden

> [!warning] Kein blindes Überschreiben eines laufenden Collectors
> Wir kennen die **aktiven** `inputs.gnmi`-Subscriptions, `[[outputs.*]]` und die Messwert-Tags auf deinem NUC1/Testbed noch nicht. Deshalb zuerst Bestand prüfen, **danach** passende Topics einrichten. Nicht sämtliche Telegraf-Metriken unabsichtlich nach `net.telemetry.interface.v1` routen.

### Schritt 6.1 — Collector finden

Auf dem Telegraf-Host:

```bash
hostname
command -v telegraf && telegraf --version || true
sudo systemctl status telegraf --no-pager || true
sudo systemctl cat telegraf || true
sudo docker ps --format 'table {{.Names}}\t{{.Image}}\t{{.Status}}' | grep -i telegraf || true
```

Prüfe, ob die Konfiguration über `/etc/telegraf/telegraf.conf`, `telegraf.d/`, Docker-Mounts oder eigene Dienstparameter eingebunden wird. **Keine Passwörter/Tokens hier teilen.**

### Schritt 6.2 — Effektive Config und gNMI-Felder lesen

Wenn native Telegraf-Konfiguration:

```bash
sudo grep -nE '^\s*\[\[inputs\.gnmi\]\]|^\s*\[\[outputs\.|^\s*data_format\s*=|^\s*topic\s*=|^\s*brokers\s*=|^\s*routing_tag\s*=' /etc/telegraf/telegraf.conf
sudo ls -la /etc/telegraf/telegraf.d/ 2>/dev/null || true
```

Notieren: gNMI-Subscriptions/Paths, `SAMPLE`/`ON_CHANGE`, Intervalle, Measurement-Namen, Tags für Switch und Interface, vorhandene Outputs sowie **das tatsächlich konfigurierte `data_format`**. Nur bei ausreichender Kontrolle Testmetriken ausgeben, ohne produktive Collector-Konfiguration zu zerstören.

### Schritt 6.3 — Broker-Erreichbarkeit und Topic-Existenz

Auf dem Telegraf-Host:

```bash
nc -vz 172.20.202.41 9092
```

Auf NUC1:

```bash
cd /srv/kafka44/tools
./bin/kafka-topics --check --file config/topics.json
```

Kafka `advertised.listeners=172.20.202.41:9092`: diese IP muss von Telegraf **und nachgelagerten Clients** erreichbar sein.

### Schritt 6.4 — Zwei Topic-Klassen sauber routen

- Gerätemetriken → `net.telemetry.device.v1`.
- Interfacemetriken → `net.telemetry.interface.v1`.

Nutze passende Filter auf Basis **realer Telegraf-Measurement-Namen** oder bestehende `topic_tag`-Werte. `routing_tag` kann den Kafka-Key aus einem bestehenden Tag ableiten; **es erzeugt nicht automatisch** `SW01|xe-0/0/1`, wenn dieser Tag fehlt.

**Nur ein nicht direkt lauffertiges Beispiel** der Kafka-Output-Basiseinstellungen:

```toml
# VORHER namepass / Filter / Tags und alle bestehenden Outputs prüfen!
[[outputs.kafka]]
  brokers = ["172.20.202.41:9092"]
  topic = "net.telemetry.interface.v1"
  # data_format = "influx"    # nur falls tatsächlich gewünscht/bisher verwendet
  # routing_tag = "kafka_key" # nur falls ein solches Tag existiert
  # namepass = ["REALER_INTERFACE_MEASUREMENT_NAME"]
```

Die Anzeige des Kafka-Records kann je nach Serializer Text/JSON oder etwas anderes sein. **Wir ändern das Format in V1 nicht nur für kosmetische Einheitlichkeit.** Quellen: [Telegraf Kafka Output](https://docs.influxdata.com/telegraf/v1/output-plugins/kafka/) und [Output-Serializer](https://docs.influxdata.com/telegraf/v1/data_formats/output/).

### Schritt 6.5 — Testen und sicherstellen, dass keine Daten verloren gehen

- Original-Konfiguration sichern, dann kontrolliert nur einen Collector/Output hinzufügen oder ändern.
- Telegraf-Konfiguration vor Neustart prüfen (ggf. `telegraf --test` als Input-Test; Output-Verhalten **separat** nachweisen).
- Nach Neustart Logs und Kafbat UI prüfen.
- Key, Headers, Payload-Bytes, Kafka Timestamp und Rate dokumentieren.
- Bei unbekanntem Topic muss der Producer Fehler melden; Auto-Creation ist deaktiviert.
- Prüfen, ob du Interface-IDs zuverlässig aus gNMI-Pfaden/Tags extrahieren kannst. Wenn nicht: Key-Vertrag zunächst als **offen** markieren, statt eine falsche Ordering-Garantie zu behaupten.

---

## 7. GoFlow2/sFlow einbinden

### Schritt 7.1 — Die bestehende GoFlow2-Instanz und Version finden

Auf dem Host, auf dem GoFlow2 tatsächlich läuft:

```bash
hostname
command -v goflow2 && goflow2 -h 2>&1 | head -50 || true
sudo systemctl status goflow2 --no-pager || true
sudo systemctl cat goflow2 || true
sudo docker ps --format 'table {{.Names}}\t{{.Image}}\t{{.Status}}' | grep -i goflow || true
```

Zusätzlich: `ps aux | grep '[g]oflow2'` und verwendete Docker Compose/Service-Konfiguration kontrollieren. **Keine bestehende laufende Instanz blind ersetzen**, besonders wenn UDP-Port 6343 bereits belegt ist.

### Schritt 7.2 — Kafka-Ausgabe und Format prüfen

GoFlow2 unterstützt Kafka-Transport und unter anderem JSON/Binär-Protobuf, abhängig von Version und Flags. [GoFlow2 README](https://github.com/netsampler/goflow2/blob/main/README.md). Aktuelle Ausgabe/Flags und eventuell vorhandene externe Output-Pipelines feststellen.

Beispiel für die **Dokumentation der Ziel-Flags**, NICHT als Befehl zum parallelen Start einer zweiten produktiven UDP-Instanz:

```bash
# Beispiel mit Version / tatsächlichen Flags gegen goflow2 -h prüfen!
# goflow2 -transport=kafka \
#   -transport.kafka.brokers=172.20.202.41:9092 \
#   -transport.kafka.topic=net.flow.sample.v1 \
#   -format=bin
```

`-format=bin` ist je nach Version das Protobuf-Format, das deine GoFlow2-Instanz anbieten kann. **Kein unnötiges JSON/Protobuf-Transcoding vor Kafka.** Kafka speichert die Bytes, der spätere Consumer braucht den passenden Decoder und ggfs. GoFlow2-eigene Framing-Regeln.

### Schritt 7.3 — Prüfen und Last bewerten

- GoFlow2-Producer-Host kann `172.20.202.41:9092` erreichen.
- `net.flow.sample.v1` wurde explizit angelegt.
- Records erscheinen im Topic; binärer Payload kann in Kafbat ohne Schema unlesbar aussehen.
- Kafka Keys und Partition-Verteilung prüfen. Eine passende `device_id|flow_hash`-Strategie ist **Ziel**, aber noch nicht automatisch durch `-transport=kafka` garantiert.
- Gemessene Byte- und Record-Raten erfassen; bei sehr hoher sFlow-Last können UDP-Drops bereits **vor Kafka** auftreten.
- Die 24h/8-GiB-je-Partition-Aufbewahrung nach realem Datenvolumen neu bewerten.

---

## 8. Keys, Formate, Health und NDT-Zustand

### 8.1 Vorläufige Key-Verträge

| Datenklasse | Fachlicher Key |
|---|---|
| Device Telemetry | `device_id` |
| Interface Telemetry | `device_id\|interface_id` |
| sFlow | `device_id\|flow_hash` falls vom Formatter zuverlässig generierbar; Hot Keys prüfen |
| Topology Node / Link | `device_id` / kanonische `link_id` |
| State Device / Interface | `device_id` / `device_id\|interface_id` |
| Control Intent / Command | `target_scope` / `target_device` |
| Result / Verification | `command_id` |
| Heartbeat / Component Health | `component_id` |
| Experiment / DLQ | `experiment_id` / Original-Event-ID |

Die Pipes `\|` in der Tabelle stehen für das tatsächliche Trennzeichen `|`. Header wie `event_type` beeinflussen **nicht** die Key-Compaction. Ordering gilt innerhalb einer Partition. Für Control mit einer Partition gibt es zunächst eine sequenzielle Reihenfolge **innerhalb dieses Topics**, aber nicht zwischen verschiedenen Topics.

### 8.2 Payloads und Protobuf

Wir verwenden das vorhandene Telegraf-/GoFlow2-Ausgabeformat. Das heißt nicht, dass gNMI-Rohprotokollbytes unverändert über Telegraf laufen: Telegraf dekodiert gNMI und reserialisiert Metrics. JSON, Influx Line Protocol und Protobuf können **in verschiedenen Topics** nebeneinander existieren. Die spätere Consumer-Verarbeitung muss das jeweils wissen.

### 8.3 gNMI Partial Updates

Der NDT führt `oper_status`, Counter etc. zu einem State-Objekt zusammen. Ein Kafka-Record **muss nicht** bei jedem gNMI-Ereignis einen vollständigen Interface-Snapshot enthalten. Wichtig sind: `field not present` vs. `0`, Source-Timestamps, verspätete Messungen und explizite Delete-Ereignisse. Bei `ON_CHANGE` kann längere Ruhe normal sein; Freshness immer gegen Subscription-/Verbindungsstatus bewerten.

### 8.4 Health-Variante B

```mermaid
flowchart LR
  A[Services] -->|Heartbeat| B[net.health.heartbeat.v1 / delete]
  B --> C[Health Monitor später]
  C --> D[net.health.component.v1 / compact]
  D --> E[NDT / Grafana]
```

**Heartbeat-Empfehlung:** stabile `component_id`, Instanz-ID, Sendetimestamp, Sequenznummer und optionale Quelle. Ein Monitor kann daraus `last_seen`, `observed_at`, `valid_until` und `HEALTHY / DEGRADED / STALE / FAILED / UNKNOWN` ableiten. Der letzte `HEALTHY`-Record in einem compacted Topic ist **nicht automatisch heute gültig**. Konsumenten müssen `valid_until` prüfen, sogar wenn der Monitor ausgefallen ist.

**Komponenten-Verfügbarkeit != Daten-Freshness:** Ein laufender Telegraf-Prozess garantiert keine gültige gNMI-Verbindung. Kein Flow-Traffic bedeutet nicht automatisch ausgefallenes GoFlow2. Consumer Lag kann auf Kafka-/Consumer-Backpressure statt Switch-Ausfall hinweisen. Bei komplettem Kafka-Ausfall ist außerdem ein **externes** Monitoring nötig.

**V1-Status:** Topic-Struktur angelegt; *nicht* behaupten, dass bereits Heartbeat-Publisher, Monitor, Grafana-Kafka-Integration oder RouteNet-Bridge laufen.

### 8.5 Closed-Loop-/Problem-Management vorbereiten

```text
NDT → net.control.intent.v1 → Validator
    → net.control.command.v1 → Ryu Adapter → QFX
    → net.control.result.v1 (Befehl angenommen/ausgeführt)
    → net.control.verification.v1 (Zustand physisch beobachtet)
```

`APPLIED != VERIFIED`; Result und Verification sind getrennte Ereignisse. Eindeutige `command_id`, `intent_id`, `correlation_id`, erwartete Zustandsänderung und Timeouts erlauben später eine nachvollziehbare Fehlerdiagnose. Ohne bestätigte NDT-/RouteNet-Schnittstelle noch **keine** Payload-Schemas erzwingen.

---

## 9. E2E-Probe und Load-Generator

> [!important] Exakte Metrikdefinition
> `kafka-probe` misst mit **einer Go-Prozessuhr** zwei verschiedene Zeiten: (a) `ack_ms`: Start der synchronen Producer-Operation → erfolgreicher Kafka-ACK; (b) `e2e_ms`: Start derselben Operation → Consumer hat dieselbe Nachricht erhalten. Das beinhaltet Client-Serialisierung, Thread-/Goroutine-Scheduling, Netzwerk und Kafka. **Es ist weder reine One-Way-Broker-Latenz noch die vollständige NDT→Ryu→Switch→gNMI-Verifikationsdauer.**

### Schritt 9.1 — Dedizierte Benchmark-Topics prüfen

```bash
cd /srv/kafka44/tools
./bin/kafka-topics --check --file config/bench.topics.json
```

Die Probe arbeitet **nur mit einem Topic mit einer Partition**; Standard `bench.control.v1`. Der Go-Lastgenerator nutzt `bench.flow.v1` mit vier Partitionen. Niemals echte `net.control.command.v1`-Befehle fluten.

### Schritt 9.2 — E2E-Idle-Baseline

```bash
mkdir -p results
./bin/kafka-probe \
  --broker 172.20.202.41:9092 \
  --topic bench.control.v1 \
  --messages 1000 --warmup 100 --bytes 128 \
  --linger 0ms --timeout 15s \
  --csv results/control-idle-001.csv
```

**Ergebnis:** `producer_ack` und `app_send_to_consume` jeweils mit `mean`, `p50`, `p95`, `p99`, `max`. `--csv` legt die Datei exklusiv neu an und **überschreibt keine bestehenden Messläufe**. Der Consumer beginnt bei einem **vor dem Senden ermittelten numerischen Endoffset** der Partition, damit bei der ersten Nachricht keine `latest`-Subscription-Race-Condition entsteht. Records mit fremder Run-ID werden ignoriert.

**Messung mit einem Consumer im selben Prozess:** Dadurch können wir die monotone Go-Uhr verwenden, ohne für diese einzelne E2E-Kennzahl verschiedene Rechneruhren abgleichen zu müssen.

### Schritt 9.3 — Synthetische Flow-Last erzeugen

**Auf einem separaten Client-Host / in einem zweiten Terminal** (während die Control-Probe läuft):

```bash
./bin/kafka-load \
  --broker 172.20.202.41:9092 \
  --topic bench.flow.v1 \
  --rate 5000 --duration 60s --bytes 256 --linger 5ms
```

Der Lastgenerator sendet zufallsartige, nicht extrem gut komprimierbare Payloads; es sind **keine realen sFlow-Datensätze**. Er zählt ACKs und Sende-Fehler und meldet den tatsächlich erreichten Durchsatz. Die target-Rate ist ein Versuchsziel, keine garantierte exakte Rate. Der integrierte Rate Limiter verwendet ein 100-ms-Raster und kann bei CPU-/Netz-Last abweichen.

**Tipp:** Bei echten Thesis-Messungen die Probe auf einem eigenen Client-Rechner und den Lastgenerator möglichst auf einem weiteren Rechner ausführen. Wenn beide auf NUC1 laufen, beeinflussen sie Broker-CPU/Memory/SSD und verfälschen die Interpretation.

### Schritt 9.4 — Während der Last messen

Während `kafka-load` noch sendet:

```bash
./bin/kafka-probe \
  --broker 172.20.202.41:9092 \
  --topic bench.control.v1 \
  --messages 1000 --warmup 100 --bytes 128 \
  --linger 0ms --timeout 15s \
  --csv results/control-under-load-001.csv
```

**Zeitlich überlappen lassen**: Ein kurzer 60-s-Lastlauf kann schon zu Ende sein, bevor eine lange sequentielle Probe abgeschlossen ist. Für eine echte gleichzeitige Vergleichsmessung Lastdauer entsprechend der **tatsächlich beobachteten Probe-Dauer** wählen und Start-/Stop-Timestamps in der Run-Notiz speichern.

### Schritt 9.5 — Beispiel einer Testmatrix

| Szenario | Flow-Belastung | Control-Messung |
|---|---|---|
| A – Idle | Keine zusätzliche Last | p50/p95/p99 |
| B – Low | 1.000 msg/s | p50/p95/p99 |
| C – Medium | 5.000 msg/s | p50/p95/p99 |
| D – High | 20.000 msg/s (nur wenn realistisch) | p50/p95/p99 + Fehler |
| E – Bursts | Variation mit definierter Phase | p99/Max, Lag, Drops |

Die Beispielraten sind **keine gemessenen QFX-Werte**. Durchführung mehrfach wiederholen; Testreihenfolge variieren; idle vs. load mit gleicher Kafka-/Client-/Partition-Config vergleichen. Nach Möglichkeit Kafbat UI während definierter Benchmarks stoppen (`sudo docker compose stop kafka-ui`) und anschließend starten (`sudo docker compose start kafka-ui`).

### Schritt 9.6 — Wichtige Grenzen dieser beiden Tools

- `kafka-probe` ist **bewusst sequentiell**: je ein Record, ACK abwarten, Consumer-Empfang abwarten. Das eignet sich für niedrige Control-Raten, **nicht** zur Bestimmung maximalen Durchsatzes.
- `kafka-load` erzeugt Kafka-Nachrichten und **keine sFlow-UDP-Pakete**; es misst also nicht QFX-Sampling, GoFlow2-Parser oder upstream UDP-Verluste.
- Für echte sFlow-Bursts später TRex + Juniper QFX + GoFlow2 einbeziehen.
- Die Probe nutzt `acks=all` und idempotentes Producing per franz-go-Default; der Single-Broker repliziert trotzdem nicht auf andere Broker.
- `--linger` verändert die Producer-Batching-Verzögerung, nicht die Topic-Konfiguration.
- CSV enthält `run_id`, `seq`, `ack_ms`, `e2e_ms`, `partition`, `offset`; für Reproduzierbarkeit die restliche Konfiguration zusätzlich als Run-Metadata festhalten.

---

## 10. Wissenschaftlich saubere Experimente

### Systemdaten protokollieren

Auf NUC1 in separaten Terminals:

```bash
sudo docker stats kafka44 kafka-ui
vmstat 1
# falls sysstat installiert:
iostat -xz 1
df -h /srv/kafka44/data
sudo du -sh /srv/kafka44/data
```

Auch relevant: CPU/GC/JVM-Heap, Page Cache, Kafka Request-Latency, Consumer Lag, SSD I/O Wait und gegebenenfalls UDP-Drops (GoFlow2-Host). Nicht dauerhaft hochfrequent per Kafbat UI pollen, wenn du den Benchmark als reproduzierbar deklarierst.

### Run-Notiz für jede Messung

```yaml
experiment_id: exp-YYYY-MM-DD-001
run_start_utc: "..."
run_end_utc: "..."
kafka_image: apache/kafka:4.4.0
kafka_image_digest: "..."
cluster_id: "..." # keine Zugangsdaten; nur wenn dokumentiert
manifest_git_commit: "..."
franz_go_version: "v1.18.1"
go_version: "..."
probe_host: "..."
load_host: "..."
benchmark_topics: [bench.control.v1, bench.flow.v1]
message_size_bytes: 128
producer_acks: all
producer_linger: 0ms
flow_target_rate: 5000
flow_actual_ack_rate: "..."
kafbat_ui_running: false
disk_free_gib: "..."
notes: "..."
```

**Drei strikt getrennte Latenzbegriffe:** Producer ACK ≠ App Send→Consume ≠ vollständige Closed-Loop-Verification. Über mehrere Hosts erhobene One-Way-Delays benötigen ausreichend synchronisierte Uhren (NTP/PTP). Selbst wenn zwei Maschinen synchronisiert sind, ändern Scheduling und Messinstrumentierung das Ergebnis.

**Go-Modul-Versionen reproduzierbar halten:** `go.mod` und nach dem Build `go.sum` committen, Go-Version und Host-CPU/Netz dokumentieren, optional Binaries hashen (`sha256sum bin/*`).

---

## 11. Recovery, Betrieb und Troubleshooting

### Was bleibt nach einem Crash erhalten?

| Ereignis | Erwarteter Zustand | Vorgehen |
|---|---|---|
| Kafka-Prozess neu gestartet | Topic-Daten und KRaft-Metadaten auf Bind-Mount erhalten | `docker compose ps` → `--check` |
| Docker-Container neu erstellt | Bind Mount bleibt | Broker-Logs → `--check` |
| NUC1 neu gestartet | Daten auf SSD vorhanden | Docker-Start prüfen → `--check` |
| Einzelne Topics gelöscht | Deren Daten verloren | Bewusstes `--apply` erstellt nur Struktur |
| Alle Daten gelöscht / SSD verloren | Nachrichten, Consumer-Offsets, Metadaten weg | **Separater Restore-/KRaft-Neuaufbauplan** nötig; erst danach `--apply` |
| Retention verändert | Möglicherweise vorzeitiges Löschen | Drift prüfen; **nicht** automatisch korrigieren |

### Status-Check nach einem Neustart

```bash
cd /srv/kafka44
sudo docker compose ps
sudo docker compose logs --tail=80 kafka
cd /srv/kafka44/tools
./bin/kafka-topics --check --file config/topics.json
./bin/kafka-topics --check --file config/bench.topics.json
```

`--apply` löst kein KRaft-Storage-Reset aus und rekonstruiert **keine historischen Messages**.

### Troubleshooting

| Symptom | Ursache / Maßnahme |
|---|---|
| `Kafka unreachable` | `172.20.202.41:9092` testen; Kafka läuft? Firewall/Advertised Listener? |
| `MISSING` | Topic noch nicht angelegt; erst prüfen, dann `--apply` |
| `DRIFT` | Realer Topic-Wert passt nicht zur JSON-Definition; bewusst prüfen/korrigieren |
| `topic missing` in Probe | `config/bench.topics.json` noch nicht `--apply` |
| `benchmark topic has N partitions` | Probe erfordert **eine Partition**; kein automatisches Partitions-Update |
| Go-Modul-Download scheitert | Go-/Docker-Builder benötigt Go-Proxy/Internet oder lokalen Modulcache |
| Go-Version zu alt | Go >=1.21 nutzen; nicht Ubuntu-22.04-Paketversion annehmen |
| UI sieht binären Flow nicht | GoFlow2-Protobuf benötigt Schema/Decoder; Broker speichert Bytes korrekt |
| Kein sFlow | UDP-Export, Port 6343, GoFlow2-Logs, tatsächliche QFX-Samplingdaten prüfen |
| Telegraf alles im Interface-Topic | Kafka-Output-Filter/Topic-Tag fehlt; Konfiguration vor Neustart klären |
| Lange ACK-/E2E-Latenzen | CPU, I/O, Page Cache, Netzwerk, Batch/Linger, Kafka-Broker Requests, GC betrachten |
| Zu viele Daten auf SSD | 4 × `retention.bytes` plus andere Topics; Limits sind nicht harte Disk-Quotas |
| Health bleibt `HEALTHY` | Monitorauswertung und `valid_until` fehlen; alte Compact-Werte alleine reichen nicht |

---

## 12. Abnahme-Checkliste und nächste Ausbaustufe

### Nach der Einrichtung

- [ ] Bestehende Compose-Datei gesichert und Broker weiterhin gestartet.
- [ ] `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` auf Broker aktiv.
- [ ] `go mod tidy`, `go test ./...`, alle drei `go build` erfolgreich.
- [ ] `./bin/kafka-topics --validate --file config/topics.json` erfolgreich.
- [ ] 15 NDT-Topics mit `--apply` erstellt (oder vorher schon vorhanden).
- [ ] Zweites `--check`: 15 × `OK`, 0 × `DRIFT`, 0 × `MISSING`.
- [ ] Fünf vereinbarte Topics haben `compact`, alle anderen `delete`.
- [ ] Zwei separate Benchmark-Topics bewusst erstellt; `bench.control.v1` hat 1 Partition.
- [ ] `kafka-probe` ohne Last erfolgreich und CSV gesichert.
- [ ] `kafka-load` mit geringer Rate funktioniert; `failed=0`.
- [ ] `kafka-probe` auch bei gleichzeitig aktiver Flow-Last erfolgreich.
- [ ] Reale Telegraf-/GoFlow2-Konfiguration lokalisiert, ohne laufende Dienste blind zu verändern.
- [ ] Kafka Keys, Decoder, Timestamps und tatsächliche Messrate dokumentiert.
- [ ] `go.mod`, `go.sum`, Manifests und Build-Information in Git versioniert; Kafka-Daten/CSV nicht versehentlich committed.

### Spätere Themen (bewusst noch nicht umgesetzt)

- RouteNet-/NDT-Version, Host, Datenaufnahme, Topologie-/State-Verarbeitung, Control API klären.
- Protobuf-/JSON-Schemas erst nach Beobachtung realer Datenquellen und NDT-Schnittstelle verbindlich festlegen.
- Health Heartbeat Producer, Health Monitor und Grafana-Metriken implementieren.
- State Builder mit vollständigen Device-/Interface-Objekten erst bei konkretem Bedarf.
- Validator, Ryu-Adapter und gNMI-Verifier anschließen; Correlation-IDs und Timings testen.
- Echte sFlow/TRex-Last, Lastprofile und Experiment-Archivierung ergänzen.
- Optional `kafka-probe` um asynchrone, mehrere Inflight-Nachrichten und separate Producer-/Consumer-Prozesse erweitern; diese Erweiterung ist für eine echte Durchsatzprobe nötig, nicht für den hier gewählten sequentiellen Control-Smoke-Test.

---

## 13. Quellen, Audit und Grenzen der Validierung

Primärdokumentation:

- [Apache Kafka 4.4 – Topic Configs](https://kafka.apache.org/44/configuration/topic-configs/)
- [Apache Kafka 4.4 – Broker Configs](https://kafka.apache.org/44/configuration/broker-configs/)
- [franz-go – Go-Client](https://github.com/twmb/franz-go)
- [franz-go kadm – Admin API](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kadm)
- [franz-go kgo – Producer / Consumer](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo)
- [Telegraf Kafka Output](https://docs.influxdata.com/telegraf/v1/output-plugins/kafka/)
- [GoFlow2 README](https://github.com/netsampler/goflow2/blob/main/README.md)

**Verifikation dieser Ausgabe:** Die beiden JSON-Manifests wurden eingelesen; der reine Go-`topicconfig`-Validator wurde mit Unit-Tests geprüft; sämtliche `.go`-Dateien wurden mit `gofmt` formatiert und syntaktisch geparst. **Ein vollständiger `go build`/`go test ./...` war hier nicht möglich, weil diese Laufzeitumgebung keinen Zugang zu `proxy.golang.org` hat und `franz-go` nicht lokal vorinstalliert ist.** Entsprechend sind die drei Kafka-Programme **implementiert, aber noch nicht gegen einen realen Kafka-4.4.0-Broker abgenommen**. Die Befehle in Kapitel 4/5/9 sind verbindliche Build- und Integrationstests vor dem produktiven Einsatz. **Go 1.21+ und die gepinnte franz-go-Version sind gemäß Modul-Angabe vorgesehen; Modulauflösung auf NUC1 prüfen.**

Die beigefügte Go-Lösung ersetzt die frühere Kombination `topics.tsv` (tatsächlich pipe-separiert), `init-topics.sh`, `kafka_e2e_probe.py`. Sie **übernimmt die bestehenden 15 Soll-Topics und ihre Start-Settings**, ergänzt zwei explizite, optional verwaltete Benchmark-Topics und einen Go-Load-Generator. Es gibt keine automatisierte Reset-/Delete-Funktion.

---

## 14. Anhang: vollständige Quelldateien

Der Anhang macht die Anleitung in Obsidian vollständig lesbar. Für tatsächliche Ausführung **die Dateien aus dem beigefügten ZIP verwenden**, da darin die Verzeichnisstruktur bereits korrekt ist.


### Datei 1 — `config/topics.json`

```json
{
  "schema_version": 1,
  "description": "15 NDT infrastructure topics — V1 starting values, review before deployment",
  "topics": [
    {
      "name": "net.telemetry.device.v1",
      "partitions": 4,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "delete",
        "retention.ms": "604800000",
        "retention.bytes": "2147483648",
        "segment.ms": "3600000",
        "segment.bytes": "134217728"
      }
    },
    {
      "name": "net.telemetry.interface.v1",
      "partitions": 4,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "delete",
        "retention.ms": "604800000",
        "retention.bytes": "2147483648",
        "segment.ms": "3600000",
        "segment.bytes": "134217728"
      }
    },
    {
      "name": "net.flow.sample.v1",
      "partitions": 4,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "delete",
        "retention.ms": "86400000",
        "retention.bytes": "8589934592",
        "segment.ms": "3600000",
        "segment.bytes": "134217728"
      }
    },
    {
      "name": "net.topology.node.v1",
      "partitions": 1,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "compact"
      }
    },
    {
      "name": "net.topology.link.v1",
      "partitions": 1,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "compact"
      }
    },
    {
      "name": "net.state.device.v1",
      "partitions": 1,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "compact"
      }
    },
    {
      "name": "net.state.interface.v1",
      "partitions": 1,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "compact"
      }
    },
    {
      "name": "net.control.intent.v1",
      "partitions": 1,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "delete",
        "retention.ms": "2592000000",
        "retention.bytes": "536870912",
        "segment.ms": "3600000",
        "segment.bytes": "134217728"
      }
    },
    {
      "name": "net.control.command.v1",
      "partitions": 1,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "delete",
        "retention.ms": "2592000000",
        "retention.bytes": "536870912",
        "segment.ms": "3600000",
        "segment.bytes": "134217728"
      }
    },
    {
      "name": "net.control.result.v1",
      "partitions": 1,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "delete",
        "retention.ms": "2592000000",
        "retention.bytes": "536870912",
        "segment.ms": "3600000",
        "segment.bytes": "134217728"
      }
    },
    {
      "name": "net.control.verification.v1",
      "partitions": 1,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "delete",
        "retention.ms": "2592000000",
        "retention.bytes": "536870912",
        "segment.ms": "3600000",
        "segment.bytes": "134217728"
      }
    },
    {
      "name": "net.health.heartbeat.v1",
      "partitions": 1,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "delete",
        "retention.ms": "86400000",
        "retention.bytes": "268435456",
        "segment.ms": "3600000",
        "segment.bytes": "67108864"
      }
    },
    {
      "name": "net.health.component.v1",
      "partitions": 1,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "compact"
      }
    },
    {
      "name": "net.experiment.event.v1",
      "partitions": 1,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "delete",
        "retention.ms": "7776000000",
        "retention.bytes": "1073741824",
        "segment.ms": "3600000",
        "segment.bytes": "134217728"
      }
    },
    {
      "name": "net.dlq.v1",
      "partitions": 1,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "delete",
        "retention.ms": "2592000000",
        "retention.bytes": "1073741824",
        "segment.ms": "3600000",
        "segment.bytes": "134217728"
      }
    }
  ]
}
```

### Datei 2 — `config/bench.topics.json`

```json
{
  "schema_version": 1,
  "description": "Dedicated benchmark topic; not included in 15 production NDT topics",
  "topics": [
    {
      "name": "bench.control.v1",
      "partitions": 1,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "delete",
        "retention.ms": "86400000",
        "retention.bytes": "268435456",
        "segment.ms": "3600000",
        "segment.bytes": "67108864"
      }
    },
    {
      "name": "bench.flow.v1",
      "partitions": 4,
      "replication_factor": 1,
      "config": {
        "cleanup.policy": "delete",
        "retention.ms": "86400000",
        "retention.bytes": "1073741824",
        "segment.ms": "3600000",
        "segment.bytes": "134217728"
      }
    }
  ]
}
```

### Datei 3 — `go.mod`

```go
module ndt-kafka-tools

go 1.21

require github.com/twmb/franz-go v1.18.1
```

### Datei 4 — `internal/topicconfig/config.go`

```go
// Package topicconfig parses and validates the declarative topic manifest.
// It has no external dependencies, so manifest validation can run offline.
package topicconfig

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"
)

// Manifest is the desired infrastructure configuration, not a Kafka backup.
type Manifest struct {
	SchemaVersion int     `json:"schema_version"`
	Description   string  `json:"description"`
	Topics        []Topic `json:"topics"`
}

type Topic struct {
	Name              string            `json:"name"`
	Partitions        int32             `json:"partitions"`
	ReplicationFactor int16             `json:"replication_factor"`
	Config            map[string]string `json:"config"`
}

var topicName = regexp.MustCompile(`^[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)*\.v[0-9]+$`)

func Read(path string) (Manifest, error) {
	var m Manifest
	b, err := os.ReadFile(path)
	if err != nil {
		return m, err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return m, fmt.Errorf("invalid JSON in %s: %w", path, err)
	}
	var extra interface{}
	if err := dec.Decode(&extra); err == nil {
		return m, fmt.Errorf("trailing JSON document in %s", path)
	} else if !errors.Is(err, io.EOF) {
		return m, fmt.Errorf("trailing content: %w", err)
	}
	if err := m.Validate(); err != nil {
		return m, err
	}
	return m, nil
}

func (m Manifest) Validate() error {
	if m.SchemaVersion != 1 {
		return fmt.Errorf("schema_version must be 1, got %d", m.SchemaVersion)
	}
	if len(m.Topics) == 0 {
		return fmt.Errorf("manifest has no topics")
	}
	seen := make(map[string]bool)
	allowed := map[string]bool{
		"cleanup.policy": true, "retention.ms": true, "retention.bytes": true,
		"segment.ms": true, "segment.bytes": true, "min.insync.replicas": true,
		"compression.type": true,
	}
	for _, t := range m.Topics {
		if !topicName.MatchString(t.Name) {
			return fmt.Errorf("invalid topic name %q (expected dotted lower-case name ending .vN)", t.Name)
		}
		if seen[t.Name] {
			return fmt.Errorf("duplicate topic %s", t.Name)
		}
		seen[t.Name] = true
		if t.Partitions < 1 {
			return fmt.Errorf("%s: partitions must be >= 1", t.Name)
		}
		if t.ReplicationFactor != 1 {
			return fmt.Errorf("%s: single-broker V1 requires replication_factor=1", t.Name)
		}
		if t.Config["cleanup.policy"] != "delete" && t.Config["cleanup.policy"] != "compact" {
			return fmt.Errorf("%s: cleanup.policy must be delete or compact in V1", t.Name)
		}
		for k, v := range t.Config {
			if !allowed[k] {
				return fmt.Errorf("%s: unsupported config %q; extend whitelist deliberately", t.Name, k)
			}
			if strings.TrimSpace(v) != v || v == "" {
				return fmt.Errorf("%s: empty/space-padded %q", t.Name, k)
			}
			switch k {
			case "retention.ms", "retention.bytes", "segment.ms", "segment.bytes", "min.insync.replicas":
				n, err := strconv.ParseInt(v, 10, 64)
				if err != nil || n <= 0 {
					return fmt.Errorf("%s: %s must be a positive integer", t.Name, k)
				}
			case "compression.type":
				switch v {
				case "producer", "uncompressed", "gzip", "snappy", "lz4", "zstd":
				default:
					return fmt.Errorf("%s: unsupported compression.type %q", t.Name, v)
				}
			}
		}
		if t.Config["cleanup.policy"] == "compact" {
			if _, ok := t.Config["retention.ms"]; ok {
				return fmt.Errorf("%s: compact topic must not specify delete-retention in V1", t.Name)
			}
			if _, ok := t.Config["retention.bytes"]; ok {
				return fmt.Errorf("%s: compact topic must not specify delete-retention in V1", t.Name)
			}
		}
	}
	return nil
}
```

### Datei 5 — `internal/topicconfig/config_test.go`

```go
package topicconfig

import (
	"os"
	"path/filepath"
	"testing"
)

func TestManifests(t *testing.T) {
	for _, file := range []string{"../../config/topics.json", "../../config/bench.topics.json"} {
		m, err := Read(filepath.Clean(file))
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		if len(m.Topics) == 0 {
			t.Fatal("empty manifest")
		}
	}
}
func TestDuplicateTopic(t *testing.T) {
	topic := Topic{Name: "net.a.v1", Partitions: 1, ReplicationFactor: 1, Config: map[string]string{"cleanup.policy": "delete"}}
	m := Manifest{SchemaVersion: 1, Topics: []Topic{topic, topic}}
	if err := m.Validate(); err == nil {
		t.Fatal("duplicate topic should fail")
	}
}
func TestUnknownFieldFails(t *testing.T) {
	tmp := filepath.Join(t.TempDir(), "topics.json")
	err := os.WriteFile(tmp, []byte(`{"schema_version":1,"topics":[{"name":"net.a.v1","partitions":1,"replication_factor":1,"config":{"cleanup.policy":"delete"},"typo":1}]}`), 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = Read(tmp); err == nil {
		t.Fatal("expected error for unknown JSON field")
	}
}
```

### Datei 6 — `cmd/kafka-topics/main.go`

```go
// kafka-topics reconciles a JSON topic manifest with an existing Kafka cluster.
// It NEVER deletes topics, changes existing topic configs, or changes partition counts.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"ndt-kafka-tools/internal/topicconfig"
)

func main() {
	file := flag.String("file", "config/topics.json", "topic manifest JSON path")
	broker := flag.String("broker", "172.20.202.41:9092", "Kafka bootstrap host:port")
	check := flag.Bool("check", false, "read-only: report missing topics and drift")
	apply := flag.Bool("apply", false, "create missing topics only; never modify existing topics")
	validate := flag.Bool("validate", false, "validate the JSON locally without connecting to Kafka")
	flag.Parse()
	if flag.NArg() != 0 {
		fatal("unexpected positional arguments: %v", flag.Args())
	}
	choices := 0
	for _, b := range []bool{*check, *apply, *validate} {
		if b {
			choices++
		}
	}
	if choices != 1 {
		fatal("choose exactly one of --validate, --check, --apply")
	}
	m, err := topicconfig.Read(*file)
	if err != nil {
		fatal("manifest: %v", err)
	}
	fmt.Printf("Manifest OK: %s (%d topics)\n", *file, len(m.Topics))
	if *validate {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	client, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*broker, ",")...))
	if err != nil {
		fatal("Kafka client: %v", err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	if err = client.Ping(ctx); err != nil {
		fatal("Kafka unreachable at %s: %v", *broker, err)
	}

	initial, err := admin.ListTopics(ctx)
	if err != nil {
		fatal("ListTopics: %v", err)
	}
	created := 0
	for _, t := range m.Topics {
		if initial.Has(t.Name) {
			continue
		}
		if !*apply {
			continue
		}
		conf := make(map[string]*string, len(t.Config))
		for k, v := range t.Config {
			vv := v
			conf[k] = &vv
		}
		result, err := admin.CreateTopic(ctx, t.Partitions, t.ReplicationFactor, conf, t.Name)
		if err != nil || result.Err != nil {
			fatal("CREATE %s failed: call=%v kafka=%v (%s)", t.Name, err, result.Err, result.ErrMessage)
		}
		created++
		fmt.Printf("CREATED %s partitions=%d rf=%d\n", t.Name, t.Partitions, t.ReplicationFactor)
	}

	// Read again after creation, because metadata visibility can lag creation briefly.
	var current kadm.TopicDetails
	for i := 0; i < 12; i++ {
		current, err = admin.ListTopics(ctx)
		if err != nil {
			fatal("ListTopics after create: %v", err)
		}
		allVisible := true
		for _, t := range m.Topics {
			if !current.Has(t.Name) && *apply {
				allVisible = false
			}
		}
		if allVisible {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	missing, drift, ok := 0, 0, 0
	for _, t := range m.Topics {
		detail, exists := current[t.Name]
		if !exists || detail.Err != nil {
			fmt.Printf("MISSING %s (metadata error=%v)\n", t.Name, detail.Err)
			missing++
			continue
		}
		issues := []string{}
		if int32(len(detail.Partitions)) != t.Partitions {
			issues = append(issues, fmt.Sprintf("partitions actual=%d expected=%d", len(detail.Partitions), t.Partitions))
		}
		for p, partition := range detail.Partitions {
			if int16(len(partition.Replicas)) != t.ReplicationFactor {
				issues = append(issues, fmt.Sprintf("partition=%d replication actual=%d expected=%d", p, len(partition.Replicas), t.ReplicationFactor))
			}
		}
		configs, configErr := admin.DescribeTopicConfigs(ctx, t.Name)
		if configErr != nil {
			fatal("DescribeTopicConfigs %s: %v", t.Name, configErr)
		}
		configResult, err := configs.On(t.Name, nil)
		if err != nil || configResult.Err != nil {
			fatal("DescribeTopicConfigs %s: %v / %v", t.Name, err, configResult.Err)
		}
		actual := make(map[string]string)
		for _, c := range configResult.Configs {
			if c.Value != nil {
				actual[c.Key] = *c.Value
			}
		}
		keys := make([]string, 0, len(t.Config))
		for k := range t.Config {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			want := t.Config[k]
			got, found := actual[k]
			if !found || (k == "cleanup.policy" && !samePolicy(got, want)) || (k != "cleanup.policy" && got != want) {
				issues = append(issues, fmt.Sprintf("%s actual=%q expected=%q", k, got, want))
			}
		}
		if len(issues) > 0 {
			fmt.Printf("DRIFT   %s: %s\n", t.Name, strings.Join(issues, "; "))
			drift++
		} else {
			fmt.Printf("OK      %s (%d partitions)\n", t.Name, t.Partitions)
			ok++
		}
	}
	fmt.Printf("SUMMARY total=%d ok=%d created=%d missing=%d drift=%d\n", len(m.Topics), ok, created, missing, drift)
	if missing > 0 || drift > 0 {
		os.Exit(2)
	}
}

// Kafka may represent a policy list in a different order; V1 only allows one.
func samePolicy(got, want string) bool {
	a := strings.Split(got, ",")
	b := strings.Split(want, ",")
	if len(a) != len(b) {
		return false
	}
	sort.Strings(a)
	sort.Strings(b)
	return strings.Join(a, ",") == strings.Join(b, ",")
}

func fatal(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, "ERROR: "+format+"\n", args...)
	os.Exit(1)
}
```

### Datei 7 — `cmd/kafka-probe/main.go`

```go
// kafka-probe measures sequential application send -> broker ack -> consumer
// visibility on one dedicated one-partition Kafka topic. Not switch E2E latency.
package main

import (
	"context"
	"crypto/rand"
	"encoding/csv"
	"encoding/hex"
	"flag"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type sample struct {
	Seq       int
	AckMS     float64
	E2EMS     float64
	Partition int32
	Offset    int64
}

func main() {
	broker := flag.String("broker", "172.20.202.41:9092", "Kafka bootstrap endpoint")
	topic := flag.String("topic", "bench.control.v1", "dedicated benchmark topic; MUST already exist")
	messages := flag.Int("messages", 500, "measured messages (sequential)")
	warmup := flag.Int("warmup", 30, "warmup messages excluded from summary")
	bytesPerRecord := flag.Int("bytes", 128, "payload bytes per record")
	timeout := flag.Duration("timeout", 15*time.Second, "timeout per message (e.g. 15s)")
	linger := flag.Duration("linger", 0, "producer linger (e.g. 0ms)")
	interval := flag.Duration("interval", 0, "optional pause after each message, e.g. 10ms")
	csvPath := flag.String("csv", "", "optional output CSV filename; errors if file already exists")
	flag.Parse()
	if *messages < 1 || *warmup < 0 || *bytesPerRecord < 1 || *bytesPerRecord > 1048576 || *timeout <= 0 || *linger < 0 || *interval < 0 {
		fatal("invalid count, warmup, size, timeout, linger, or interval")
	}
	idBytes := make([]byte, 8)
	if _, err := rand.Read(idBytes); err != nil {
		fatal("random ID: %v", err)
	}
	runID := hex.EncodeToString(idBytes)
	seed := strings.Split(*broker, ",")

	adminClient, err := kgo.NewClient(kgo.SeedBrokers(seed...))
	if err != nil {
		fatal("admin client: %v", err)
	}
	defer adminClient.Close()
	admin := kadm.NewClient(adminClient)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	meta, err := admin.ListTopics(ctx, *topic)
	cancel()
	if err != nil {
		fatal("topic metadata: %v", err)
	}
	detail, exists := meta[*topic]
	if !exists || detail.Err != nil {
		fatal("benchmark topic %q missing; run kafka-topics with config/bench.topics.json --apply first", *topic)
	}
	if len(detail.Partitions) != 1 {
		fatal("benchmark topic %q has %d partitions; this probe requires exactly one", *topic, len(detail.Partitions))
	}
	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Second)
	ends, err := admin.ListEndOffsets(ctx, *topic)
	cancel()
	if err != nil {
		fatal("fetch end offsets: %v", err)
	}
	end, found := ends.Lookup(*topic, 0)
	if !found || end.Err != nil || end.Offset < 0 {
		fatal("end offset unavailable: %v", end.Err)
	}

	// Direct assignment at a SNAPSHOT numeric offset prevents the classic
	// subscribe-latest race (first consumer fetch AFTER producer sends).
	consumer, err := kgo.NewClient(kgo.SeedBrokers(seed...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
		*topic: {0: kgo.NewOffset().At(end.Offset)},
	}))
	if err != nil {
		fatal("consumer: %v", err)
	}
	defer consumer.Close()
	producer, err := kgo.NewClient(
		kgo.SeedBrokers(seed...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(*linger),
	)
	if err != nil {
		fatal("producer: %v", err)
	}
	defer producer.Close()

	var writer *csv.Writer
	var file *os.File
	if *csvPath != "" {
		file, err = os.OpenFile(*csvPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
		if err != nil {
			fatal("CSV output: %v", err)
		}
		defer file.Close()
		writer = csv.NewWriter(file)
		if err := writer.Write([]string{"run_id", "seq", "ack_ms", "e2e_ms", "partition", "offset"}); err != nil {
			fatal("CSV header: %v", err)
		}
		defer writer.Flush()
	}

	payload := make([]byte, *bytesPerRecord)
	for i := range payload {
		payload[i] = 'x'
	}
	results := make([]sample, 0, *messages)
	fmt.Printf("run_id=%s broker=%s topic=%s start_offset=%d measured=%d warmup=%d bytes=%d linger=%s interval=%s\n", runID, *broker, *topic, end.Offset, *messages, *warmup, *bytesPerRecord, linger.String(), interval.String())
	fmt.Println("Measurement: sequential ProduceSync (ack=all) plus consumer visibility; includes client processing and scheduling. NOT one-way broker latency.")
	for i := 0; i < *messages+*warmup; i++ {
		key := fmt.Sprintf("%s:%d", runID, i)
		start := time.Now() // monotonic within this process, even though time.Time is printable
		msgCtx, msgCancel := context.WithTimeout(context.Background(), *timeout)
		sent := producer.ProduceSync(msgCtx, &kgo.Record{Topic: *topic, Key: []byte(key), Value: payload})
		ackTime := time.Since(start)
		sendErr := sent.FirstErr()
		msgCancel()
		if sendErr != nil {
			fatal("send message %d: %v", i, sendErr)
		}
		deadline := time.Now().Add(*timeout)
		var got *kgo.Record
		for got == nil {
			pollCtx, pollCancel := context.WithDeadline(context.Background(), deadline)
			fetches := consumer.PollFetches(pollCtx)
			pollCancel()
			if err := fetches.Err(); err != nil {
				fatal("consumer poll for message %d: %v", i, err)
			}
			fetches.EachRecord(func(r *kgo.Record) {
				if string(r.Key) == key {
					got = r
				}
			})
			if time.Now().After(deadline) && got == nil {
				fatal("timeout waiting for message %d (ensure benchmark topic is idle)", i)
			}
		}
		if i >= *warmup {
			v := sample{Seq: i - *warmup, AckMS: float64(ackTime) / float64(time.Millisecond), E2EMS: float64(time.Since(start)) / float64(time.Millisecond), Partition: got.Partition, Offset: got.Offset}
			results = append(results, v)
			if writer != nil {
				err = writer.Write([]string{runID, strconv.Itoa(v.Seq), fmt.Sprintf("%.6f", v.AckMS), fmt.Sprintf("%.6f", v.E2EMS), strconv.Itoa(int(v.Partition)), strconv.FormatInt(v.Offset, 10)})
				if err != nil {
					fatal("write CSV record: %v", err)
				}
			}
		}
		if *interval > 0 {
			time.Sleep(*interval)
		}
	}
	if writer != nil {
		writer.Flush()
		if err := writer.Error(); err != nil {
			fatal("flush CSV: %v", err)
		}
	}
	acks, e2es := make([]float64, 0, len(results)), make([]float64, 0, len(results))
	for _, v := range results {
		acks = append(acks, v.AckMS)
		e2es = append(e2es, v.E2EMS)
	}
	printSummary("producer_ack", acks)
	printSummary("app_send_to_consume", e2es)
	fmt.Println("IMPORTANT: Run from a separate client host for comparable NUC1 load experiments; do not confuse this metric with NDT-Ryu-gNMI verification.")
}

func printSummary(name string, values []float64) {
	sort.Float64s(values)
	sum := 0.0
	for _, v := range values {
		sum += v
	}
	p := func(q float64) float64 {
		index := int(math.Ceil(q/100*float64(len(values)))) - 1
		if index < 0 {
			index = 0
		}
		return values[index]
	}
	fmt.Printf("%s n=%d mean=%.3fms p50=%.3fms p95=%.3fms p99=%.3fms max=%.3fms\n", name, len(values), sum/float64(len(values)), p(50), p(95), p(99), values[len(values)-1])
}
func fatal(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, "ERROR: "+format+"\n", args...)
	os.Exit(1)
}
```

### Datei 8 — `cmd/kafka-load/main.go`

```go
// kafka-load produces rate-limited synthetic Kafka records for controlled
// interference experiments. It is NOT a real sFlow packet generator.
package main

import (
	"context"
	"crypto/rand"
	"flag"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	broker := flag.String("broker", "172.20.202.41:9092", "Kafka endpoint")
	topic := flag.String("topic", "bench.flow.v1", "precreated synthetic flow topic")
	rate := flag.Int("rate", 5000, "target records per second")
	duration := flag.Duration("duration", 30*time.Second, "load duration")
	payloadBytes := flag.Int("bytes", 256, "value bytes per record")
	linger := flag.Duration("linger", 5*time.Millisecond, "producer linger")
	flag.Parse()
	if *rate < 1 || *rate > 1000000 || *duration <= 0 || *payloadBytes < 1 || *payloadBytes > 1048576 || *linger < 0 {
		fatal("invalid rate, duration, size or linger")
	}
	check, err := kgo.NewClient(kgo.SeedBrokers(*broker))
	if err != nil {
		fatal("client: %v", err)
	}
	ad := kadm.NewClient(check)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	topics, err := ad.ListTopics(ctx, *topic)
	cancel()
	check.Close()
	if err != nil || !topics.Has(*topic) {
		fatal("topic %q absent or metadata error; apply config/bench.topics.json first: %v", *topic, err)
	}

	client, err := kgo.NewClient(kgo.SeedBrokers(*broker), kgo.ProducerLinger(*linger), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		fatal("producer: %v", err)
	}
	defer client.Close()
	payload := make([]byte, *payloadBytes)
	if _, err = rand.Read(payload); err != nil {
		fatal("random payload: %v", err)
	}
	var acked, failed atomic.Int64
	start := time.Now()
	end := start.Add(*duration)
	clock := time.NewTicker(100 * time.Millisecond)
	defer clock.Stop()
	var sent int64
	for now := range clock.C {
		if now.After(end) {
			break
		}
		// Use target cumulative count, distributing records over 100ms ticks.
		expected := int64(float64(*rate) * now.Sub(start).Seconds())
		for sent < expected {
			if time.Now().After(end) {
				break
			}
			key := []byte(fmt.Sprintf("flow-%d", sent%32768))
			sent++
			client.Produce(context.Background(), &kgo.Record{Topic: *topic, Key: key, Value: payload}, func(_ *kgo.Record, err error) {
				if err != nil {
					failed.Add(1)
				} else {
					acked.Add(1)
				}
			})
		}
	}
	flushCtx, flushCancel := context.WithTimeout(context.Background(), 30*time.Second)
	err = client.Flush(flushCtx)
	flushCancel()
	if err != nil {
		fatal("flush: %v", err)
	}
	elapsed := time.Since(start).Seconds()
	fmt.Printf("topic=%s broker=%s rate_target=%d/s elapsed=%.3fs sent=%d acked=%d failed=%d effective_ack_rate=%.1f/s\n", *topic, *broker, *rate, elapsed, sent, acked.Load(), failed.Load(), float64(acked.Load())/elapsed)
	if failed.Load() > 0 {
		os.Exit(2)
	}
}
func fatal(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, "ERROR: "+format+"\n", args...)
	os.Exit(1)
}
```

> [!warning] Keine automatische Datenlöschung
> Alle Dateien oben sind Quellcode/JSON-Sollkonfiguration. Sie **setzen noch nichts auf NUC1 um**, bis du sie dort installierst, `go mod tidy`, `go test ./...` und einen erfolgreichen `--check`/`--apply` ausführst.
