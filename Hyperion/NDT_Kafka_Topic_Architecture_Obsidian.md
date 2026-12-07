---
title: Kafka Topic Architecture for Network Digital Twin
aliases:
  - NDT Kafka Topic Design
  - Kafka Topic Schema NDT
tags:
  - kafka
  - ndt
  - telemetry
  - gnmi
  - goflow2
  - sflow
  - closed-loop
  - master-thesis
created: 2026-11-25
kafka_reference: "Apache Kafka 4.4"
---

# Kafka Topic Architecture for a Network Digital Twin

> [!abstract]
> Diese Notiz beschreibt, wie ein zentraler Kafka-Hub für einen Network Digital Twin aufgebaut werden sollte: **Topic-Aufteilung, Keys, Headers, Payload-Schemas, Partitionierung, Retention, Compaction, Consumer Groups, Closed-Loop Replies, Fehlererkennung und Replay**.
>
> Ziel ist nicht, möglichst viele Topics zu erzeugen, sondern Daten mit **unterschiedlicher Semantik, Frequenz, Retention und Verarbeitungslogik** sauber voneinander zu trennen.

# 1. Grundidee

```text
QFX
├── gNMI → Telegraf → Device / Interface Telemetry
├── sFlow → GoFlow2 → Flow Samples
└── Ryu / Controller → Topology / Control State

                         ↓

                      KAFKA

                         ↓

        ┌────────────────┼─────────────────┐
        │                │                 │
       NDT          Monitoring       State Builder
        │
        │ Optimization
        ↓
   Control Intent
        ↓
     Validator
        ↓
  Control Command
        ↓
      Ryu
        ↓
       QFX
        ↓
     Telemetry
        ↓
   Verification
```

Der Kafka-Hub erfüllt dabei fünf Aufgaben:

1. **Live-Verteilung** neuer Netzwerkzustände.
2. **Entkopplung** von Producer und Consumer.
3. **Replay** vergangener Netzwerkereignisse.
4. **Current-State-Bereitstellung** für schnellen NDT-Bootstrap.
5. **Closed-Loop-Kommunikation** zwischen NDT und Netzwerksteuerung.

# 2. Die wichtigste Designregel

> [!important]
> **Ein Topic sollte eine klar definierte semantische Datenklasse repräsentieren.**

Nicht:

```text
net.everything
```

und auch nicht:

```text
sw01.cpu
sw01.port1
sw01.port2
sw02.cpu
...
```

Sondern:

```text
net.telemetry.device.v1
net.telemetry.interface.v1
net.flow.sample.v1

net.topology.node.v1
net.topology.link.v1

net.state.device.v1
net.state.interface.v1

net.control.intent.v1
net.control.command.v1
net.control.result.v1
net.control.verification.v1

net.health.component.v1
net.experiment.event.v1
net.dlq.v1
```

Die **Entität** wird normalerweise über den Kafka-Key identifiziert und nicht über einen eigenen Topic-Namen.

# 3. Kafka Record: Was steckt in einer Nachricht?

Ein Kafka Record besteht konzeptionell aus:

```text
Topic
Partition
Offset
Timestamp
Key
Value
Headers
```

## Topic

Definiert die **Datenklasse**.

Beispiel:

```text
net.telemetry.interface.v1
```

## Partition

Ein Topic besteht aus einer oder mehreren Partitionen:

```text
net.telemetry.interface.v1

Partition 0
Partition 1
Partition 2
Partition 3
```

Kafka garantiert Reihenfolge nur **innerhalb einer Partition**.

## Offset

Innerhalb jeder Partition erhält jeder Record eine fortlaufende Nummer:

```text
Partition 2:

offset 500
offset 501
offset 502
```

Der Offset ist keine globale Event-ID.

## Key

Der Key entscheidet standardmäßig, in welche Partition ein Record geschrieben wird.

Beispiel:

```text
Key = SW01|xe-0/0/1
```

Alle Records mit demselben Key landen bei stabiler Partitionsanzahl normalerweise in derselben Partition.

Dadurch erhält man:

```text
SW01|xe-0/0/1

UP
counter=100
counter=200
DOWN
UP
```

in korrekter Reihenfolge.

## Value

Der Value enthält den eigentlichen fachlichen Payload.

Beispiel:

```json
{
  "device_id": "SW01",
  "interface_id": "xe-0/0/1",
  "in_octets": 18273645,
  "oper_status": "UP"
}
```

Für euren Aufbau sollte der Value vorzugsweise **Protobuf** sein.

## Headers

Headers enthalten kleine zusätzliche Metadaten:

```text
event_type=interface.telemetry
schema_version=1
source_type=telegraf
content_type=application/x-protobuf
correlation_id=...
```

> [!warning]
> Headers beeinflussen mit dem normalen Kafka-Partitioner **nicht** die Partitionierung.
>
> Für Ordering und Compaction ist der **Key** entscheidend.

# 4. Topic-Naming

Empfohlen:

```text
net.<domain>.<entity>.<version>
```

Beispiele:

```text
net.telemetry.device.v1
net.telemetry.interface.v1
net.flow.sample.v1
net.state.interface.v1
net.control.command.v1
```

Regeln:

- alles lowercase
- semantische Namen
- keine IP-Adressen im Topic-Namen
- keine Switch-Namen im Topic-Namen
- keine Experiment-ID im Topic-Namen
- Versionsnummer am Ende
- möglichst konsistent `.` als Trennzeichen

Nicht:

```text
SW01_CPU
flow-protobuf-new-new
test123
telemetry_final
```

Sondern:

```text
net.telemetry.device.v1
net.flow.sample.v1
```

# 5. Empfohlene Topic-Struktur

| Topic | Inhalt | Producer | Key | Cleanup | Start-Partitionen | Consumer |
|---|---|---|---|---|---:|---|
| `net.telemetry.device.v1` | CPU, RAM, Temperatur, Hardware-State | Telegraf | `device_id` | `delete` | 4 | NDT, Monitoring, Health |
| `net.telemetry.interface.v1` | Interface Status, Counter, Drops, Errors | Telegraf | `device_id|interface_id` | `delete` | 4–8 | NDT, State Builder, Monitoring |
| `net.flow.sample.v1` | sFlow / GoFlow2 Flow Records | GoFlow2 | `device_id|flow_hash` | `delete` | 4–8 | NDT, Traffic Analysis |
| `net.topology.node.v1` | Nodes / Switches | Ryu / Topology Service | `device_id` | `compact` | 2–4 | NDT |
| `net.topology.link.v1` | Links zwischen Nodes | Ryu / Topology Service | `link_id` | `compact` | 2–4 | NDT |
| `net.state.device.v1` | aktuellster konsolidierter Device-State | State Builder | `device_id` | `compact` | 4 | NDT Bootstrap |
| `net.state.interface.v1` | aktuellster Interface-State | State Builder | `device_id|interface_id` | `compact` | 4–8 | NDT Bootstrap |
| `net.control.intent.v1` | High-Level-Entscheidung des NDT | NDT | `target_scope` | `delete` | 2–4 | Validator |
| `net.control.command.v1` | konkreter validierter Steuerbefehl | Control Service | `target_device` | `delete` | 2–4 | Ryu Adapter |
| `net.control.result.v1` | Ergebnis der Command-Ausführung | Ryu Adapter | `command_id` | `delete` | 2–4 | NDT, Health |
| `net.control.verification.v1` | physische Verifikation des Commands | Verification Service | `command_id` | `delete` | 2–4 | NDT, Health |
| `net.health.component.v1` | aktueller Health-State aller Komponenten | Health Service | `component_id` | `compact` | 2–4 | Grafana, NDT |
| `net.experiment.event.v1` | Run Start/Stop, TRex Load, Experiment-Metadaten | ExperimentRunner | `experiment_id` | `delete` | 2 | Evaluation |
| `net.dlq.v1` | fehlerhafte / nicht interpretierbare Events | Consumer/Processor | `event_id` | `delete` | 2 | Debugging |

> [!note]
> Da zunächst **ein Kafka-Broker** verwendet wird, gilt überall `replication-factor=1`.
>
> Mehrere Partitionen können trotzdem sinnvoll sein, weil sie Consumer-Parallelität ermöglichen und unterschiedliche Keys voneinander entkoppeln.

# 6. Device Telemetry

## `net.telemetry.device.v1`

Für Device-weite Zustände:

```text
CPU
Memory
Temperature
Fan
Power
Chassis
Device health
```

### Key

```text
SW01
```

Alle Device-State-Events eines Geräts bleiben dadurch geordnet.

### Beispiel Payload

```json
{
  "device_id": "SW01",
  "metrics": {
    "cpu_utilization": 47.2,
    "temperature_c": 42.0
  },
  "source_timestamp_ns": 1234567890,
  "collector_timestamp_ns": 1234567990,
  "gnmi_origin": "openconfig",
  "gnmi_path": "/components/component/state"
}
```

### Retention

Startwert:

```text
7 Tage
```

Begründung:

- Replay möglich
- Experimente können erneut ausgewertet werden
- Device-Datenmenge typischerweise geringer als Flow-Daten

# 7. Interface Telemetry

## `net.telemetry.interface.v1`

Für:

```text
oper-status
admin-status
in-octets
out-octets
errors
discards
drops
utilization
queue state
```

Key:

```text
SW01|xe-0/0/1
```

Nicht:

```text
event_id
```

und nicht:

```text
random UUID
```

Warum?

Weil die zeitliche Reihenfolge **pro Interface** erhalten werden soll.

# 8. Wie granular sollte ein Telemetry Record sein?

## Variante A – eine Metric pro Record

```text
Record 1 = in_octets
Record 2 = out_octets
Record 3 = errors
Record 4 = drops
```

Vorteil:
- sehr einfach

Nachteil:
- sehr viele Kafka Records
- hoher Record-/Header-Overhead

## Variante B – kompletter Switch in einem Record

```text
Record = alle Ports + CPU + Temperature + ...
```

Vorteil:
- wenige Records

Nachteile:
- große Messages
- schlechte Parallelisierung
- kleines Update erzeugt großes Event

## Empfohlene Variante C – kohärente Entität pro Record

Beispiel:

```text
ein Interface
+
alle gleichzeitig beobachteten Interface-Felder
```

```json
{
  "device_id": "SW01",
  "interface_id": "xe-0/0/1",
  "oper_status": "UP",
  "in_octets": 123,
  "out_octets": 456,
  "errors": 0,
  "timestamp": "..."
}
```

> [!success]
> Für euren Aufbau ist **ein Record pro logisch zusammengehöriger Entität / Update-Gruppe** wahrscheinlich der beste Kompromiss.

# 9. Verbindung zu gNMI / YANG

Für gNMI-Telemetrie sollte das Kafka-Schema nicht das komplette YANG-Modell kopieren.

Stattdessen:

```text
YANG
  ↓
definiert Semantik

inputs.gnmi
  ↓
definiert tatsächlich abonnierte Paths

Telegraf
  ↓
normalisiert Daten

Kafka Canonical Event
```

Im Kafka Event sollten wichtige Provenance-Informationen erhalten bleiben:

```text
gnmi_origin
gnmi_path
yang_module
yang_revision
subscription_name
```

Beispiel:

```json
{
  "device_id": "SW01",
  "interface_id": "xe-0/0/1",
  "metric": "in_octets",
  "value": 192837465,
  "gnmi_origin": "openconfig",
  "gnmi_path": "/interfaces/interface/state/counters/in-octets",
  "yang_module": "openconfig-interfaces",
  "source_timestamp_ns": 123456789
}
```

Dadurch verliert der zentrale Hub die ursprüngliche Netzwerksemantik nicht.

# 10. Flow Topic

## `net.flow.sample.v1`

Producer:

```text
QFX
 ↓ sFlow
GoFlow2
 ↓ Protobuf
Kafka
```

Die bereits bestehende GoFlow2-Protobuf-Repräsentation sollte nach Möglichkeit weiterverwendet werden, statt dieselben Flow-Daten unnötig neu zu serialisieren.

## Flow Key

Naive Variante:

```text
hash(srcIP,dstIP,srcPort,dstPort,protocol)
```

Das ist der klassische 5-Tuple.

Problem:
Ein sehr großer Flow kann eine einzelne Partition stark belasten.

Für euer System besser:

```text
device_id|flow_hash
```

Beispiel:

```text
SW03|8a73e12f
```

Damit werden Beobachtungen desselben Flows **auf demselben Switch** geordnet.

Der globale `flow_id` bleibt zusätzlich im Payload erhalten.

# 11. Topology Topics

Topologie hat eine andere Semantik als hochfrequente Telemetrie.

## `net.topology.node.v1`

Key:

```text
SW01
```

Value:

```json
{
  "device_id": "SW01",
  "management_ip": "...",
  "device_type": "QFX",
  "state": "ACTIVE"
}
```

## `net.topology.link.v1`

Key sollte stabil sein.

Beispiel:

```text
SW01|xe-0/0/1->SW03|xe-0/0/7
```

oder ein deterministisch erzeugter `link_id`.

Value:

```json
{
  "link_id": "...",
  "source_device": "SW01",
  "source_interface": "xe-0/0/1",
  "destination_device": "SW03",
  "destination_interface": "xe-0/0/7",
  "capacity_bps": 10000000000,
  "state": "UP"
}
```

# 12. Warum Topology und State `compact` verwenden

Kafka Log Compaction behält langfristig den neuesten Wert pro Key.

Beispiel:

```text
Key = link-13

UP
DOWN
UP
```

Nach Compaction bleibt der aktuelle Wert erhalten:

```text
link-13 = UP
```

Geeignet für:

```text
Topology
Current Device State
Current Interface State
Health
```

> [!warning]
> Compaction passiert asynchron.
>
> Ein compacted Topic enthält nicht garantiert jederzeit exakt nur einen Record pro Key.

# 13. Tombstones bei compacted Topics

Wenn ein Objekt vollständig entfernt werden soll:

```text
Key = link-13
Value = null
```

Das ist ein Tombstone.

Damit kann z. B. ein dauerhaft entfernter Link aus einem compacted State Topic gelöscht werden.

Wichtig:

> Compaction funktioniert nur sinnvoll mit stabilen, nicht-null Keys.

# 14. Event Topics vs. State Topics

## Event Topic

```text
net.telemetry.interface.v1
```

enthält Historie:

```text
UP
DOWN
UP
counter=...
counter=...
```

## State Topic

```text
net.state.interface.v1
```

enthält logisch den aktuellen Zustand:

```text
Key: SW01|xe-0/0/1

UP
utilization=64%
last_update=...
```

## Warum beide?

### Live Betrieb

```text
telemetry.interface
        ↓
       NDT
```

### NDT Restart

Der NDT muss nicht sieben Tage Telemetrie replayen.

Er liest:

```text
state.device
state.interface
topology.node
topology.link
```

und erhält schnell einen aktuellen Snapshot.

Danach verarbeitet er Live Events.

# 15. State Builder

State Topics sollten nicht direkt parallel von allen Collectors geschrieben werden.

Besser:

```text
Telegraf
   ↓
telemetry.interface
   ↓
State Builder
   ↓
state.interface
```

Der State Builder kann zusätzlich berechnen:

```text
utilization
state freshness
rate from counters
derived status
```

# 16. Kafka Keys – vollständige Regeln

Ein guter Kafka-Key sollte:

1. stabil sein
2. dieselbe logische Entität immer gleich identifizieren
3. nicht ständig wechseln
4. genug unterschiedliche Werte für Verteilung besitzen
5. genau die Entität repräsentieren, deren Reihenfolge relevant ist

## Empfohlene Keys

| Datenklasse | Key |
|---|---|
| Device Telemetry | `device_id` |
| Interface Telemetry | `device_id|interface_id` |
| Flow Sample | `device_id|flow_hash` |
| Node State | `device_id` |
| Link State | `link_id` |
| Current Device State | `device_id` |
| Current Interface State | `device_id|interface_id` |
| Health | `component_id` |
| Control Intent | `target_scope` |
| Control Command | `target_device` |
| Control Result | `command_id` |
| Verification | `command_id` |
| Experiment Event | `experiment_id` |

# 17. Warum `event_id` kein guter Key ist

Wenn jeder Event eine UUID bekommt:

```text
event-123
event-124
event-125
```

können drei Events desselben Interfaces auf verschiedene Partitionen verteilt werden.

Du verlierst:

```text
per-interface ordering
```

Deshalb:

```text
event_id → Payload/Header
entity_id → Kafka Key
```

# 18. Hot Keys

Ein Key kann zum Hotspot werden.

Beispiel:

```text
Key = SW01
```

und SW01 erzeugt 80 % aller Events.

Dann landet alles auf einer Partition.

Deshalb für Interface-Level:

```text
SW01|xe-0/0/1
SW01|xe-0/0/2
SW01|xe-0/0/3
```

Das verteilt die Last besser.

# 19. Partition Count

Mehr Partitionen bedeuten:

```text
mehr mögliche Parallelität
```

aber auch:

```text
mehr Kafka-Metadaten
mehr Files
mehr Consumer-Coordination
komplexeres Ordering
```

Für euer Testbed mit acht Switches und zunächst einem Broker:

```text
device telemetry       4
interface telemetry    4 oder 8
flow                    4 oder 8
topology                2
state                   4
control                 2
health                  2
experiment              2
```

Nicht direkt 50 oder 100 Partitionen.

# 20. Partitionszahl später erhöhen

> [!warning]
> Wenn die Partitionszahl geändert wird, kann sich die Hash→Partition-Zuordnung eines Keys ändern.

Beispiel:

```text
vorher:
SW01|port1 → Partition 2

nach Erhöhung:
SW01|port1 → Partition 5
```

Neue Records können damit in einer anderen Partition landen.

Für stark ordering-sensitive Topics, insbesondere Control, Partitionszahl mit Reserve planen und nicht ständig verändern.

# 21. Consumer Groups

Ein Topic kann unabhängig von mehreren Systemen konsumiert werden:

```text
net.telemetry.interface.v1
          │
     ┌────┼────────┐
     ↓    ↓        ↓
    NDT State   Monitoring
       Builder
```

Consumer Groups:

```text
ndt-live-v1
state-builder-v1
monitoring-exporter-v1
health-detector-v1
```

Jede Group erhält logisch den vollständigen Stream.

Innerhalb einer Group werden Partitionen auf Consumer verteilt.

# 22. Consumer Parallelität

Beispiel:

```text
8 Partitions
4 Consumer
```

→ gute Parallelität.

Bei:

```text
12 Consumer
8 Partitions
```

bleiben einige Consumer ohne Partition.

Faustregel:

> Anzahl aktiver Consumer einer Group sollte nicht deutlich größer als die Partitionszahl sein.

# 23. Headers – was gehört hinein?

Headers sollten **kleine technische Metadaten** enthalten.

Empfohlen:

```text
event_type
schema_version
content_type
source_type
source_id
correlation_id
causation_id
experiment_id
trace_id
```

# 24. Empfohlenes Header Set

## Normale Telemetrie

```text
event_type=interface.telemetry
schema_version=1
content_type=application/x-protobuf
source_type=telegraf
source_id=nuc1
```

Optional:

```text
experiment_id=run-2026-11-25-001
```

## Control

```text
event_type=control.command
schema_version=1
correlation_id=loop-7821
causation_id=intent-981
source_type=control-service
source_id=control-01
```

# 25. Was NICHT nur in Headers gehört

Kritische fachliche Information sollte auch im Value stehen.

Besser:

```text
Header:
correlation_id=loop-7821

Payload:
command_id=cmd-123
correlation_id=loop-7821
...
```

Dann bleibt der Payload auch bei Export, Replay oder Archiv vollständig interpretierbar.

# 26. Headers sind keine Datenbank-Indexes

Kafka kann nicht effizient sagen:

```text
gib mir alle Records,
deren correlation_id = XYZ ist
```

nur weil die Information im Header steht.

Headers helfen bei:

```text
Routing im Consumer
Tracing
Debugging
Middleware
Schema Dispatch
```

nicht als Query-Index.

# 27. Timestamp Design

Für die Thesis sollte jedes Telemetry Event mehrere Zeiten besitzen:

```text
source_timestamp_ns
collector_timestamp_ns
producer_timestamp_ns
```

Der NDT kann zusätzlich erfassen:

```text
consumer_timestamp_ns
ndt_apply_timestamp_ns
```

Bedeutung:

- `source_timestamp_ns`: Zustand entstand auf dem QFX
- `collector_timestamp_ns`: Telegraf/GoFlow2 sah ihn
- `producer_timestamp_ns`: Event wurde an Kafka übergeben
- Kafka Record Timestamp: technischer Kafka-Timestamp
- `ndt_apply_timestamp_ns`: Zustand wurde im Twin übernommen

Topic sollte grundsätzlich:

```text
message.timestamp.type=CreateTime
```

verwenden.

# 28. Messbare Latenzen

```text
collector_delay =
collector_timestamp - source_timestamp

producer_delay =
producer_timestamp - collector_timestamp

ndt_pipeline_delay =
ndt_apply_timestamp - producer_timestamp

end_to_end_state_freshness =
ndt_apply_timestamp - source_timestamp
```

> [!important]
> Dafür müssen QFX, NUCs und NDT-Hosts ausreichend gut zeitlich synchronisiert sein.

# 29. Schema Design

Gemeinsames logisches Envelope:

```protobuf
message EventEnvelope {
  string event_id = 1;
  string event_type = 2;
  string source_id = 3;
  string source_type = 4;
  int64 source_timestamp_ns = 5;
  int64 collector_timestamp_ns = 6;
  int64 producer_timestamp_ns = 7;
  string schema_version = 8;
  string experiment_id = 9;
  string correlation_id = 10;
  string causation_id = 11;
  bytes payload = 12;
}
```

# 30. Telemetry Payload

```protobuf
message InterfaceTelemetry {
  string device_id = 1;
  string interface_id = 2;
  string oper_status = 3;
  uint64 in_octets = 4;
  uint64 out_octets = 5;
  uint64 in_errors = 6;
  uint64 out_errors = 7;
  string gnmi_origin = 8;
  string gnmi_path = 9;
  string yang_module = 10;
  string yang_revision = 11;
  string subscription_name = 12;
}
```

Das konkrete Schema sollte aus euren tatsächlichen `inputs.gnmi`-Subscriptions und den zugehörigen YANG/OpenConfig-Modellen abgeleitet werden.

# 31. Schema Evolution

Bei Protobuf:

- alte Field Numbers niemals wiederverwenden
- neue Felder mit neuen Nummern hinzufügen
- entfernte Felder reservieren
- Consumer tolerant gegenüber unbekannten Feldern bauen
- `.proto`-Dateien versionieren

Topic-Version:

```text
.v1
```

nur bei **semantisch inkompatiblen Änderungen** erhöhen.

# 32. Closed Loop Topic Design

```text
NDT
 ↓
net.control.intent.v1
 ↓
Validator / Policy
 ↓
net.control.command.v1
 ↓
Ryu Adapter
 ↓
Ryu
 ↓
QFX
```

Antwortpfad:

```text
Ryu Adapter
 ↓
net.control.result.v1

Telemetry Verification
 ↓
net.control.verification.v1
```

# 33. Keine dynamischen Reply Topics

Nicht:

```text
reply.cmd-123
reply.cmd-124
reply.cmd-125
```

Warum nicht?

- viele kurzlebige Topics
- administrative Komplexität
- unnötige Topic Creation
- Cleanup schwierig
- Monitoring unübersichtlich

Stattdessen feste Reply Topics.

# 34. Intent

Topic:

```text
net.control.intent.v1
```

Payload:

```json
{
  "intent_id": "intent-123",
  "correlation_id": "loop-77",
  "target_scope": "flow-55",
  "action": "OPTIMIZE_PATH",
  "objective": "MINIMIZE_LATENCY"
}
```

Key:

```text
flow-55
```

Der Key ist `target_scope`, damit konkurrierende Intents für denselben Zielbereich geordnet bleiben.

# 35. Command

Topic:

```text
net.control.command.v1
```

Payload:

```json
{
  "command_id": "cmd-789",
  "intent_id": "intent-123",
  "correlation_id": "loop-77",
  "target_device": "SW04",
  "action": "INSTALL_FLOW",
  "parameters": {}
}
```

Key:

```text
SW04
```

Commands für denselben Switch bleiben dadurch geordnet.

# 36. Result

Topic:

```text
net.control.result.v1
```

Payload:

```json
{
  "command_id": "cmd-789",
  "intent_id": "intent-123",
  "correlation_id": "loop-77",
  "target_device": "SW04",
  "status": "APPLIED",
  "timestamp_ns": 123456789
}
```

Key:

```text
cmd-789
```

# 37. Verification

Topic:

```text
net.control.verification.v1
```

Ein Verification Service prüft anschließend über:

```text
gNMI
sFlow
Topology
```

den tatsächlichen Zustand.

Payload:

```json
{
  "command_id": "cmd-789",
  "correlation_id": "loop-77",
  "expected_state": "...",
  "observed_state": "...",
  "status": "VERIFIED"
}
```

oder:

```text
VERIFICATION_FAILED
```

# 38. Control State Machine

```text
CREATED
   ↓
ACCEPTED
   ↓
VALIDATED
   ↓
DISPATCHED
   ↓
APPLIED
   ↓
VERIFIED
```

Fehler:

```text
REJECTED
FAILED
TIMEOUT
VERIFICATION_FAILED
```

Wichtig:

```text
APPLIED != VERIFIED
```

# 39. Correlation und Causation

`correlation_id` identifiziert einen vollständigen Closed Loop:

```text
loop-77
```

Alle Events tragen dieselbe ID.

`causation_id` zeigt, welches Event ein neues Event ausgelöst hat:

```text
intent-123
    ↓ causes
cmd-789
    ↓ causes
result-991
```

# 40. Reply Pattern

Der NDT wartet nicht auf ein dynamisches Reply Topic.

Er beobachtet:

```text
net.control.result.v1
net.control.verification.v1
```

und hält intern:

```text
command_id → current status
```

Für Timeouts verwendet die Anwendung einen Timer:

```text
kein result nach X Sekunden
→ CONTROL_TIMEOUT
```

# 41. Fehlererkennung durch Topic-Struktur

Die Topics bilden Messpunkte:

```text
Intent
 ↓
Command
 ↓
Result
 ↓
Verification
```

Fehlt ein erwarteter Schritt, kann der Fehler eingegrenzt werden.

# 42. Fehlerfälle

| Beobachtung | Interpretation |
|---|---|
| Intent vorhanden, Command fehlt | Validator / Control Service Problem |
| Command vorhanden, Result fehlt | Adapter / Ryu Problem |
| Result=`FAILED` | Ausführung explizit fehlgeschlagen |
| Result=`APPLIED`, Verification fehlt | Telemetry/Verification oder Physical State problematisch |
| Verification=`VERIFICATION_FAILED` | Controller State ≠ Physical State |
| Telemetry Events fehlen | Device / gNMI / Telegraf prüfen |
| Flow Events fehlen | sFlow / GoFlow2 prüfen |
| Consumer Lag wächst | NDT/Consumer verarbeitet zu langsam |

# 43. Health Topic

Topic:

```text
net.health.component.v1
```

Key:

```text
component_id
```

Beispiele:

```text
switch:SW01
collector:telegraf-nuc1
collector:goflow2
consumer:ndt-live
controller:ryu
```

Value:

```json
{
  "component_id": "collector:telegraf-nuc1",
  "status": "HEALTHY",
  "last_seen_ns": 123456789,
  "details": {
    "last_event_age_ms": 47
  }
}
```

Cleanup:

```text
compact
```

# 44. Health Status

Empfohlen:

```text
HEALTHY
DEGRADED
STALE
FAILED
UNKNOWN
```

Beispiel:

```text
< 1 s        → HEALTHY
1–5 s        → DEGRADED
> 5 s        → STALE
Connection X → FAILED
```

Die Grenzwerte müssen aus Sampling-Intervallen und Use Case abgeleitet werden.

# 45. Kafka-Ausfall

Wenn Kafka komplett ausfällt, kann das Health Topic selbst nicht mehr aktualisiert werden.

Deshalb Kafka zusätzlich extern überwachen:

```text
Prometheus
systemd
JMX / Kafka metrics
Host monitoring
```

# 46. Consumer Lag als Fehlerindikator

```text
Latest Kafka Offset = 100000
NDT Offset          = 95000

Lag = 5000
```

Dann funktionieren möglicherweise QFX, Telegraf und Kafka korrekt, aber der NDT verarbeitet zu langsam.

Consumer Lag ist deshalb ein wichtiger NDT-Health-Indikator.

# 47. Dead Letter Queue

Topic:

```text
net.dlq.v1
```

Dort landen Records, die nach definierten Retries nicht sinnvoll verarbeitet werden können.

Beispiele:

```text
ungültiges Protobuf
fehlendes Pflichtfeld
unbekannte Schema-Version
semantisch ungültiger Command
Processing Exception
```

# 48. DLQ Record

Value:

```text
original event
error_type
error_message
consumer_group
first_failure_timestamp
retry_count
```

Headers:

```text
original_topic
original_partition
original_offset
```

Key:

```text
original_event_id
```

# 49. Nicht jeden Fehler in die DLQ schicken

Temporär:

```text
Consumer kurz beschäftigt
Connection kurz unterbrochen
Ryu Timeout mit erfolgreichem Retry
```

→ Retry.

Permanent:

```text
Schema nicht dekodierbar
Pflichtfeld fehlt
Command ungültig
```

→ DLQ.

# 50. Experiment Topic

Topic:

```text
net.experiment.event.v1
```

Für:

```text
Experiment start
Experiment stop
TRex load
Run ID
Scenario
Configuration
```

Key:

```text
experiment_id
```

Beispiel:

```json
{
  "experiment_id": "exp-2026-001",
  "event": "START",
  "scenario": "shared-network-high-load",
  "trex_rate_gbps": 80
}
```

# 51. Experiment ID in anderen Events

Wenn technisch einfach möglich:

```text
experiment_id
```

auch in Telemetry-/Flow-Headers oder Payload übernehmen.

Falls Telegraf/GoFlow2 die dynamische Run-ID nicht einfach übernehmen können, sollte dafür keine unnötig komplexe Sonderlösung gebaut werden. Dann Zuordnung über Start-/End-Timestamps.

# 52. Retention Design

| Topic-Gruppe | Retention |
|---|---|
| Device Telemetry | 7 Tage |
| Interface Telemetry | 7 Tage |
| Flow Samples | 24 Stunden |
| Topology | compact |
| Current State | compact |
| Control | 30 Tage |
| Health | compact |
| Experiment | 90 Tage oder länger |
| DLQ | 30 Tage |

Die Werte sind Startwerte, keine universell optimalen Konstanten.

# 53. Warum Flow kürzer speichern?

Flow-Telemetrie erzeugt typischerweise deutlich mehr Daten als Topology, Control und Health.

Darum:

```text
Flow 24h
```

und wichtige Experimentdaten bei Bedarf separat archivieren.

# 54. `retention.bytes`

Zusätzlich zu zeitbasierter Retention kann ein Größenlimit sinnvoll sein.

Wichtig:

`retention.bytes` gilt **pro Partition**.

Beispiel:

```text
8 partitions
retention.bytes = 20 GB
```

kann grob bis zu 160 GB Topic-Daten bedeuten, plus Overhead.

# 55. Topic Compaction vs. Retention

Historische Events:

```text
cleanup.policy=delete
```

Aktueller Zustand:

```text
cleanup.policy=compact
```

Sonderfall:

```text
cleanup.policy=compact,delete
```

wenn Current-State-Semantik plus zeitliches Oberlimit gewünscht ist.

Für den ersten Prototyp:

```text
state/topology/health → compact
telemetry/flow/control → delete
```

# 56. Producer-Profile pro Datenklasse

Topic Config und Producer Config sind getrennt.

`linger.ms` ist Producer Config, keine Topic Config.

## Live Telemetry

```properties
acks=all
enable.idempotence=true
linger.ms=1
batch.size=32768
compression.type=lz4
```

## Flow

```properties
acks=all
enable.idempotence=true
linger.ms=5
batch.size=65536
compression.type=lz4
```

Optional `zstd`, wenn Bandbreite wichtiger wird.

## Control

```properties
acks=all
enable.idempotence=true
linger.ms=0
compression.type=none
```

# 57. Warum Control anders ist

Control Traffic ist:

```text
klein
selten
latency-sensitive
kritisch
```

Flow Traffic ist:

```text
groß
kontinuierlich
throughput-sensitive
```

Darum nicht denselben Tuning-Ansatz verwenden.

# 58. Consumer Design

Empfohlene Groups:

```text
ndt-live-v1
state-builder-v1
monitoring-exporter-v1
health-detector-v1
control-validator-v1
ryu-adapter-v1
control-verifier-v1
```

Jede Aufgabe bekommt eine eigene Group.

# 59. NDT Bootstrap

Beim Start:

```text
1. compacted State Topics lesen
2. lokalen Twin-State aufbauen
3. Live Event Topics konsumieren
```

State Topics:

```text
net.state.device.v1
net.state.interface.v1
net.topology.node.v1
net.topology.link.v1
```

Live Topics:

```text
net.telemetry.device.v1
net.telemetry.interface.v1
net.flow.sample.v1
```

# 60. Race Condition zwischen Snapshot und Live Stream

Zwischen State-Aufbau und Live-Start dürfen keine Updates verloren gehen.

Robuste Idee:

```text
Live Offset merken
        ↓
State aufbauen
        ↓
Live Stream ab gemerktem Offset verarbeiten
```

Die konkrete Implementierung hängt vom NDT/State Builder ab und sollte getestet werden.

# 61. Ordering

Kafka garantiert Reihenfolge:

```text
pro Partition
```

nicht global über ein ganzes Topic.

Darum:

```text
Key = Entität, deren Events geordnet sein müssen
```

# 62. Global Ordering nicht erzwingen

Ein Topic mit einer Partition hätte globale Reihenfolge, aber:

```text
kaum Parallelität
Hotspot
schlechter skalierbar
```

Für den NDT reicht normalerweise Ordering pro Device, Interface oder Command.

# 63. Message Size

Keine riesigen Network-Snapshot-Messages im Live Stream.

Besser:

```text
kleine logisch kohärente Events
```

Das verbessert:

```text
Parallelisierung
Retry
Debugging
Latency
Error Isolation
```

# 64. Event IDs

Jeder fachliche Event bekommt eine `event_id`.

Sie dient:

```text
Deduplication
Tracing
Debugging
DLQ
```

Aber sie ist normalerweise **nicht der Kafka-Key**.

# 65. Deduplication

Kafka Producer Idempotence schützt vor bestimmten Producer-Retry-Duplikaten.

Application-Level-Duplikate sind trotzdem möglich.

Beispiel:

```text
NDT sendet denselben Command erneut
```

Darum sollte der Control Adapter:

```text
if command_id already executed:
    do not execute again
```

implementieren.

# 66. Topic Schema Versionierung

Topic:

```text
net.telemetry.interface.v1
```

Payload:

```text
schema_version=1
```

Topic-Version = grobe inkompatible API-Version.

Payload-Version = konkrete Schema-/Decoder-Version.

# 67. Raw vs. Canonical Data

Nicht jede Datenquelle braucht sofort Raw + Canonical Topics.

gNMI:

```text
Telegraf
 ↓
net.telemetry.*
```

Flow:

```text
GoFlow2
 ↓
net.flow.sample.v1
```

Erst bei echtem Bedarf:

```text
raw ingest
   ↓
normalizer
   ↓
canonical event
```

# 68. Topic-Aufteilung nicht übertreiben

Ein neues Topic ist sinnvoll, wenn sich mindestens einer dieser Aspekte deutlich unterscheidet:

```text
Semantik
Retention
Cleanup Policy
Producer
Consumer
Frequenz
Ordering Requirement
Security
Processing Pipeline
```

# 69. Warum Device und Interface getrennt?

Device Telemetry:

```text
CPU
RAM
Temperature
```

Interface Telemetry:

```text
Counters
Drops
Status
Utilization
```

Interface-Daten haben höhere Kardinalität, höhere Eventrate und andere Keys.

# 70. Warum Flow separat?

Flow-Daten unterscheiden sich durch:

```text
sFlow
GoFlow2
hohe Rate
andere Payloads
andere Retention
andere Key-Strategie
```

# 71. Warum State separat?

State ist ein **abgeleitetes Materialized View**:

```text
Events
  ↓
State Builder
  ↓
Current State
```

# 72. Warum Control separat?

Control verändert das reale Netzwerk und braucht:

```text
andere Reliability-Anforderungen
andere Consumer
Audit Trail
Correlation
Verification
```

Control niemals mit Telemetry mischen.

# 73. Warum Health separat?

Health beschreibt die **Funktionsfähigkeit der Infrastruktur**, nicht direkt den Netzwerkzustand.

```text
SW01 network state
```

ist nicht dasselbe wie:

```text
Telegraf collector health
```

# 74. Empfohlenes Gesamtdesign

```text
                         PRODUCERS

QFX --gNMI--> Telegraf
                     ├── net.telemetry.device.v1
                     └── net.telemetry.interface.v1

QFX --sFlow--> GoFlow2 ── net.flow.sample.v1

Ryu / Topology ────────── net.topology.node.v1
                        └ net.topology.link.v1


                         PROCESSORS

net.telemetry.* ──┐
net.topology.* ───┼──> State Builder
                  └──> net.state.device.v1
                       net.state.interface.v1


                         CONSUMERS

net.telemetry.* ───────> NDT Live
net.flow.sample ───────> NDT / Traffic Model
net.state.* ───────────> NDT Bootstrap
net.topology.* ────────> NDT
net.health.* ──────────> Monitoring


                         CLOSED LOOP

NDT
 ↓
net.control.intent.v1
 ↓
Validator
 ↓
net.control.command.v1
 ↓
Ryu Adapter
 ↓
Ryu
 ↓
QFX
 ↓
Telemetry
 ↓
Verifier
 ↓
net.control.verification.v1

Ryu Adapter
 ↓
net.control.result.v1
```

# 75. Final Topic Matrix

| Topic | Key | Payload | Headers | Cleanup | Retention | Ordering-Ziel |
|---|---|---|---|---|---|---|
| `net.telemetry.device.v1` | `device_id` | DeviceTelemetry | source/schema | delete | 7d | pro Device |
| `net.telemetry.interface.v1` | `device|interface` | InterfaceTelemetry | source/schema | delete | 7d | pro Interface |
| `net.flow.sample.v1` | `device|flow_hash` | GoFlow2 FlowRecord | source/schema | delete | 24h | pro Flow+Observation Point |
| `net.topology.node.v1` | `device_id` | NodeState | source/schema | compact | — | pro Node |
| `net.topology.link.v1` | `link_id` | LinkState | source/schema | compact | — | pro Link |
| `net.state.device.v1` | `device_id` | CurrentDeviceState | schema | compact | — | pro Device |
| `net.state.interface.v1` | `device|interface` | CurrentInterfaceState | schema | compact | — | pro Interface |
| `net.control.intent.v1` | `target_scope` | ControlIntent | correlation/causation | delete | 30d | pro Target Scope |
| `net.control.command.v1` | `target_device` | ControlCommand | correlation/causation | delete | 30d | pro Device |
| `net.control.result.v1` | `command_id` | ControlResult | correlation | delete | 30d | pro Command |
| `net.control.verification.v1` | `command_id` | VerificationResult | correlation | delete | 30d | pro Command |
| `net.health.component.v1` | `component_id` | HealthState | source/schema | compact | — | pro Component |
| `net.experiment.event.v1` | `experiment_id` | ExperimentEvent | schema | delete | 90d+ | pro Experiment |
| `net.dlq.v1` | `event_id` | FailedEvent | original location/error | delete | 30d | pro Failed Event |

# 76. Initial Topic Configs für Single-Broker-Testbed

Da zunächst keine Replication verwendet wird:

```text
replication-factor = 1
```

Interface Telemetry:

```bash
bin/kafka-topics.sh   --bootstrap-server <KAFKA_HOST>:9092   --create   --topic net.telemetry.interface.v1   --partitions 8   --replication-factor 1   --config cleanup.policy=delete   --config retention.ms=604800000
```

Flow:

```bash
bin/kafka-topics.sh   --bootstrap-server <KAFKA_HOST>:9092   --create   --topic net.flow.sample.v1   --partitions 8   --replication-factor 1   --config cleanup.policy=delete   --config retention.ms=86400000   --config segment.ms=3600000
```

State:

```bash
bin/kafka-topics.sh   --bootstrap-server <KAFKA_HOST>:9092   --create   --topic net.state.interface.v1   --partitions 8   --replication-factor 1   --config cleanup.policy=compact
```

Control:

```bash
bin/kafka-topics.sh   --bootstrap-server <KAFKA_HOST>:9092   --create   --topic net.control.command.v1   --partitions 4   --replication-factor 1   --config cleanup.policy=delete   --config retention.ms=2592000000
```

# 77. Was ich NICHT machen würde

Kein Topic pro Switch:

```text
telemetry-sw01
telemetry-sw02
```

Kein Topic pro Interface.

Kein Topic pro Experiment.

Kein Reply Topic pro Command.

Kein zufälliger UUID-Key, wenn Entity Ordering wichtig ist.

Keine riesigen Snapshot-Messages im Live Stream.

Control und Telemetry niemals in dasselbe Topic.

# 78. Design Checklist

Vor jedem neuen Topic fragen:

- [ ] Hat diese Datenklasse eine eigene Semantik?
- [ ] Hat sie eine andere Retention?
- [ ] Braucht sie `compact` statt `delete`?
- [ ] Hat sie andere Producer?
- [ ] Hat sie andere Consumer?
- [ ] Hat sie ein anderes Ordering-Ziel?
- [ ] Hat sie deutlich andere Eventraten?
- [ ] Braucht sie andere Security / Reliability?
- [ ] Gibt es einen stabilen Kafka-Key?
- [ ] Welche Entität muss geordnet bleiben?
- [ ] Können Hot Keys entstehen?
- [ ] Welche Headers werden wirklich gebraucht?
- [ ] Ist das Payload-Schema versioniert?
- [ ] Sind Source-/Collector-Timestamps vorhanden?
- [ ] Wie wird ein fehlerhafter Record behandelt?
- [ ] Wie wird Replay durchgeführt?
- [ ] Wie wird der aktuelle State rekonstruiert?

# 79. Meine konkrete Empfehlung für euren ersten Prototyp

Beginne mit:

```text
net.telemetry.device.v1
net.telemetry.interface.v1
net.flow.sample.v1

net.topology.node.v1
net.topology.link.v1

net.state.device.v1
net.state.interface.v1

net.control.intent.v1
net.control.command.v1
net.control.result.v1
net.control.verification.v1

net.health.component.v1
net.experiment.event.v1
net.dlq.v1
```

Dann:

1. `inputs.gnmi` analysieren.
2. gNMI-Subscriptions den YANG/OpenConfig-Modellen zuordnen.
3. daraus DeviceTelemetry und InterfaceTelemetry definieren.
4. bestehendes GoFlow2-Protobuf für Flow zunächst weiterverwenden.
5. eindeutige Key-Regeln implementieren.
6. Headers minimal halten.
7. Source/Collector/Producer-Timestamps aufnehmen.
8. State Builder implementieren.
9. Closed Loop über Intent → Command → Result → Verification ergänzen.
10. danach Partitionen, Batching und Compression benchmarken.

# 80. Kurzform zum Merken

```text
TOPIC
= Welche Art von Information ist das?

KEY
= Welche Entität muss geordnet bleiben?

VALUE
= Was ist fachlich passiert / was ist der Zustand?

HEADER
= Welche technischen Metadaten helfen Routing/Tracing?

PARTITION
= Wo liegt die geordnete Eventfolge?

OFFSET
= Wo befindet sich der Record innerhalb dieser Partition?

RETENTION
= Wie lange brauche ich die Historie?

COMPACTION
= Brauche ich primär den neuesten Zustand pro Key?

CONSUMER GROUP
= Welche Anwendung verarbeitet den Stream unabhängig?

CORRELATION ID
= Welche Events gehören zum selben Closed Loop?

CAUSATION ID
= Welches Event hat dieses Event ausgelöst?
```



/srv/kafka44/
│
├── compose.yaml
│
├── data/
│   └── Kafka persistent storage
│
├── config/
│   └── topics.json
│
├── tools/
│   ├── go.mod
│   ├── go.sum
│   │
│   ├── cmd/
│   │   ├── kafka-topics/
│   │   │   └── main.go
│   │   │
│   │   └── kafka-probe/
│   │       └── main.go
│   │
│   └── internal/
│       └── topicconfig/
│
└── old-native-reference/

# 81. Quellen / technische Referenz

Diese Architektur nutzt Standardmechanismen von Apache Kafka 4.4:

- Apache Kafka 4.4 Topic Configuration  
  https://kafka.apache.org/44/configuration/topic-configs/

- Apache Kafka 4.4 Producer Configuration  
  https://kafka.apache.org/44/configuration/producer-configs/

- Apache Kafka 4.4 Consumer Configuration  
  https://kafka.apache.org/44/configuration/consumer-configs/

- Kafka ProducerRecord API  
  https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/producer/ProducerRecord.html

- Apache Kafka Design  
  https://kafka.apache.org/44/design/design/

> [!note]
> Die konkreten Topic-Namen, Keys, Retention-Werte und Partitionszahlen in dieser Notiz sind **Designempfehlungen für das beschriebene NDT-Testbed**, keine von Apache Kafka vorgeschriebenen Werte.
