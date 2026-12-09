
- 1. Einleitung
    - 1.1 Motivation und Problemstellung
    - 1.2 Zielsetzung und Forschungsfragen
    - 1.3 Wissenschaftlicher Beitrag und Abgrenzung
    - 1.4 Aufbau der Arbeit
- 2. Technische Grundlagen und Stand der Forschung
    - 2.1 Network Digital Twins
    - 2.2 Graph Neural Networks und RouteNet-Fermi
    - 2.3 Netzwerk-Telemetrie
        - 2.3.1 gNMI und OpenConfig/YANG
        - 2.3.2 sFlow und Flow-Sampling
    - 2.4 Event Streaming und Apache Kafka
        - 2.4.1 Topics, Partitionen und Consumer Groups
        - 2.4.2 Retention, Log Compaction und Zustellgarantie
    - 2.5 Software-Defined Networking und Closed-Loop Control
    - 2.6 Verwandte Arbeiten und Forschungsbedarf
- 3. Bestehende Laborinfrastruktur und Ausgangssituation
    - 3.1 Überblick über die vorhandenen Systeme
    - 3.2 RouteNet-Fermi als bestehendes Netzwerkmodell
    - 3.3 ExperimentRunner und bisherige Datenbereitstellung
    - 3.4 Traffic-Generierung mit TRex
    - 3.5 Telemetrie-Erfassung mit gNMI und Telegraf
    - 3.6 Flow-Erfassung mit sFlow und GoFlow2
    - 3.7 Netzwerksteuerung mit Ryu
    - 3.8 Bestehende Datenflüsse und Integrationsschnittstellen
    - 3.9 Analyse der Ausgangssituation
- 4. Anforderungsanalyse
    - 4.1 Funktionale Anforderungen
    - 4.2 Nichtfunktionale Anforderungen
    - 4.3 Abgrenzung des Untersuchungsumfangs
- 5. Konzeption der Kafka-basierten Infrastruktur
    - 5.1 Gesamtarchitektur und Datenflüsse
    - 5.2 Auswahl und Betriebsmodell der Streaming-Infrastruktur
    - 5.3 Topic-Architektur und Namenskonvention
    - 5.4 Partitionierung, Retention und Log Compaction
    - 5.5 Nachrichtenformate, Schlüssel und Zeitstempel
    - 5.6 Zustandsverwaltung und Datenaktualität (ist teilweise eigentlich schon in 5.4 drin)
    - 5.7 Health Monitoring und Fehlererkennung (noch offen)
    - 5.8 Konzept der experimentellen Evaluation
- 6. Implementierung
    - 6.1 Konfiguration der Docker-Umgebung
    - 6.2 Konfiguration des Kafka-Brokers
    - 6.3 Go-basierte Topic-Initialisierung und Konfigurationsprüfung (6.5 auch)
    - 6.4 Anbindung der Telemetrie- und Flow-Quellen
    - 6.5 Implementierung der Benchmark- und Lasttestwerkzeuge (6.3 auch)
    - 6.6 Integration mit bestehenden Modell- und Steuerungskomponenten
- 7. Experimenteller Aufbau und Evaluationsmethodik
    - 7.1 Testumgebung und Versuchsbedingungen
    - 7.2 Versuchsparameter und Lastprofile
    - 7.3 Definition der Latenz- und Durchsatzmessungen
    - 7.4 Baseline-Szenario
    - 7.5 Szenarien mit konkurrierender Flow-Last / Management vs Prod. net
    - 7.6 Lastspitzen und Fehlerszenarien
    - 7.7 Messdatenerfassung und statistische Auswertung
- 8. Evaluationsergebnisse
    - 8.1 Funktionale Verifikation
    - 8.2 Latenz und Durchsatz ohne zusätzliche Last
    - 8.3 Einfluss konkurrierender Flow-Last
    - 8.4 Verhalten bei Lastspitzen und Störungen
    - 8.5 Zusammenfassung der Messergebnisse




**A. Latency and performance isolation**

Was passiert mit der Latenz kleiner, zeitkritischer Nachrichten, wenn parallel hochfrequente Flow-Telemetrie durch dieselbe Kafka-Infrastruktur übertragen wird?

Dafür hast du bereits dein Baseline-vs.-Load-Benchmarkkonzept.

**B. Synchronization quality and data freshness**

Welche Auswirkungen haben Nachrichtenverzögerungen, Rückstaus und Lastspitzen auf das Alter und die Vollständigkeit der Daten, die den NDT erreichen?

Das wäre ein nächster Schritt über reine Kafka-Benchmarks hinaus, sofern du passende Messpunkte implementieren kannst.

**C. Fault detection and observability**

Kannst du durch Heartbeats, Consumer Lag, Zeitstempel und weitere Metriken unterscheiden, ob beispielsweise ein Netzwerkgerät, die Telemetrie-Pipeline oder der NDT selbst ein Problem hat?

Das könnte eine eigenständige Untersuchung werden, wenn du gezielt Fehler injizierst und die Erkennung gegen bekannte Fehlerzustände überprüfst.



1. **Virtuelles statt physisches Testbed:** Sie verwenden Containerlab mit virtuellen Arista-cEOS-Switches. Du verwendest reale Juniper-QFX-Hardware.

2. **Anderes NDT-Modell:** Sie verwenden **DigSiNet** mit mehreren digitalen _Siblings_. Ihr verwendet **RouteNet-Fermi**, ein GNN-basiertes Modell.

3. **Keine Flow- oder Paketdaten:** Sie übertragen gNMI-Konfigurations- und Monitoringdaten, einschließlich Interface-Zählern. **Flow-/Paketdaten werden im Experiment nicht übertragen.** Eine eigenständige Untersuchung von Queue-Metriken ist ebenfalls nicht dokumentiert.



4. **Filterung:** Sie können bereits **vor Kafka** über gNMI bestimmte Pfade auswählen und verfügen zusätzlich über konfigurierbare Filter in DigSiNet. Es kommt also **nicht grundsätzlich alles ungefiltert in Kafka an**. Was sie nicht dokumentieren, ist deine fachlich getrennte Topic-Struktur, mit der Consumer gezielt Datenklassen abonnieren können.



5. **Keine Untersuchung konkurrierender High-Volume-Streams:** Sie untersuchen gNMI-Datenmengen, CPU-Last und Änderungslatenzen. **Nicht untersucht wird, wie hochvolumige Flow-Daten in einem Kafka-Topic die Latenz zeitkritischer Nachrichten in anderen Topics beeinflussen.**



**Deine wichtigsten Abgrenzungsmöglichkeiten:** reales Testbed, anderer NDT, tatsächliche Flow-Datenintegration, semantisch getrennte Kafka-Topics und insbesondere **Performance- und Synchronisationsmessungen unter konkurrierender Last**.

https://dl.ifip.org/db/conf/cnsm/cnsm2024/1571066376.pdf



Ein besonders interessantes Ergebnis aus González-Sánchez et al. (2025): In deren Experimenten konnte die Datenerfassung wesentlich mehr gNMI-Ereignisse verarbeiten als die anschließende Materialisierung im NDT. Der Engpass lag also nicht zwangsläufig beim Message Broker, sondern bei einem späteren Verarbeitungsschritt.

d197for5662m48.cloudfront.net

**Das könnte für deine Arbeit entscheidend sein.** Du könntest systematisch untersuchen, wo die Synchronisationsverzögerung tatsächlich entsteht: bei der Erfassung, im Netzwerktransport, bei Kafka, im Consumer oder bei der Übernahme in den NDT



### RQ1 — Performance under Concurrent Load

How does concurrent high-volume flow telemetry affect the latency, throughput, and delivery reliability of time-sensitive messages in a shared event-streaming infrastructure for Network Digital Twins?

### RQ2 — Network Transport and Synchronization Quality

How do telemetry transport conditions, particularly dedicated versus shared network transport, affect the timeliness and completeness of network-state updates delivered to a Network Digital Twin?

### RQ3 — Synchronization Health and Fault Detection

To what extent can telemetry freshness, message broker metrics, and component health indicators be used to derive an interpretable synchronization health status and distinguish between predefined network and telemetry pipeline failures?




**RQ1: Was passiert innerhalb der Messaging-Infrastruktur?**

Du untersuchst unterschiedliche Kafka-Lastprofile auf mehreren Topics. Du vergleichst Baseline und zusätzliche Flow-Last, beispielsweise mit p50/p95/p99, Durchsatz, Timeouts und erfolgreich empfangenen Nachrichten.

Du kannst dafür zunächst synthetische Flow-Daten einsetzen. Die Resultate dürfen dann aber nicht als Messungen mit realem sFlow bezeichnet werden.

**RQ2: Welchen Einfluss hat das zugrunde liegende Netzwerk?**

Du vergleichst beispielsweise Telemetrieübertragung über ein dediziertes Managementnetz mit der Übertragung über ein gemeinsam genutztes und belastetes Netzwerk.

Interessant sind dabei Netzwerküberlastung, Transportverzögerungen, zusätzliche Telemetriebandbreite und Datenaktualität am NDT-Eingang.

**RQ3: Können wir erkennen, wenn die Synchronisation gestört ist?**

Du entwickelst einen nachvollziehbaren Health-Indikator aus beispielsweise Heartbeats, Consumer Lag, Datenalter und Verbindungszuständen.

Anschließend prüfst du mit kontrollierten Fehlern, ob dein System Störungen erkennt und zwischen definierten Fehlerursachen unterscheiden kann.

