---
title: "Gliederung der Masterarbeit – Kafka-basierte Infrastruktur für einen Network Digital Twin"
aliases:
  - "Masterarbeit Gliederung"
tags:
  - masterarbeit
  - latex
  - kafka
  - network-digital-twin
  - gliederung
status: entwurf
---

# Gliederung der Masterarbeit

> [!abstract] Vorläufiger Arbeitsschwerpunkt
> **Konzeption, Implementierung und Evaluation einer Kafka-basierten Telemetrie- und Kommunikationsinfrastruktur für einen Network Digital Twin.**  
> Die Gliederung ist bewusst flexibel: Die bestehende RouteNet-Fermi-Pipeline verarbeitet bislang statische Daten des ExperimentRunners. Wie weit eine kontinuierliche NDT-Integration und Closed-Loop-Steuerung innerhalb der Masterarbeit realisiert werden, ist noch offen.

> [!important] Wissenschaftliche Trennung
> **Stand der Technik / Stand der Forschung** behandelt allgemeine Technologien, Konzepte und veröffentlichte Arbeiten.  
> **Bestehende Laborinfrastruktur** beschreibt hingegen den konkret vorgefundenen Versuchsaufbau. Deshalb stehen diese Inhalte in getrennten Kapiteln.

## 1. Einleitung

*Warum ist das Thema relevant, welches Problem wird bearbeitet und was soll erreicht werden?*

### 1.1 Motivation
Steigende Anforderungen an Netzwerküberwachung, Automatisierung und Network Digital Twins; Herausforderungen durch hochvolumige Telemetrie und latenzkritische Steuerung.

### 1.2 Problemstellung
Die bisherige RouteNet-Fermi-Pipeline verarbeitet Eingabedaten statisch. Eine kontinuierliche Verarbeitung erfordert geeignete Datenflüsse, definierte Schnittstellen und nachvollziehbare Latenzeigenschaften.

### 1.3 Zielsetzung der Arbeit
Konzeption, Umsetzung und Untersuchung eines Kafka-basierten Hubs für Telemetrie, Datenverteilung und potenziell Steuerungskommunikation.

### 1.4 Forschungsfragen
Konkrete, messbare Fragen formulieren, etwa zum Einfluss von sFlow-Last auf Kafka-Latenzen und zur Zuverlässigkeit der Datenverarbeitung.

### 1.5 Aufbau der Arbeit
Kurzer Überblick über Kapitel und Argumentationslinie.

## 2. Technische Grundlagen und Stand der Forschung

*Welche allgemeinen Konzepte muss der Leser verstehen, bevor Laborumgebung und Lösung erläutert werden?*

### 2.1 Network Digital Twins
Begriff, Funktionsprinzip und Synchronisation zwischen realem Netzwerk und digitalem Modell.

### 2.2 Graph Neural Networks und RouteNet-Fermi
Grundprinzip GNN-basierter Netzwerkmodellierung und Einsatz von RouteNet-Fermi zur Vorhersage von Netzwerkperformance.

### 2.3 Netzwerk-Telemetrie
Periodische Messungen, ereignisbasierte Updates und Flow-Sampling unterscheiden.

#### 2.3.1 gNMI und OpenConfig/YANG
Protokoll und Datenmodelle für strukturierte Netzwerktelemetrie.

#### 2.3.2 sFlow
Paket-Sampling und Gewinnung von Flow-Informationen.

### 2.4 Event Streaming und Message Broker
Asynchrone Kommunikation, Publish/Subscribe sowie Producer-/Consumer-Prinzipien.

#### 2.4.1 Apache Kafka
Topics, Partitionen, Consumer Groups, Retention und Log Compaction als technische Grundlage.

#### 2.4.2 Kafka und latenzkritische Anwendungen
Einfluss von Batching, Parallelität, Consumer-Verarbeitung und Broker-Auslastung auf die Latenz.

### 2.5 Software-Defined Networking und Closed-Loop Control
Zusammenspiel von SDN-Controllern, Netzwerksteuerung und Verifikation ausgeführter Änderungen.

### 2.6 Stand der Forschung und offene Herausforderungen
Bisherige Arbeiten zu Streaming-Telemetrie und Network Digital Twins einordnen; daraus Untersuchungsbedarf ableiten.

## 3. Bestehende Laborinfrastruktur und Ausgangssituation

*Was ist im Labor tatsächlich vorhanden, wie funktioniert es und welche Grenzen hat der aktuelle Aufbau?*

> [!tip] Sinnvoller Schreibstart
> Mit diesem Kapitel beginnen: Der vorhandene Versuchsaufbau kann unabhängig von der endgültigen Forschungsfrage dokumentiert werden. **Bestätigte Fakten**, **laufende Entwicklungen** und **offene Fragen** klar kennzeichnen.

### 3.1 Überblick über die Laborumgebung
Physikalische und logische Architektur, Server, Managementnetzwerk und zentrale Komponenten.

### 3.2 Netzwerkhardware und Netzwerktopologie
Juniper-QFX-Switches, Verbindungen, relevante Schnittstellen und Konfigurationen.

### 3.3 Bestehender Network Digital Twin
Vorhandene Modell- und Datenverarbeitungskomponenten im Zusammenhang darstellen.

#### 3.3.1 RouteNet-Fermi
Eingesetzte Modellfamilie und konkrete Rolle bei der Netzwerkperformance-Vorhersage.

#### 3.3.2 ExperimentRunner
Bereitstellung von Flow-, Topologie- und Routing-Daten für RouteNet-Fermi.

#### 3.3.3 Aktueller Datenverarbeitungsprozess
Bisheriger statischer Ablauf und Entwicklungsstand der geplanten kontinuierlichen Verarbeitung.

### 3.4 Traffic Generation mit TRex
Einsatz des vorhandenen Traffic Generators und Möglichkeiten für reproduzierbare Netzwerklast.

### 3.5 Bestehende Telemetrie-Infrastruktur
Vorhandene Datenquellen, Collectors und Ausgabeschnittstellen erfassen.

#### 3.5.1 gNMI und Telegraf
Subscriptions, erfasste Metriken und tatsächlich verwendete Ausgabeformate dokumentieren.

#### 3.5.2 sFlow und GoFlow2
Flow-Erfassung, Dekodierung, Datenformat und Weiterleitung beschreiben.

### 3.6 Netzwerksteuerung mit Ryu
Vorhandene SDN-Control-Komponenten und ihre Anbindung an die Geräte, soweit umgesetzt.

### 3.7 Bestehende Datenflüsse und Schnittstellen
Architekturdiagramm mit Datenproduzenten, Verarbeitungsschritten, Schnittstellen und Zielsystemen.

### 3.8 Analyse der Ausgangssituation
Defizite, mögliche Engpässe und Motivation für eine zentrale Streaming-Infrastruktur zusammenfassen.

## 4. Anforderungsanalyse

*Welche überprüfbaren Eigenschaften muss die neue Lösung besitzen?*

### 4.1 Funktionale Anforderungen
Datenannahme, Topic-Verwaltung, Nachrichtenverteilung, parallele Consumer und spätere Integrationsfähigkeit.

### 4.2 Nichtfunktionale Anforderungen
Latenz, Durchsatz, Zuverlässigkeit, Erweiterbarkeit, Wartbarkeit und Reproduzierbarkeit.

### 4.3 Anforderungen der Telemetrie-Pipeline
Unterschiedliche Datenraten, Formate, Aktualitätsanforderungen und Aufbewahrungszeiten von gNMI und sFlow.

### 4.4 Anforderungen an die Steuerungskommunikation
Reihenfolge, Zustellung, Antwortverhalten und mögliche Verifikation von Befehlen.

### 4.5 Messgrößen und Bewertungskriterien
KPIs wie Nachrichtendurchsatz, p50-/p95-/p99-Latenzen, Zustellfehler und Consumer Lag festlegen.

### 4.6 Abgrenzung des Untersuchungsumfangs
Tatsächlich implementierte Funktionen von optionalen Erweiterungen wie vollständigem Closed Loop und autonomem NDT trennen.

## 5. Konzeption der Kafka-basierten Infrastruktur

*Wie sollen die Anforderungen erfüllt werden, und warum wurden diese Architekturentscheidungen getroffen?*

### 5.1 Gesamtarchitektur
Kafka-Hub zwischen Telemetriequellen, ExperimentRunner, NDT und potenziellen Control-Komponenten einordnen.

### 5.2 Architekturentscheidungen
Kafka, Single-Broker-Betrieb, Docker Compose, Host Networking und persistente Speicherung begründen.

### 5.3 Topic-Architektur
Naming Convention und Trennung von Telemetrie, Flow, Topologie, State, Control, Health und Experimentdaten.

### 5.4 Topic-Konfiguration
Partitionen, Retention, Compaction, Speichergrenzen und deaktivierte automatische Topic-Erstellung planen.

### 5.5 Nachrichtenformate und Kafka Keys
Umgang mit vorhandenen JSON-/Protobuf-Daten, Schlüsselbildung, Event-Typen und Zeitstempeln.

### 5.6 Zustandsverwaltung und Datenaktualität
Interner NDT-State in V1, Freshness und mögliche spätere State-Builder- beziehungsweise Compaction-Architektur.

### 5.7 Health Monitoring und Fehlererkennung
Heartbeats, Zustandsklassen und spätere Grafana-/Monitoring-Auswertung vorsehen.

### 5.8 Konzept der experimentellen Evaluation
Benchmark-Topics, Baseline und konkurrierende Flow-Last als Vergleichsversuche festlegen.

## 6. Implementierung

*Was wurde tatsächlich gebaut und wie ist es technisch umgesetzt?*

### 6.1 Aufbau der Kafka-Umgebung
Kafka 4.4.0 mit Docker Compose auf NUC1 einschließlich Betriebs- und Speicherkonfiguration.

### 6.2 Topic-Konfiguration und Initialisierung
Individuelle JSON-Konfigurationen und Go-basiertes Tool zum Prüfen und Anlegen der Topics.

### 6.3 Anbindung der Telemetriequellen
Tatsächlich realisierte Weiterleitung aus Telegraf/gNMI und GoFlow2/sFlow nach Kafka.

### 6.4 Kafka Benchmark Toolkit
Go-basierte Tests für Nachrichtenversand, Empfang, Latenz und synthetische Last.

### 6.5 Monitoring und Betriebsüberwachung
Prüfung von Broker, Topics, Consumer Lag und gegebenenfalls Health-/Heartbeat-Daten.

### 6.6 Integration mit bestehenden Laborkomponenten (optional)
Nur tatsächlich umgesetzte Anbindungen an ExperimentRunner, RouteNet-Fermi oder Control-Komponenten beschreiben.

## 7. Experimenteller Aufbau und Evaluationsmethodik

*Wie werden die Versuche fair, aussagekräftig und reproduzierbar durchgeführt?*

### 7.1 Testumgebung
Hardware, Softwareversionen, Netzwerkwege und relevante Systemeinstellungen festhalten.

### 7.2 Versuchsparameter
Nachrichtengröße, Nachrichtenrate, Partitionen, Producer-Einstellungen und Testdauer definieren.

### 7.3 Definition der Latenzmessung
Producer-Acknowledgement-, Send-to-Consume- und gegebenenfalls Closed-Loop-Latenz sauber unterscheiden.

### 7.4 Baseline-Messungen
Kafka-Performance ohne zusätzliche konkurrierende Datenlast erfassen.

### 7.5 Messungen unter steigender Flow-Last
Einfluss synthetischer oder realer sFlow-Last auf Transportlatenz und Durchsatz untersuchen.

### 7.6 Belastungs- und Fehlerszenarien
Lastspitzen, Consumer-Verzögerungen und ausgewählte Neustart-/Ausfallsituationen testen.

### 7.7 Messdatenerfassung und statistische Auswertung
Warm-up, Wiederholungen, Zeitbasis, Perzentile und Verfahren zur Ergebnisauswertung festlegen.

## 8. Evaluationsergebnisse

*Welche Messwerte wurden tatsächlich beobachtet? Möglichst zunächst ohne weitreichende Interpretation.*

### 8.1 Funktionale Verifikation
Nachweis funktionierender Topic-Erstellung, Datenübertragung und Nachrichtenverarbeitung.

### 8.2 Kafka-Latenz im Ausgangszustand
Baseline-Ergebnisse und Latenzverteilungen darstellen.

### 8.3 Einfluss steigender Flow-Last
Durchsatz, p50/p95/p99 und mögliche Fehler bei zunehmender Last vergleichen.

### 8.4 Verhalten bei Lastspitzen und Störungen
Messungen aus Burst-, Neustart- oder Fehlerszenarien präsentieren.

### 8.5 Zusammenfassung der Messergebnisse
Kompakte Tabellen und Diagramme der wichtigsten Ergebnisse.

## 9. Diskussion

*Was bedeuten die Ergebnisse für die Architektur und die Forschungsfragen?*

### 9.1 Interpretation der Ergebnisse
Beobachtete Latenzänderungen, mögliche Engpässe und Einfluss konkurrierender Telemetrielast erklären.

### 9.2 Bewertung der Architektur
Erfüllungsgrad der funktionalen und nichtfunktionalen Anforderungen beurteilen.

### 9.3 Grenzen und Unsicherheiten
Single-Broker-Betrieb, synthetische Last, Messmethoden und noch fehlende NDT-Integration kritisch einordnen.

### 9.4 Übertragbarkeit der Ergebnisse
Mögliche Aussagen für größere Netzwerke, Multi-Broker-Betrieb und andere NDT-Systeme diskutieren.

## 10. Fazit und Ausblick

*Welche Fragen wurden beantwortet, und welcher wissenschaftliche Beitrag ergibt sich daraus?*

### 10.1 Zusammenfassung
Wichtigste Schritte und Ergebnisse knapp zusammenführen.

### 10.2 Beantwortung der Forschungsfragen
Forschungsfragen ausdrücklich anhand der erhobenen Daten beantworten.

### 10.3 Ausblick
Kontinuierliche RouteNet-Fermi-Anbindung, State Builder, Health Monitoring, Closed-Loop-Verifikation und Multi-Broker-Betrieb als mögliche nächste Schritte.

## Anhang

Vollständige Konfigurationen, Topic-Matrix, zusätzliche Messdiagramme, Protokoll-/Schema-Beispiele und Verweise auf den Quellcode aufnehmen, sofern sie für Reproduzierbarkeit wichtig sind, den Haupttext aber überladen würden.

---

# Der rote Faden

1. **Warum ist das Thema relevant?** → Einleitung.
2. **Welche Grundlagen und Forschungsarbeiten gibt es?** → Grundlagen und Stand der Forschung.
3. **Was existiert bereits im Labor, was fehlt?** → Ausgangssituation.
4. **Welche Eigenschaften werden benötigt?** → Anforderungsanalyse.
5. **Wie wird die Lösung entworfen und umgesetzt?** → Konzeption und Implementierung.
6. **Wie wird sie wissenschaftlich geprüft?** → Evaluationsmethodik und Ergebnisse.
7. **Was lässt sich daraus ableiten?** → Diskussion, Fazit und Ausblick.

> [!summary] Leitgedanke
> **Bestehendes System → identifiziertes Problem → Anforderungen → Kafka-Lösung → experimentelle Überprüfung → wissenschaftliche Erkenntnisse.**

## Sinnvolle Schreibreihenfolge

1. **Kapitel 3:** Vorhandene Laborinfrastruktur dokumentieren; bestätigt, in Entwicklung und noch unbekannt trennen.
2. **Kapitel 2:** Grundlagen und Forschungsliteratur parallel aufarbeiten.
3. **Kapitel 5:** Bereits getroffene Kafka-Architekturentscheidungen wissenschaftlich begründen.
4. **Kapitel 6:** Umsetzung während der praktischen Arbeit laufend dokumentieren.
5. **Kapitel 4 und 7:** Anforderungen und Messmethodik vor den finalen Experimenten präzisieren.
6. **Kapitel 8–10:** Ergebnisse auswerten, diskutieren und Forschungsfragen beantworten.

## Hinweise für LaTeX

- Kapitel entsprechen `\chapter{...}`, Unterkapitel `\section{...}` und tiefere Ebenen `\subsection{...}`.
- Die endgültige Gliederung sollte an die Vorgaben deiner Fakultät und den tatsächlichen Arbeitsumfang angepasst werden.
- Nicht jedes vorgeschlagene Unterkapitel muss später eigenständig bleiben; sehr kurze Abschnitte können zusammengefasst werden.
- **Nicht nur die Einrichtung von Kafka beschreiben:** Der wissenschaftliche Kern liegt in Anforderungen, methodischer Evaluation und den daraus abgeleiteten Erkenntnissen.
