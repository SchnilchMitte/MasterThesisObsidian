Einleiutng wir haben netze die werden immer komplexer desswegen rbauchen wir ne hub ein netz das alles zusammenhält consice. Bisher war alles so und so und das reicht halt nicht mehr bzw würde es einfacher machen mit ... zeil ist xy da will ich hin 

da will ich das thema einleiten facts droppen ohne zu viel doppelung zu bekommen in die späteren themen. vorwegnehmen ohne stake doppelngnen also einfach dasganze nochmal zu erzählen
- 1. Einleitung
    - 1.1 Motivation und Problemstellung  
    - 1.2 Zielsetzung und Forschungsfragen
    - 1.3 Wissenschaftlicher Beitrag und Abgrenzung mti 1.2 tauschen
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
    - 2.5 Software-Defined Networking und Closed-Loop Control ==🟡(je nach end goal supported meine archi das aber nicht active in use)==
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
    - 5.6 Zustandsverwaltung und Datenaktualität ==🟡(ist teilweise eigentlich schon in 5.4 drin nur andere sicht -----> könnte man auch als unterüberschrigt zu 5.4 sehen)==
    - 5.7 Health Monitoring und Fehlererkennung (noch offen)
    - 5.8 Konzept der experimentellen Evaluation
- 6. Implementierung
    - 6.1 Konfiguration der Docker-Umgebung
    - 6.2 Konfiguration des Kafka-Brokers
    - 6.3 Go-basierte Topic-Initialisierung und Konfigurationsprüfung ==🟡(6.5 zusammen)==
    - 6.4 Anbindung der Telemetrie- und Flow-Quellen
    - 6.5 Implementierung der Benchmark- und Lasttestwerkzeuge ==🟡(6.3 zusammen)==
    - 6.6 Integration mit bestehenden Modell- und Steuerungskomponenten
- 7. Experimenteller Aufbau und Evaluationsmethodik
    - 7.1 Testumgebung und Versuchsbedingungen
    - 7.2 Versuchsparameter und Lastprofile
    - 7.3 Definition der Latenz- und Durchsatzmessungen
    - 7.4 Baseline-Szenario
    - 7.5 Szenarien mit konkurrierender Flow-Last / (==🟡Management vs Prod. net==)
    - 7.6 Lastspitzen und Fehlerszenarien
    - 7.7 Messdatenerfassung und statistische Auswertung
- 8. Evaluationsergebnisse
    - 8.1 Funktionale Verifikation
    - 8.2 Latenz und Durchsatz ohne zusätzliche Last
    - 8.3 Einfluss konkurrierender Flow-Last
    - 8.4 Verhalten bei Lastspitzen und Störungen
    - 8.5 Zusammenfassung der Messergebnisse
	9 Zusammenfassung Ausblick 2 seiten



Kapitel 1/2 -  Einleitung / Basics

Kapitel 3 - Base Archi

**Kapitel 4 - Anforderungsanalyse**


**Kapitel 5 - Konzeption**


**Kapitel 6 - Implementierung**


**Kapitel 7 - Evaluationsmethodik**


**Kapitel 8 - Evaluationsergebnisse**
