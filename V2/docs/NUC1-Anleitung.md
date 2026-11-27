---
title: Kafka Toolkit V2 auf NUC1
tags:
  - kafka
  - ndt
  - betrieb
---

# Kafka Toolkit V2 auf NUC1

Mit `topics` verwaltest du Topic-Einstellungen, mit `test` misst du Kafka-Latenz, und mit `traffic` erzeugst du synthetischen Datenverkehr. Für den Vergleich zwischen Baseline und Last reicht `test --with-load` in einem Terminal.

## 1. Broker und automatische Topic-Erzeugung prüfen

NUC1 betreibt Kafka 4.4.0 als einzelnen Broker mit KRaft. Der vorhandene Docker-Container heißt `kafka44`. Prüfe auf NUC1 oder auf einem Rechner im Management-Netz, ob du den Broker erreichen kannst. Die Beispiele auf NUC1 verwenden den lokalen Listener. Bei Bedarf `BROKER=172.20.202.41:9092` setzen. Der vom Broker angekündigte Listener muss für den Client erreichbar sein.

```bash
export BROKER=127.0.0.1:9092
KAFKA_BIN=/opt/kafka/bin
docker ps --filter name=kafka44
docker inspect -f '{{.HostConfig.NetworkMode}} {{range .Mounts}}{{println .Source .Destination}}{{end}}' kafka44
docker exec kafka44 "$KAFKA_BIN/kafka-metadata-quorum.sh" --bootstrap-server "$BROKER" describe --status
docker exec kafka44 "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BROKER" --list
NODE_ID=$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' kafka44 | sed -n 's/^KAFKA_NODE_ID=//p')
if [ -z "$NODE_ID" ]; then read -r -p 'Node-ID laut Quorum-Status: ' NODE_ID; fi
set -o pipefail
docker exec kafka44 "$KAFKA_BIN/kafka-configs.sh" --bootstrap-server "$BROKER" \
  --entity-type brokers --entity-name "$NODE_ID" --describe --all |
  grep -E '^[[:space:]]*auto\.create\.topics\.enable=false([[:space:]]|$)'
```

Erwartet wird `auto.create.topics.enable=false`. Das ist eine Broker-Einstellung, im Kafka-Compose-Dienst üblicherweise `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`. Bei Bedarf die bestehende Compose-Datei separat sichern und eine Änderung im Wartungsfenster prüfen. Das Toolkit ändert weder die Compose-Datei noch die Broker-Konfiguration. Beim Betrieb den vorhandenen Datenpfad und die Cluster-ID erhalten. Mit einem Broker und Replikationsfaktor eins existiert keine zweite Kopie auf einem anderen Broker. [Kafka 4.4 Broker-Einstellungen](https://kafka.apache.org/44/configuration/broker-configs/)

## 2. Programm bauen oder kopieren

Im Verzeichnis `V2/` auf einem Build-Rechner mit Go 1.26.4 oder neuer ausführen. Auf NUC1 mit `uname -m` die Architektur prüfen. `x86_64` entspricht `amd64`, `aarch64` entspricht `arm64`.

```bash
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o kafka-tool ./cmd/kafka-tool
```

Auf einem Windows-Build-Rechner kannst du für diesen Build `$env:GOOS = 'linux'`, `$env:GOARCH = 'amd64'` und `$env:CGO_ENABLED = '0'` in PowerShell setzen und denselben `go build -trimpath -o kafka-tool ./cmd/kafka-tool` ausführen. Die Binärdatei und den Ordner `topic-configs/` zusammen nach NUC1 kopieren. Auf NUC1 ist Go für die Ausführung der Binärdatei nicht erforderlich.

```bash
chmod u+x kafka-tool
./kafka-tool --help
```

## 3. Topic-Datei lesen und Änderungen prüfen

[Die Datei kafka-topics.json](../topic-configs/kafka-topics.json) enthält die 15 Projekttopics. [Die Datei benchmark-topics.json](../topic-configs/benchmark-topics.json) enthält die zwei Testtopics. In jedem Eintrag stehen Topic-Name, Partitionszahl, Replikationsfaktor und die Kafka-Optionen als Textwerte im Objekt `configs`.

Beispiel für eine geplante Änderung. Kopiere die Datei, suche im Editor nach `net.telemetry.device.v1` und bearbeite nur den beabsichtigten Eintrag. Prüfe den Diff, bevor du die Kopie auf Kafka anwendest.

```bash
cp topic-configs/kafka-topics.json topic-configs/kafka-topics.review.json
"${EDITOR:-nano}" topic-configs/kafka-topics.review.json
diff -u topic-configs/kafka-topics.json topic-configs/kafka-topics.review.json
./kafka-tool topics validate --file topic-configs/kafka-topics.review.json
./kafka-tool topics check --file topic-configs/kafka-topics.review.json --brokers "$BROKER"
```

- `validate` prüft die JSON-Datei offline. Eine Meldung beim Einlesen nennt die Datei und, bei semantischen Fehlern, das betroffene Topic. Weitere Kafka-Optionen können zusätzlich vorkommen. Deren vollständige Semantik prüft der Broker.
- `check` vergleicht die Einstellungen mit Kafka. `OK` bedeutet Übereinstimmung. `MISSING` bedeutet, dass das Topic fehlt. `DIFFERENT` zeigt abweichende Werte. Ein passender geerbter Broker-Standard zählt als Übereinstimmung. Bestehende zusätzliche Einstellungen außerhalb der Datei bleiben erhalten.
- `delete` entfernt alte Log-Segmente nach Zeit- oder Größenbedingungen. `compact` behält im Laufe der Kompaktierung den letzten Wert je Schlüssel. Eine Tombstone-Nachricht kann einen Schlüssel löschen. `retention.bytes` gilt pro Partition. Vier Partitionen mit je 8 GiB haben zusammen ein nominelles Retention-Budget von 32 GiB. Aktive Segmente, Indizes und verzögerte Bereinigung beeinflussen die tatsächliche Belegung.

## 4. Fehlende Projekttopics und geprüfte Änderungen anwenden

```bash
./kafka-tool topics validate --file topic-configs/kafka-topics.json
./kafka-tool topics check --file topic-configs/kafka-topics.json --brokers "$BROKER"
./kafka-tool topics apply --file topic-configs/kafka-topics.json --brokers "$BROKER"
./kafka-tool topics check --file topic-configs/kafka-topics.json --brokers "$BROKER"
```

Prüfe Zielbroker und Vorschau. Tippe exakt `yes`, wenn die Vorschau stimmt. EOF oder eine andere Antwort bricht den Vorgang ab. `--yes` bestätigt die Vorschau ohne Eingabe. Verwende es nur für eine beabsichtigte automatische Ausführung.

Für bestehende Topics kann das Werkzeug `cleanup.policy`, `retention.ms`, `retention.bytes`, `segment.ms` und `segment.bytes` anpassen. Niedrigere Retention, ein Wechsel von unbegrenzt zu begrenzt, eine andere Cleanup-Policy und geänderte Segmentgrenzen tragen den Hinweis `DATA IMPACT`. Sie benötigen zusätzlich `--accept-data-impact`. Prüfe vorher die Folgen für gespeicherte Daten. Eine spätere Rückänderung stellt gelöschte Nachrichten nicht wieder her. Partitions- und Replikationsabweichungen sowie nicht unterstützte Änderungen benötigen separate Prüfung. Apply führt keine Topic-Löschung oder Partitionsänderung aus.

Apply vergleicht den Zustand nach der Bestätigung erneut, schreibt nur geplante Änderungen und prüft das Ergebnis. Bei einem Teilfehler zuerst `check` erneut ausführen. Bei parallelen Änderungen kann Kafka zwischen Prüfung und Schreiben einen anderen Zustand annehmen. Verwende daher einen einzigen administrativen Änderungslauf gleichzeitig.

## 5. Testtopics vorbereiten

```bash
./kafka-tool topics validate --file topic-configs/benchmark-topics.json
./kafka-tool topics check --file topic-configs/benchmark-topics.json --brokers "$BROKER"
./kafka-tool topics apply --file topic-configs/benchmark-topics.json --brokers "$BROKER"
./kafka-tool topics check --file topic-configs/benchmark-topics.json --brokers "$BROKER"
```

`bench.control.v1` empfängt die Kontroll-Testnachrichten. `bench.flow.v1` empfängt den synthetischen Datenverkehr. Weder `test` noch `traffic` erzeugt fehlende Topics.

## 6. Eine Nachricht senden und wiederfinden

```bash
./kafka-tool test --once --brokers "$BROKER"
```

Bei PASS siehst du die Zeit bis zur Bestätigung durch Kafka und die Zeit bis zum Lesen genau dieser Nachricht. Das Werkzeug erfragt zuerst die numerische Endposition aller Partitionen. Dadurch kann der Consumer auch einen Record lesen, der bereits vor dem ersten abgeschlossenen Abruf angekommen ist. Ein Schlüssel aus Run-ID und Nachrichtennummer unterscheidet den Record von früheren Tests.

Für eine Verteilung mehrere Nachrichten nacheinander senden.

```bash
./kafka-tool test --messages 1000 --brokers "$BROKER"
```

Das Terminal zeigt die Messwerte. Die Datei `kafka-test-<run-id>.json` enthält zusätzlich Laufkennung, Einstellungen, Fehler und Zeitstempel.

## 7. Baseline automatisch mit Last vergleichen

```bash
./kafka-tool test --with-load --flow-rate 5000 --flow-size 512 --duration 60s --brokers "$BROKER"
```

Die erste Phase läuft ohne vom Werkzeug erzeugte Last. Dann startet der Datenverkehr automatisch. Nach der ersten Kafka-Bestätigung für eine Flow-Nachricht beginnt die zweite Messphase. `--duration` legt für jede Phase die Zeit fest, in der neue Messnachrichten gestartet werden. Eine bereits gesendete Nachricht darf innerhalb ihrer eigenen Frist fertig werden. Die Last endet automatisch. Bei Ctrl+C stoppt das Werkzeug das Senden und wartet begrenzt auf ausstehende Bestätigungen.

Vergleiche die Zeilen `Baseline` und `With load`, die erfolgreiche Sample-Zahl und die Fehler. Die Differenz ist Last minus Baseline. Für ein Quantil werden erfolgreiche Werte aufsteigend sortiert. p95 ist der Wert auf dem aufgerundeten Rang bei 95 Prozent. Bei wenigen Samples ist p99 grob. Wiederhole die Messung mit gleichen Einstellungen und notiere Broker- und Client-Auslastung, weitere Producer, UI-Polling und Host. Die Last läuft im selben Prozess wie die Messung. CPU- und Netzkonkurrenz am Client können sich daher im Ergebnis zeigen.

Die Zeitmessung läuft mit einer monotonen Uhr im Client. Sie umfasst den Kafka-Sende- und Leseweg. Die Messung erfasst weder eine isolierte Broker-Zeit noch den vollständigen Pfad NDT → Ryu → Switch → gNMI. Die Flow-Daten sind synthetische Kafka-Records.

## 8. Datenverkehr alleine erzeugen

```bash
./kafka-tool traffic --rate 5000 --size 512 --duration 60s --brokers "$BROKER"
```

Das erzeugt ausschließlich Nachrichten in `bench.flow.v1`. Die tatsächlich erreichte Rate und MiB/s basieren auf bestätigten Nachrichten und der Laufzeit einschließlich Drain. Die Rate kann durch Netzwerk, Broker, lokale CPU und die begrenzte Warteschlange geringer ausfallen als das Ziel. Ausstehende Nachrichten ohne beobachtete Bestätigung erscheinen als `unconfirmed`. Diese Werte zeigen die Producer-Leistung. Ob eine andere Anwendung die Records gelesen hat, wird nicht gemessen.

## 9. Häufige Fehler

| Meldung oder Beobachtung | Prüfen |
|---|---|
| Kein Broker erreichbar | Adresse, Management-Netz, Firewall und den angekündigten Broker-Listener. |
| Benchmark-Topic fehlt | Mit Schritt 5 die separate Datei für Testtopics prüfen und anwenden. |
| `DIFFERENT` bei Partitionen oder Replikation | Die Vorschau nennt die Abweichung. Vor einer manuellen Änderung Schlüsselverteilung und vorhandene Daten prüfen. |
| `DATA IMPACT` | Retention, Cleanup oder Segmentgrenzen einzeln prüfen. Erst danach eine gesonderte Bestätigung erwägen. |
| Probe mit Timeouts oder niedrige erreichte Rate | Samples und Fehler in der JSON-Ausgabe, Broker-Logs, lokale Auslastung und Disk prüfen. Erfolgreiche p99-Werte allein reichen bei vielen Fehlern nicht aus. |
| Speicher knapp | Auf NUC1 `df -h /srv/kafka44/data` und `sudo du -sh /srv/kafka44/data` verwenden. |
| Neustart oder bereits erfolgter Datenreset | Broker-Gesundheit prüfen und `topics check` ausführen. Fehlende Topics können nach geprüfter Vorschau neu angelegt werden. Das stellt keine alten Nachrichten oder Consumer-Offsets wieder her. |

