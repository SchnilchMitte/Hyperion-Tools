---
title: Kafka NDT V1 auf NUC1
tags:
  - kafka
  - ndt
  - betrieb
---

# Kafka NDT V1 auf NUC1

Die V1-Werkzeuge verwenden die bestehende Docker-Compose-Installation auf NUC1 (Ubuntu 22.04, Kafka 4.4.0, einzelner KRaft-Broker und Controller). Kafka läuft im Container `kafka44` mit `network_mode: host`, dem Bind-Mount `/srv/kafka44/data` und der angekündigten Management-Adresse `172.20.202.41:9092`. Das Kafbat-UI bleibt auf NUC1 an `127.0.0.1:8081` gebunden. Die gestoppte native Kafka-Installation dient als Referenz. Alle Schritte verwenden den Docker-Broker.

## 1. Ist-Zustand erfassen

Auf NUC1 in einer Bash-Sitzung ausführen. Für Docker sind die üblichen lokalen Betriebsrechte erforderlich.

```bash
BROKER=172.20.202.41:9092
KAFKA_BIN=/opt/kafka/bin
docker ps --filter name=kafka44
docker inspect -f '{{.Config.Image}} {{.HostConfig.NetworkMode}} {{.State.Status}}' kafka44
docker inspect -f '{{range .Mounts}}{{println .Type .Source .Destination}}{{end}}' kafka44
docker logs --tail 80 kafka44
ss -ltn '( sport = :9092 or sport = :8081 )'
docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' kafka44 |
  grep -E '^KAFKA_(NODE_ID|ADVERTISED_LISTENERS|AUTO_CREATE_TOPICS_ENABLE|LOG_DIRS)='
docker exec kafka44 "$KAFKA_BIN/kafka-metadata-quorum.sh" --bootstrap-server "$BROKER" describe --status
docker exec kafka44 "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BROKER" --list
```

Container-Image, Host-Netzwerk, Mount-Quelle und -Ziel, Cluster-ID und Leader-ID festhalten. Falls das bestehende Image die Skripte an einem anderen Ort installiert hat, `KAFKA_BIN` auf diesen Pfad setzen. Das UI bei Bedarf vom Arbeitsplatz über einen SSH-Tunnel öffnen. `NUC1` steht hier für den erreichbaren SSH-Hostnamen oder dessen Adresse.

```bash
ssh -N -L 127.0.0.1:8081:127.0.0.1:8081 NUC1
```

Im Browser [Kafbat über den lokalen Tunnel](http://127.0.0.1:8081) öffnen. Für Messreihen UI-Polling beenden oder protokollieren.

## 2. Compose und Topic-Einstellungen sichern

Compose-Projekt, Dienst und Dateiliste anhand des laufenden Containers ermitteln. Den Projektpfad mit den tatsächlichen Compose-Dateien vergleichen. Falls Labels fehlen, die ursprünglich verwendeten Compose-Argumente aus der Betriebsdokumentation übernehmen.

```bash
PROJECT_DIR=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project.working_dir"}}' kafka44)
PROJECT=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' kafka44)
SERVICE=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}}' kafka44)
FILE_LIST=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project.config_files"}}' kafka44)
printf '%s\n' "$PROJECT_DIR" "$PROJECT" "$SERVICE" "$FILE_LIST"
IFS=, read -r -a COMPOSE_FILES <<< "$FILE_LIST"
cd "$PROJECT_DIR"
COMPOSE=(docker compose --project-directory "$PROJECT_DIR" --project-name "$PROJECT")
for file in "${COMPOSE_FILES[@]}"; do COMPOSE+=(-f "$file"); done
"${COMPOSE[@]}" ps "$SERVICE"
```

Im Beispiel liegt die Kopie dieses Projekts unter `$HOME/ndt-kafka`. Gegebenenfalls `TOOLS` anpassen. Falls das Deployment zusätzliche Env-Dateien, Profile oder Compose-Argumente benötigt, dieselben Optionen wie beim bestehenden Projekt verwenden. Die gerenderte Sicherung kann Geheimnisse enthalten.

```bash
TOOLS="$HOME/ndt-kafka"
umask 077
BACKUP=$(mktemp -d "$HOME/kafka-config-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")
for i in "${!COMPOSE_FILES[@]}"; do
  cp -p -- "${COMPOSE_FILES[$i]}" "$BACKUP/$i-$(basename "${COMPOSE_FILES[$i]}")"
done
if [ -f "$PROJECT_DIR/.env" ]; then cp -p -- "$PROJECT_DIR/.env" "$BACKUP/.env"; fi
cp -p -- "$TOOLS/topic-configs/kafka-topics.json" "$TOOLS/topic-configs/benchmark-topics.json" "$BACKUP/"
"${COMPOSE[@]}" config > "$BACKUP/compose.before.yaml"
printf '%s\n' "$BACKUP"
```

Gegebenenfalls referenzierte Env-Dateien zusätzlich sichern. Diese Kopien sichern Konfigurationen. Für Nachrichtendaten ist eine separat geplante Datensicherung erforderlich.

## 3. Automatische Topic-Erzeugung ausschalten

In der aktiven Compose-Datei den bestehenden Dienst `$SERVICE` bearbeiten, der den Container `kafka44` erzeugt. Den zu bearbeitenden Pfad anhand der oben ausgegebenen Dateiliste wählen.

```bash
printf '%s\n' "${COMPOSE_FILES[@]}"
read -r -p 'Aktive Compose-Datei des Kafka-Dienstes: ' EDIT_FILE
"${EDITOR:-nano}" "$EDIT_FILE"
```

Unter dem vorhandenen Mapping `environment` des Kafka-Dienstes diesen Eintrag ergänzen oder aktualisieren.

```yaml
KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
```

Bei einer Listenform von `environment` den Eintrag als `- KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` setzen. Die wirksame Konfiguration prüfen.

```bash
"${COMPOSE[@]}" config --quiet
"${COMPOSE[@]}" config > "$BACKUP/compose.after.yaml"
diff -u "$BACKUP/compose.before.yaml" "$BACKUP/compose.after.yaml"
```

Im Diff ausschließlich die erwartete Environment-Änderung akzeptieren. Image, Ports, Mounts, `network_mode`, KRaft-Rollen und Cluster-ID anhand der gesicherten Konfiguration abgleichen. Wenn die Einstellung bereits aktiv ist, direkt mit der Verifikation fortfahren. Andernfalls im Wartungsfenster den einzelnen Kafka-Dienst mit der geänderten Compose-Konfiguration starten. Für den einzigen Broker entsteht eine kurze Unterbrechung.

```bash
"${COMPOSE[@]}" up -d --no-deps --no-build --pull never "$SERVICE"
"${COMPOSE[@]}" ps "$SERVICE"
docker logs --tail 80 kafka44
```

Compose übernimmt eine Environment-Änderung durch Neuerstellung des betroffenen Containers mit dem vorhandenen Bind-Mount. Ein einfacher `docker compose restart` übernimmt geänderte Environment-Einträge nicht. Keine Speicherformatierung, Löschung von Topics oder Volumes, Änderung der Cluster-ID oder Ersetzung der Deployment-Dateien durchführen. [Docker Compose up](https://docs.docker.com/reference/cli/docker/compose/up/) · [Kafka Broker-Konfiguration](https://kafka.apache.org/44/configuration/broker-configs/)

## 4. Broker und effektive Einstellung prüfen

Nach erfolgreichem Start müssen Cluster-ID und erwarteter Bind-Mount dem Ist-Zustand entsprechen. `NODE_ID` bei Bedarf anhand der Leader-ID der Einzelbroker-Installation setzen.

```bash
docker inspect -f '{{range .Mounts}}{{println .Type .Source .Destination}}{{end}}' kafka44
docker exec kafka44 "$KAFKA_BIN/kafka-metadata-quorum.sh" --bootstrap-server "$BROKER" describe --status
docker exec kafka44 "$KAFKA_BIN/kafka-broker-api-versions.sh" --bootstrap-server "$BROKER"
docker exec kafka44 "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BROKER" --list
NODE_ID=$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' kafka44 | sed -n 's/^KAFKA_NODE_ID=//p')
if [ -z "$NODE_ID" ]; then
  read -r -p 'KRaft-Node-ID aus dem Quorum-Status: ' NODE_ID
fi
set -o pipefail
docker exec kafka44 "$KAFKA_BIN/kafka-configs.sh" --bootstrap-server "$BROKER" \
  --entity-type brokers --entity-name "$NODE_ID" --describe --all |
  grep -E '^[[:space:]]*auto\.create\.topics\.enable=false([[:space:]]|$)'
```

Erwartet wird `auto.create.topics.enable=false` in der effektiven Broker-Konfiguration. Die Environment-Variable allein ersetzt diese Prüfung nicht. Bei Fehlern die Broker-Logs prüfen und vor der Topic-Initialisierung den gesunden Zustand wiederherstellen. Die Einstellung ist eine Broker-Eigenschaft und wird vom Topic-Tool weder gelesen noch gesetzt.

## 5. Werkzeuge bauen und installieren

Go 1.26.4 oder eine kompatible neuere Version auf einem Build-Rechner mit Zugriff auf den Modulproxy verwenden. Bei Bedarf kann Go auf einem Linux/amd64-Build-Rechner ohne Root-Rechte in einem neuen Verzeichnis installiert werden. [Offizielle Go-Downloads mit Prüfsummen](https://go.dev/dl/#go1.26.4)

```bash
mkdir -p "$HOME/.local"
GO_INSTALL=$(mktemp -d "$HOME/.local/go-1.26.4-XXXXXX")
(
  cd "$GO_INSTALL" &&
  curl -fL -o go.tar.gz https://go.dev/dl/go1.26.4.linux-amd64.tar.gz &&
  printf '%s  %s\n' 1153d3d50e0ac764b447adfe05c2bcf08e889d42a02e0fe0259bd47f6733ad7f go.tar.gz |
    sha256sum -c - &&
  tar -xzf go.tar.gz
) && export PATH="$GO_INSTALL/go/bin:$PATH"
go version
```

Auf dem Zielhost die Architektur mit `uname -m` feststellen. `x86_64` entspricht `amd64`, `aarch64` entspricht `arm64`. Hier wird für Linux/amd64 gebaut.

```bash
cd "$HOME/ndt-kafka"
go version
go mod download
go fmt ./...
go vet ./...
go test ./...
mkdir -p bin
for tool in kafka-topic-admin kafka-latency-test kafka-traffic-generator; do
  GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o "bin/$tool" "./cmd/$tool" || break
done
```

Bei Cross-Build auf einem Windows-Rechner in PowerShell dieselben Zielvariablen für den Build-Prozess setzen.

```powershell
$env:GOOS = 'linux'
$env:GOARCH = 'amd64'
$env:CGO_ENABLED = '0'
New-Item -ItemType Directory -Force bin | Out-Null
foreach ($tool in 'kafka-topic-admin','kafka-latency-test','kafka-traffic-generator') {
    go build -trimpath -o "bin/$tool" "./cmd/$tool"
    if ($LASTEXITCODE -ne 0) { throw "Build fehlgeschlagen: $tool" }
}
Remove-Item Env:GOOS,Env:GOARCH,Env:CGO_ENABLED
```

Auf dem Linux-Zielrechner Binaries und `topic-configs/` in das Projektverzeichnis kopieren. Go ist dort für die Ausführung nicht erforderlich. Bei Transfer von Windows Ausführungsbits setzen.

```bash
cd "$HOME/ndt-kafka"
chmod u+x bin/kafka-topic-admin bin/kafka-latency-test bin/kafka-traffic-generator
./bin/kafka-topic-admin --help
./bin/kafka-latency-test --help
./bin/kafka-traffic-generator --help
```

## 6. NDT-Topics prüfen und anlegen

```bash
cd "$HOME/ndt-kafka"
BROKER=172.20.202.41:9092
./bin/kafka-topic-admin validate -config topic-configs/kafka-topics.json
./bin/kafka-topic-admin plan -brokers "$BROKER" -config topic-configs/kafka-topics.json
```

Die Offline-Validierung meldet 15 Topics. Der Plan meldet `CORRECT`, `MISSING`, `DRIFTED` oder einen Abfragefehler pro Topic. Fehlende Topics ergeben im Plan einen Fehlerstatus und sind beim ersten Lauf zu erwarten. `effective` bezeichnet den wirksamen Wert, `topic override` eine explizite Topic-Einstellung und `inherited` einen geerbten Wert. Bei Abfragefehlern zuerst die Verbindung und Berechtigungen prüfen. Vor Apply Cluster, Pfad der Topic-Einstellungen, fehlende Topics und Disk-Reserve bestätigen. Bestehende Abweichungen einzeln prüfen.

```bash
./bin/kafka-topic-admin apply -brokers "$BROKER" -config topic-configs/kafka-topics.json
./bin/kafka-topic-admin check -brokers "$BROKER" -config topic-configs/kafka-topics.json
```

Apply legt fehlende Topics an und prüft das Ergebnis. Bereits vorhandene Topics einschließlich `thesis-test` werden nicht verändert. Ein Fehlerstatus kann Teilfortschritt bedeuten. Den Check erneut ausführen und die Fehlerursache beheben, bevor Apply wiederholt wird.

Die fünf kompaktierten Topics sind `net.topology.node.v1`, `net.topology.link.v1`, `net.state.device.v1`, `net.state.interface.v1` und `net.health.component.v1`. Alle übrigen NDT-Topics verwenden `delete`. Die State-Topics bleiben bis zum zukünftigen State Builder unbefüllt. Für Heartbeats steht `net.health.heartbeat.v1` als Historie bereit. Ein späterer Health Monitor kann daraus den Komponentenzustand ableiten. Leser müssen Zeitstempel und Ablaufgrenzen auswerten, da ein gespeicherter Wert `HEALTHY` mit der Zeit veraltet.

## 7. Benchmark-Topics explizit anlegen und ein Topic testen

```bash
./bin/kafka-topic-admin validate -config topic-configs/benchmark-topics.json
./bin/kafka-topic-admin plan -brokers "$BROKER" -config topic-configs/benchmark-topics.json
./bin/kafka-topic-admin apply -brokers "$BROKER" -config topic-configs/benchmark-topics.json
./bin/kafka-topic-admin check -brokers "$BROKER" -config topic-configs/benchmark-topics.json
./bin/kafka-latency-test -brokers "$BROKER" -topic bench.control.v1 \
  -count 1 -warmup 0 -payload-bytes 256 -request-timeout 5s -timeout 20s -output-dir results/smoke
```

Die JSON-Ausgabe des Smoke-Tests sollte je einen erfolgreichen Ack- und Consumer-Messwert ausweisen. In `results/smoke/probe-*/messages.csv` steht eine Zeile mit `status=ok` und beiden Latenzwerten. Die CLI schreibt ausschließlich in den jeweiligen Benchmark-Namensraum. Topic-Namen für eigene Dateien mit Benchmark-Topic-Einstellungen innerhalb von `bench.control.*` bzw. `bench.flow.*` vergeben.

## 8. Baseline und Lastmessung wiederholen

Für beide Szenarien denselben Probe-Host, dieselben Einstellungen, dieselbe Broker-Konfiguration und dieselben Topic-Einstellungen verwenden. Beispiel mit drei Wiederholungen je Szenario, 25 Aufwärm- und 1000 Messnachrichten pro Lauf. Den Lastgenerator auf einem festen Host ausführen. Bei gemeinsamem Client-Host kann dessen CPU- oder Netzwerkbelastung in den Messwert eingehen.

```bash
mkdir -p results
date -u > results/client-clock.txt
timedatectl status >> results/client-clock.txt
./bin/kafka-topic-admin check -brokers "$BROKER" -config topic-configs/benchmark-topics.json > results/topic-configs.txt
for n in 1 2 3; do
  ./bin/kafka-latency-test -brokers "$BROKER" -topic bench.control.v1 \
    -count 1000 -warmup 25 -payload-bytes 256 -acks all -linger 0s \
    -interval 100ms -request-timeout 5s -timeout 4m -output-dir "results/baseline-$n" || break
done
```

Für jeden Lastlauf in Terminal A ausführen. `n` pro Wiederholung auf 1, 2 bzw. 3 setzen. Beispieldauer und Startabstand so wählen, dass das Lastfenster den gesamten Messlauf umfasst. `Ctrl+C` beendet die Produktion und lässt den Generator bis zur konfigurierten Flush-Frist ausstehende Zustellungen abarbeiten.

```bash
n=1
mkdir -p results
./bin/kafka-traffic-generator -brokers "$BROKER" -topic bench.flow.v1 \
  -rate 1000 -payload-bytes 512 -duration 4m -acks all -linger 5ms \
  -compression none -seed 1 -request-timeout 5s -flush-timeout 10s > "results/load-$n.json"
```

Terminal B etwa zehn Sekunden nach dem Start von Terminal A starten. `n` entsprechend setzen. Bei langsamen Läufen die tatsächliche Überlappung anhand der UTC-Intervalle in beiden Reports kontrollieren. Für gültige Vergleiche die Lastdauer gegebenenfalls verlängern und die Wiederholung neu messen.

```bash
n=1
./bin/kafka-latency-test -brokers "$BROKER" -topic bench.control.v1 \
  -count 1000 -warmup 25 -payload-bytes 256 -acks all -linger 0s \
  -interval 100ms -request-timeout 5s -timeout 4m -output-dir "results/loaded-$n"
find results -type f \( -name messages.csv -o -name summary.json -o -name 'load-*.json' \)
```

Beim Laden werden synthetische Kafka-Records erzeugt. Die gemeldeten `achieved_records_per_second` zählen bestätigte Records pro Sekunde einschließlich Flush-Zeit; `achieved_payload_mib_per_second` zählt bestätigte Nutzdatenbytes vor Kompression. Laststufe, Broker-Host und Client-Host, Zeitsynchronisation beziehungsweise UTC-Kontext, Broker-Version, Kafka- und Host-Auslastung, sonstigen Traffic und UI-Polling pro Messreihe festhalten.

```bash
# Auf NUC1 in einem separaten Terminal, zu vergleichbaren Zeitpunkten.
date -u
timedatectl status
docker stats --no-stream kafka44
df -h /srv/kafka44/data
sudo du -sh /srv/kafka44/data
```

- **Ack-Latenz** misst vom Start der Produktion bis zur beobachteten Broker-Bestätigung im Client.
- **Consumer-Latenz** misst bis zur Beobachtung des passenden Records im Consumer. Direkte Partitionszuweisung verwendet zuvor abgefragte numerische Log-Endoffsets. Die Probe nutzt keine Consumer-Gruppe und kein Offset-Commit. Der Consumer korreliert anhand von Run-ID und Nachrichten-ID.
- **p50, p95 und p99** sind die Werte an den aufgerundeten Rängen 50 %, 95 % und 99 % der aufsteigend sortierten erfolgreichen Messungen des jeweiligen Messpunkts. p99 reagiert auf langsame Ausreißer und wird mit kleinen Stichproben grob geschätzt. Je Lauf p99 und Maximalwert zusammen mit Stichprobengröße, Fehlern und Timeouts vergleichen. Warm-up fließt nicht in die Quantile ein.
- Beide Zeitdifferenzen werden im selben Prozess mit einer monotonen Uhr ermittelt. UTC-Zeitstempel dienen der Zuordnung von Messungen und Lastfenstern. Beide Werte umfassen Client- und Netzwerkanteile. Eine vollständige NDT-Regelschleife würde zusätzliche Systeme und Verarbeitungsschritte enthalten.
- Fehlende Verbraucherbeobachtungen, Ack-Fehler, Zeitüberschreitungen und nicht gestartete Nachrichten stehen in den Zählern. Bei einer Fristüberschreitung kann ein Record noch erfolgreich geschrieben werden. Die fehlende Beobachtung beschreibt das Messfenster. Ein guter p99 bei hoher Fehlerrate beschreibt nur die erfolgreichen Beobachtungen.

## 9. Speicher und Wiederanlauf

`retention.bytes` gilt je Partition. Log-Segmentwechsel, verzögerte Löschung, Indizes, interne Topics und kompaktierte Daten beeinflussen den tatsächlich belegten Speicher. Für `net.flow.sample.v1` ergeben vier Partitionen mit je 8 GiB ein anfängliches Retention-Budget von 32 GiB. Disk-Reserve und Entwicklung regelmäßig prüfen.

```bash
df -h /srv/kafka44/data
sudo du -sh /srv/kafka44/data
docker exec kafka44 "$KAFKA_BIN/kafka-log-dirs.sh" --bootstrap-server "$BROKER" \
  --describe --topic-list net.flow.sample.v1,bench.flow.v1
```

Nach einem normalen Neustart zuerst Broker-Gesundheit, Cluster-ID und Auto-Erzeugung prüfen. Danach Check wiederholen. Nach einem separat genehmigten und bereits ausgeführten vollständigen Datenreset zunächst den vorgesehenen neuen Ist-Zustand bestätigen. Die Dateien mit Topic-Einstellungen erlauben anschließend die Wiederanlage der leeren Topic-Struktur. Gelöschte Nachrichten und Consumer-Offsets werden dadurch nicht wiederhergestellt. Replikationsfaktor eins bietet keine Ausfallsicherheit auf Broker-Ebene.

```bash
./bin/kafka-topic-admin check -brokers "$BROKER" -config topic-configs/kafka-topics.json
# Bei erwarteten fehlenden Topics nach geprüftem Plan erneut anwenden.
./bin/kafka-topic-admin apply -brokers "$BROKER" -config topic-configs/kafka-topics.json
./bin/kafka-topic-admin check -brokers "$BROKER" -config topic-configs/kafka-topics.json
# Bei Bedarf den geprüften Benchmark-Plan aus Schritt 7 separat wiederholen.
```

## 10. Spätere Integration vorbereiten

1. Laufende Versionen und reale Exportkonfigurationen von Telegraf/gNMI und GoFlow2/sFlow erfassen. Ziel-Topic, Producer-Optionen und Zugriff auf je eine repräsentative Nachricht klären.
2. Mit einem berechtigten Read-only-Client in einem Test-Topic oder an einem bestätigten Partitionsoffset Key, Header, Timestamp, Partition und Payload untersuchen. Beispiele datensparsam ablegen und sensible Geräte- und Adressdaten redigieren. Bei einem bekannten Testoffset kann das Standardwerkzeug direkt lesen.

   ```bash
   read -r -p 'Topic der freigegebenen Testnachricht: ' SAMPLE_TOPIC
   read -r -p 'Partition: ' SAMPLE_PARTITION
   read -r -p 'Offset: ' SAMPLE_OFFSET
   umask 077
   docker exec kafka44 "$KAFKA_BIN/kafka-console-consumer.sh" --bootstrap-server "$BROKER" \
     --topic "$SAMPLE_TOPIC" --partition "$SAMPLE_PARTITION" --offset "$SAMPLE_OFFSET" \
     --max-messages 1 --timeout-ms 5000 --property print.headers=true \
     --property print.key=true --property print.timestamp=true > sample-record.bin
   ```

   Die Ausgabe enthält Formatter-Felder und Trennzeichen. Für eine bytegenaue Payload-Analyse den Go-Consumer den Record-Value separat speichern lassen.
3. Vor einer Entscheidung über ein einheitliches Format die realen Outputs vergleichen. Beispielsweise kann ein Go-Consumer bestätigtes JSON mit `encoding/json` dekodieren und Protobuf mit aus den bestätigten .proto-Dateien erzeugten Go-Typen. Die Formatwahl erfolgt anhand der Produzenten und der tatsächlich verfügbaren Verträge.
4. Stabile Schlüssel, Einheiten, Zeitstempel, Schemaentwicklung und Fehlerrouting abstimmen. Für kompaktierte Topics Schlüssel und Tombstone-Verhalten gesondert testen. RouteNet-Verträge und NDT-Zuständigkeiten vor jeder Integration erheben. Die Bereitstellung der Topics ist der aktuelle Integrationsumfang.

[Projektübersicht und Design](../README.md) · [Apache Kafka 4.4 Topic-Konfiguration](https://kafka.apache.org/44/configuration/topic-configs/)

