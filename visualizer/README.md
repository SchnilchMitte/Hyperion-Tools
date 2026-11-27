# Kafka report visualizer

Open **index.html** in Edge, Firefox, or Chrome. On Windows you can double-click it. Everything runs locally, including file parsing. No Go installation, server, or broker connection is required.

Start with the labeled example from the 30-second benchmark, or select **Import JSON** and choose one or more V2 `kafka-test-*.json` reports. Drag and drop also works. V1 latency `summary.json` and standalone traffic JSON reports are supported. Imported files are kept in memory until the page closes or reloads.

Select a report to see its latency profile, control attempts, failure counts, flow delivery rate, and original JSON. Switch between send-to-consume and producer acknowledgement. The comparison table uses the selected metric for all imported phases and reports.

Enter a deadline in milliseconds to compare it with the reported percentiles and maximum. Summary reports provide bounds on deadline compliance among successful observations. An exact miss count generally requires individual measurements. Compare failure counts alongside the latency distribution, and use the achieved flow rate during the loaded phase when interpreting the effect of competing traffic.
