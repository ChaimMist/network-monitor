# netwatch

[![CI](https://github.com/YOUR_USER/networkMonitor/actions/workflows/ci.yml/badge.svg)](https://github.com/YOUR_USER/networkMonitor/actions/workflows/ci.yml)

A real-time network traffic pipeline. It captures every packet on my machine, streams it through Kafka, and turns it into live metrics: bytes per host and **per website** per 30 seconds, plus port-scan alerts. Results land in Elasticsearch and are charted in Grafana.

![Grafana dashboard showing traffic per 30 seconds and top domains](docs/dashboard.png)

*The included Grafana dashboard: traffic per 30-second window, and the top domains by volume.*

## About this project

I built netwatch to learn the JVM streaming stack (Scala, Pekko Streams, Kafka Streams) after several years of working with Kafka in Node.js. I used an AI assistant as a tutor in a chat, not as an in-editor code generator: it explained concepts, suggested approaches and reviewed my code, and I wrote, ran and debugged the project in my own editor, step by step. In places I worked from example snippets from the chat. The unit tests were mostly AI-generated, and the commit history says so.

## Architecture

```mermaid
flowchart LR
    NIC[Network card<br/>Npcap] --> CAP[Capture service<br/>Scala, Pekko Streams, pcap4j]
    CAP --> NP[(network-packets<br/>key: remote IP)]

    NP --> STR[Streams service<br/>Kafka Streams]

    STR --> IPD[(ip-domains<br/>compacted)]
    IPD -. GlobalKTable .-> STR
    STR --> HT[(host-traffic)]
    STR --> DT[(domain-traffic<br/>compacted)]
    STR --> AL[(scan-port-alert)]

    DT --> KC[Kafka Connect<br/>Elasticsearch sink]
    KC --> ES[(Elasticsearch)]
    ES --> GF[Grafana]
```

The two Scala services never call each other. They only read and write Kafka topics.

### Topics

| Topic | Key | Value | Purpose |
| --- | --- | --- | --- |
| `network-packets` | remote IP | `Packet` JSON | Every decoded packet |
| `ip-domains` | IP address | domain name | DNS answers, read back as a `GlobalKTable` (compacted) |
| `host-traffic` | remote IP + window | `HostTraffic` JSON | Bytes per IP per window |
| `domain-traffic` | `domain@windowStart` | `HostTraffic` JSON | Bytes per website per 30 s window (compacted) |
| `scan-port-alert` | remote IP | `PortScanAlert` JSON | Port-scan detections |

## What each part does

### Capture service (`capture/`)

- **`NetworkInterfaces`** picks the network card that carries internet traffic. It asks the OS which local IP routes to `8.8.8.8` (nothing is sent) and selects the interface that holds that IP. A simpler filter picked Docker's virtual adapter by mistake.
- **`PcapSource`** wraps pcap4j's blocking "next packet" call in a Pekko `Source` with `unfoldResource`: open the handle, read one packet per element, close it when the stream ends.
- **`PacketDecoder`** turns raw bytes into a `Packet`: IPv4 and IPv6, TCP, UDP and ICMP, ports, direction, and DNS questions and A/AAAA answers. It returns `None` for traffic it doesn't track.
- The stream ends in a Pekko Connectors Kafka producer sink, keyed by remote IP, so backpressure reaches all the way to Kafka.
- A simulated traffic source (`FakeTraffic`) lets the pipeline run without a network card.

### Streams service (`streams/`)

One Kafka Streams app. `main` wires small pipeline objects together, all starting from the same decoded packet stream.

- **`PacketsStream`** decodes JSON into `Packet`. Malformed messages are logged and dropped with `flatMapValues` instead of crashing the app.
- **`HostTrafficPipeline`** sums bytes per remote IP in tumbling windows, in a named state store.
- **`IpDomains`** turns each DNS answer into one `ip -> domain` record, and reads the topic back as a `GlobalKTable`.
- **`DomainTrafficPipeline`** left-joins each packet with the domain table (no known domain falls back to the IP), re-keys by domain, and sums bytes per 30-second window. Re-keying causes a repartition through an internal topic, so all of one site's IPs are counted together.
- **`PortScans`** detects scans with the Processor API (see below).

### Port-scan detection

An IP that touches 20 or more different ports on this machine within 60 seconds raises one alert, followed by a 5-minute cooldown for that IP.

I used the Processor API instead of the DSL because windows can split one scan across a boundary, and the DSL emits on every update, so "alert once, then cool down" isn't expressible. The processor keeps a per-IP note in a state store (ports with their last-seen time, and the time of the last alert), stored with a small generic circe-based JSON serde.

## Design decisions

- **Key by remote IP.** All packets for one host land in one partition, so per-host order is preserved and per-host aggregation needs no repartition.
- **Output topics are the public API, changelogs are not.** Changelog topics are internal, binary, and deleted on reset.
- **`domain@windowStart` as the key of `domain-traffic`.** One record per domain per window. With compaction, the topic holds the latest total of each window, so downstream consumers don't double-count running-total updates. The Elasticsearch sink uses the key as the document ID, so each update overwrites the previous one.
- **`leftJoin`, not `join`.** Traffic without a known domain (DNS cached before the app started, DNS-over-HTTPS) is kept under its IP.
- **`GlobalKTable` for IP to domain.** Small lookup data: no co-partitioning, any lookup key, and loaded before processing starts.
- **Explicit serdes and named state stores** wherever the value type changes, so changelog names stay stable.
- **Shared `model` module.** The JSON format is the contract between services, with round-trip tests protecting it.

## Project layout

```
netwatch/
├── build.sbt              # one build, three modules
├── docker-compose.yml     # Kafka, AKHQ, Elasticsearch, Kafka Connect, Grafana
├── infra/
│   ├── elasticsearch/     # index template (date fields)
│   ├── connect/           # Elasticsearch sink connector config
│   └── grafana/
│       └── dashboards/    # exported dashboard JSON
├── docs/                  # screenshots
├── model/                 # Packet, Direction, Protocol, HostTraffic, PortScanAlert + circe codecs
├── capture/               # live capture, decoding, Kafka producer, simulation
└── streams/               # Kafka Streams pipelines
```

## Running it

**Requirements:** JDK 21+, sbt, Docker, and [Npcap](https://npcap.com) (Windows, installed in "WinPcap API-compatible mode") for live capture.

1. **Start the infrastructure:**
   ```
   docker compose up -d
   ```
   Kafka on `localhost:9092`, AKHQ on [localhost:8081](http://localhost:8081), Elasticsearch on `localhost:9200`, Kafka Connect on `localhost:8083`, Grafana on [localhost:3000](http://localhost:3000).

2. **Create the topics** (3 partitions each; use `cleanup.policy=compact` for `ip-domains` and `domain-traffic`): `network-packets`, `ip-domains`, `host-traffic`, `domain-traffic`, `scan-port-alert`. AKHQ has a UI for this.

3. **Create the Elasticsearch index template** and register the sink connector:
   ```
   curl -X PUT "localhost:9200/_index_template/domain-traffic" -H "Content-Type: application/json" --data-binary "@infra/elasticsearch/domain-traffic-template.json"
   curl -X POST -H "Content-Type: application/json" --data-binary "@infra/connect/domain-traffic-sink.json" localhost:8083/connectors
   ```

4. **Run the services** (each in its own terminal):
   ```
   sbt streams/run
   sbt capture/run
   ```

5. **Open Grafana** at [localhost:3000](http://localhost:3000) (default login `admin` / `admin`):
   - Add an Elasticsearch data source: URL `http://elasticsearch:9200`, index `domain-traffic`, time field `windowStart`.
   - Import the ready-made dashboard from `infra/grafana/dashboards/netwatch.json` (Dashboards, New, Import). If a panel shows no data source, edit it and select the data source you just added.

**Tests:** `sbt test` runs every module. CI runs the same command on each push.

## Known limitations

- **Live capture runs on the host, not in Docker.** Docker on Windows can't see the physical network card, so only Kafka and the downstream tools run in Compose.
- **Packet sizes can exceed 1500 bytes.** The network driver merges TCP segments before Npcap sees them (receive segment coalescing), so byte totals are correct and packet counts are slightly low.
- **Some IPs never get a domain name:** lookups cached by the OS before the app started, and DNS-over-HTTPS, produce no DNS packets on the wire. Their traffic is shown under the IP.
- **The first packets of a new connection can arrive before their DNS mapping** reaches the table. This is expected eventual consistency.
- **Only the physical adapter is captured,** not VM or VPN interfaces, to avoid double-counting.
- **Single Kafka broker,** so replication factors are 1.
- **Delivery is at-least-once.** A crash can produce a duplicate alert, though the cooldown suppresses most of them.

## Roadmap

- [x] Packet capture and decoding (IPv4/IPv6, TCP/UDP/ICMP, DNS)
- [x] Pekko Streams pipeline with backpressure
- [x] Kafka producer
- [x] Windowed metrics per host and per domain
- [x] DNS enrichment with a `GlobalKTable`
- [x] Port-scan detection (Processor API)
- [x] Elasticsearch sink and Grafana dashboard
- [x] Dashboard JSON included in the repo
- [ ] Provision the Grafana data source and dashboard automatically on `docker compose up`
- [ ] Alerts panel (second connector for `scan-port-alert`)
- [ ] Topology tests with `TopologyTestDriver`
- [ ] Dead-letter topic for malformed messages
- [ ] Avro or Protobuf with a schema registry
- [ ] Containerize the services, with a simulation mode for Compose
- [ ] Replay mode from `.pcap` files

## Privacy

Captured traffic describes everything a machine talks to. Don't commit real captures: `*.pcap` and `*.pcapng` are in `.gitignore`, and the tests use generated packets only.
