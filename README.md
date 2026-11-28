# Network Monitor

A real-time network traffic monitor written in Scala. It captures every packet going in and out of your machine, decodes it into a typed model, and analyzes the traffic live using Apache Pekko Streams.

> **Status: work in progress.** Live capture and real-time analysis work today. Kafka and Kafka Streams are next. See the [roadmap](#roadmap).

## What it does today

- **Live packet capture** from the active network interface (found automatically) via pcap4j and Npcap
- **Decoding into a typed domain model**:
    - IPv4 and IPv6
    - TCP, UDP and ICMP, with source and destination ports
    - Traffic direction (inbound, outbound, internal or unknown), worked out from the interface's own addresses
    - DNS questions and answers (A and AAAA records), the groundwork for labelling IPs with domain names
- **Robust decoding**: missing layers are modelled with `Option` instead of `null`, and packets that can't be decoded are skipped instead of crashing the stream
- **Real-time windowed analysis** with Pekko Streams:
    - Bytes in and out
    - Top hosts by traffic
    - Packet counts per protocol
    - Simple port-scan detection (one host probing many distinct ports)
- **Simulation mode**: a fake traffic generator for developing and testing without live capture

## Tech stack

| Area | Technology |
|---|---|
| Language | Scala 3 |
| Stream processing | Apache Pekko Streams |
| Packet capture | pcap4j + Npcap |
| Build | sbt |
| *Planned* | Apache Kafka, Kafka Streams, Docker Compose |

## Project structure

```
src/main/scala/netwatch/
├── Main.scala          Entry point: picks the interface, runs the stream, prints summaries
├── model/              Domain model: Packet, Direction, Protocol
├── capture/            Live capture: interface discovery, packet decoding, the Pekko Source
├── analysis/           Traffic statistics and port-scan detection
└── simulation/         Sample data and a fake traffic source
```

## Running it

### Requirements

- JDK 17 or newer
- sbt
- [Npcap](https://npcap.com), installed with **"WinPcap API-compatible mode"** enabled


### Start

```
sbt run
```

Or run `main` in `Main.scala` from your IDE. The app finds your active network interface, prints its addresses, and prints a traffic summary every few seconds. Stop it with Ctrl+C.

## How it works

1. **Interface discovery**: picks the first interface with a usable IPv4 address (not loopback or link-local) and collects all of its addresses as "my IPs".
2. **Capture source**: the blocking pcap4j handle is wrapped in a Pekko `Source.unfoldResource`, so opening, reading and closing are managed by the stream and reading respects backpressure. The packet's capture timestamp and original length come from the driver, not from the packet bytes.
3. **Decoding**: each raw packet becomes a `Packet` case class, or `None` if it isn't IPv4 or IPv6, or uses an unsupported protocol.
4. **Windowing**: `groupedWithin` cuts the endless stream into time-based batches, and each batch is analyzed with plain collection functions.

## Roadmap

- [x] Typed domain model and analysis functions
- [x] Pekko Streams pipeline with windowing
- [x] Live capture with IPv4/IPv6, TCP/UDP/ICMP and DNS decoding
- [ ] Send packets to **Apache Kafka**
- [ ] **Kafka Streams**: windowed metrics per host and protocol
- [ ] **DNS enrichment**: label traffic with domain names (a stream–table join on observed DNS answers)
- [ ] **Port-scan alerts** using time windows
- [ ] Live **dashboard**
- [ ] **Replay mode**: run the pipeline on recorded `.pcap` files, so it can be demoed without live capture
- [ ] **Docker Compose**: start everything with one command
- [ ] Unit tests and CI with GitHub Actions

## Privacy note

This tool sees metadata about all of your traffic, including every domain your machine looks up. Captures are processed in memory and not stored. Don't commit recorded captures of real traffic to a public repository.
