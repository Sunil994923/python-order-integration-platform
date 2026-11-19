# Windows Kafka Setup (Zero Cost, No Docker)

This project expects a **local single-node Apache Kafka** broker on `localhost:9092`.

## Prerequisites

- Java 17+ (Java 21 is fine)
- Free disk space for the Kafka download (~300 MB)

## Recommended approach: Kafka with KRaft (no ZooKeeper)

1. Download a recent Apache Kafka binary from the official site:  
   https://kafka.apache.org/downloads
2. Extract it to a local folder, for example: `C:\tools\kafka`
3. Follow the official **KRaft** local quick start for your Kafka version (generate a cluster ID, format storage, start the server).
4. Create topics used by this POC:

```bat
cd C:\tools\kafka
.\bin\windows\kafka-topics.bat --create --topic orders.created --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
.\bin\windows\kafka-topics.bat --create --topic orders.dlq --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
.\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092
```

> Note: Exact script paths can differ slightly by Kafka version. Prefer the official docs for the version you download. Some newer Kafka packages emphasize Unix scripts; if Windows `.bat` scripts are missing for your version, use WSL only if you choose to, or pick a Kafka 3.x package that still ships `bin\windows` helpers.

## Topics

| Topic | Purpose |
|-------|---------|
| `orders.created` | Newly accepted / transformed order events |
| `orders.dlq` | Permanently failed or retry-exhausted events |

## Verify broker

```bat
.\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092
```

Keep the Kafka server process running while you demo the API and consumer.
