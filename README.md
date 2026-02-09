# Database CDC POC

## About

This project implements a PoC for Change Data Capture (CDC) using **Debezium** to capture changes from **MySQL** and **PostgreSQL** databases. The changes are streamed to a **Kafka** broker (running in KRaft mode, somehow lightweight I think?) and consumed by a simple **Python** listener.

This project is designed for a PoC running on Mac, so it uses host.docker.internal to connect to the listener environment. Keep in mind this must not be included in production.

The project mimics an isolated environment where the *Source* (Databases + CDC) and *Listener* (Kafka + Consumers) are separated.

## Structure

*   **Listener (`/listener`)**:
    *   **Kafka**: The core message pipeline running in KRaft mode (no Zookeeper so my Macbook won't die).
        *   Port `9092`: External access.
        *   Port `9094`: Dedicated port for CDC tools connecting from the Source environment.
    *   **Python Consumer**: Subscribes to CDC topics (`cdc-topic.*`), prints updates to logs, and saves them to the `/output` directory.
*   **Source (`/source`)**:
    *   **MySQL**: Source database 1.
    *   **PostgreSQL**: Source database 2.
    *   **Generator**: Python script that inserts random data into both databases periodically.
    *   **Debezium**: Connect (Kafka Connect) service that monitors the databases and pushes change events to the Listener's Kafka.

## Prerequisites

*   Docker and Docker Compose installed.
*   `curl` (for registering connectors).

## How to Run

### 1. Start the Listener Environment

The listener environment provides the Kafka broker and the python consumer.

```bash
cd listener
docker compose up -d --build
```

**Ports Exposed:**
*   `9092`: Kafka Broker (External).
*   `9094`: Kafka Broker (CDC / Internal).

#### View Consumer Logs
You can watch the consumer output the CDC events in real-time:

```bash
docker compose logs -f python-consumer
```

### 2. Start the Source Environment

The source environment contains the databases, the data generator, and the Debezium connector service.

```bash
cd ../source
docker compose up -d --build
```

**Ports Exposed:**
*   `8083`: Debezium (Kafka Connect) REST API.

### 3. Register Connectors

Once the `debezium` service is up and running (it may take a minute), you need to register the connectors for MySQL and PostgreSQL.

**Register MySQL Connector:**
```bash
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ -d @connectors/mysql.json
```

**Register PostgreSQL Connector:**
```bash
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ -d @connectors/postgres.json
```

## Note

Data engineering is so shit, I can even smell it through screen, and I so fucking hate it.

<img width="1000" height="545" alt="sad_data_science" src="https://github.com/user-attachments/assets/08e6e6ce-88f5-4ad9-afa6-48e577cce9a0" />

I also hate my fucking life, doing shitty tasks all the day.
