# Apache Kafka — IoT Sensor Data Pipeline Demo

> YZV 322E Applied Data Engineering — Individual Tool Presentation  

> Istanbul Technical University, Spring 2026

> Nurettin Macit - 150220329


---

## 1. What is this tool?

Apache Kafka is an open-source distributed event streaming platform originally developed at LinkedIn and released in 2011. It is designed for high-throughput, fault-tolerant, publish-subscribe data pipelines where producers write messages to named **topics** and consumers read them independently at their own pace. Kafka persists messages on disk, supports millions of events per second, and is a core backbone in modern real-time data engineering architectures.

---


## 2. Prerequisites

| Requirement | Minimum Version |
|-------------|----------------|
| OS | Windows 10/11, macOS 12+, or Ubuntu 20.04+ |
| Docker Desktop | 24.0+ |
| Docker Compose | v2.20+ (bundled with Docker Desktop) |
| Python | 3.9+ |
| pip | 23+ |

Check your versions:

```bash
docker --version
docker compose version
python --version
pip --version
```

> **Windows users:** Make sure Docker Desktop is running before executing any commands.

---

## 3. Installation

### Step 1 — Clone the repository

```bash
git clone https://github.com/<your-username>/apache-kafka-demo.git
cd apache-kafka-demo
```

### Step 2 — Copy the environment file

```bash
cp .env.example .env
```

### Step 3 — Start Kafka and Kafka UI with Docker Compose

```bash
docker compose up -d
```

This command pulls the `apache/kafka:latest` image (official Apache Kafka, KRaft mode — no Zookeeper required) and the `provectuslabs/kafka-ui` image. The first pull may take a minute or two depending on your connection.

### Step 4 — Verify Kafka is healthy

```bash
docker compose ps
```

Wait until the `kafka` service shows `healthy` in the **Status** column. This takes approximately 30–60 seconds.

```
NAME        IMAGE                          STATUS
kafka       apache/kafka:latest            Up (healthy)
kafka-ui    provectuslabs/kafka-ui:latest  Up
```

### Step 5 — Install Python dependencies

```bash
pip install -r requirements.txt
```

---

## 4. Running the example

You need **two separate terminal windows**.

### Terminal 1 — Start the consumer first

```bash
python consumer.py
```

The consumer connects to Kafka and waits for incoming messages.

### Terminal 2 — Start the producer

```bash
python producer.py
```

The producer sends one simulated sensor reading per second to the `sensor-data` topic.

### Optional — Open Kafka UI

Navigate to [http://localhost:8080](http://localhost:8080) in your browser to inspect topics, partitions, consumer groups, and live message flow visually.

### Stopping everything

Press `Ctrl+C` in both terminal windows to stop the producer and consumer, then:

```bash
docker compose down
```

To also remove the stored Kafka data volume:

```bash
docker compose down -v
```

---

## 5. Expected output

### Producer terminal

```
Connected to Kafka broker at localhost:9092
Producing messages to topic 'sensor-data' (Ctrl+C to stop)...

[SENT] {'sensor_id': 'sensor-02', 'temperature': 27.45, 'humidity': 63.21, 'timestamp': '2026-05-01T10:23:45.123456+00:00'}
[SENT] {'sensor_id': 'sensor-01', 'temperature': 31.10, 'humidity': 55.87, 'timestamp': '2026-05-01T10:23:46.234567+00:00'}
[SENT] {'sensor_id': 'sensor-03', 'temperature': 24.67, 'humidity': 71.34, 'timestamp': '2026-05-01T10:23:47.345678+00:00'}
[SENT] {'sensor_id': 'sensor-02', 'temperature': 29.88, 'humidity': 58.90, 'timestamp': '2026-05-01T10:23:48.456789+00:00'}
```

### Consumer terminal

```
Consuming from topic 'sensor-data' (Ctrl+C to stop)...

Offset   Sensor       Temp (°C)    Humidity (%)   Timestamp
----------------------------------------------------------------------
0        sensor-02    27.45        63.21          2026-05-01T10:23:45.123456+00:00
1        sensor-01    31.1         55.87          2026-05-01T10:23:46.234567+00:00
2        sensor-03    24.67        71.34          2026-05-01T10:23:47.345678+00:00
3        sensor-02    29.88        58.9           2026-05-01T10:23:48.456789+00:00
```

> **Tip:** Start a second consumer in a third terminal with a different `KAFKA_GROUP_ID` environment variable to see Kafka deliver the same messages independently to multiple consumer groups:
> ```bash
> KAFKA_GROUP_ID=analytics-group python consumer.py
> ```

---

## 6. AI usage disclosure

See [ai_usage.md](ai_usage.md) for a full breakdown of which parts of this project used AI assistance and how.

---

## Repository structure

```
apache-kafka-demo/
├── docker-compose.yml   # Kafka (KRaft) + Kafka UI services
├── .env.example         # Environment variable template
├── requirements.txt     # Python dependencies
├── producer.py          # Sends simulated sensor data to Kafka
├── consumer.py          # Reads and displays messages from Kafka
├── ai_usage.md          # AI tool usage disclosure
└── README.md            # This file
```

---

## References

- [Apache Kafka Official Documentation](https://kafka.apache.org/documentation/)
- [Bitnami Kafka Docker Image](https://hub.docker.com/r/bitnami/kafka)
- [kafka-python Library](https://kafka-python.readthedocs.io/en/master/)
- [Kafka UI (Provectus)](https://github.com/provectuslabs/kafka-ui)
- [Kafka KRaft Mode Guide](https://kafka.apache.org/documentation/#kraft)
