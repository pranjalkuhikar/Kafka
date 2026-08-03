# Kafka Message Queue - Node.js Implementation

> Best viewed in a dark editor/theme for easier reading and cleaner markdown preview.
>
> Recommended: VS Code Dark+ or any dark-mode theme.
>
> A complete Kafka message queue implementation with **two Node.js servers**:

- **Producer Server** (Port 3001) - REST API to publish messages to Kafka
- **Consumer Server** (Port 3002) - Consumes messages from Kafka and provides API to view them

## Architecture

```
┌─────────────────┐     Produce      ┌───────────────┐     Consume     ┌─────────────────┐
│  Producer API   │ ───────────────▶ │  Kafka Broker  │ ──────────────▶ │  Consumer API   │
│  (Server 1)     │                  │  (Zookeeper)   │                  │  (Server 2)     │
│  Port: 3001     │                  │  Port: 9092    │                  │  Port: 3002     │
└─────────────────┘                  └───────────────┘                  └─────────────────┘
         │                                                                   │
         ▼                                                                   ▼
   REST Endpoints:                                                     REST Endpoints:
   - POST /produce                                                    - GET /messages
   - POST /produce-batch                                              - GET /messages/:id
   - GET /health                                                      - GET /stats
                                                                       - GET /health
```

## Prerequisites

- Node.js 16+
- Docker & Docker Compose (for running Kafka)
- OR a running Kafka instance

## Quick Start

### 1. Install Dependencies

```bash
npm install
```

### 2. Start Kafka Stack (using Docker)

```bash
docker-compose up -d
```

This starts:

- **Zookeeper** on port 2181
- **Kafka Broker** on port 9092
- **Kafka UI** on port 8080 (http://localhost:8080)

Wait ~30 seconds for Kafka to fully initialize.

### 3. Start the Producer Server (Terminal 1)

```bash
npm run producer
```

Producer runs at http://localhost:3001

### 4. Start the Consumer Server (Terminal 2)

```bash
npm run consumer
```

Consumer runs at http://localhost:3002

---

## API Documentation

### Producer Server (http://localhost:3001)

#### Send Single Message

```bash
POST /produce
Content-Type: application/json

{
  "message": "Hello Kafka!",
  "key": "optional-key-123",
  "partition": 0,
  "headers": {
    "type": "notification",
    "priority": "high"
  }
}
```

**Response:**

```json
{
  "success": true,
  "data": {
    "messageId": 1,
    "key": "optional-key-123",
    "topic": "message-queue-topic",
    "partition": 0,
    "offset": "0",
    "timestamp": "1234567890000"
  }
}
```

#### Send Batch of Messages

```bash
POST /produce-batch
Content-Type: application/json

{
  "messages": [
    { "message": "First message", "key": "msg-1" },
    { "message": { "user": "john", "action": "login" }, "key": "msg-2" },
    { "message": "Third message" }
  ]
}
```

#### Health Check

```bash
GET /health
```

---

### Consumer Server (http://localhost:3002)

#### Get Recent Consumed Messages

```bash
GET /messages?limit=20
```

#### Get Specific Message by ID

```bash
GET /messages/5
```

#### Get Consumer Statistics

```bash
GET /stats
```

**Response:**

```json
{
  "success": true,
  "data": {
    "totalConsumed": 42,
    "byPartition": { "0": 15, "1": 14, "2": 13 },
    "lastMessageAt": "2024-01-15T10:30:00.000Z",
    "errors": 0,
    "topic": "message-queue-topic",
    "groupId": "message-queue-consumer-group",
    "messagesInHistory": 42
  }
}
```

#### Health Check

```bash
GET /health
```

---

## Testing with Example Script

### Example: Produce Test Messages

Run these curl commands in a new terminal:

```bash
# Send a simple text message
curl -X POST http://localhost:3001/produce ^
  -H "Content-Type: application/json" ^
  -d "{\"message\": \"Hello from Producer!\", \"key\": \"test-msg-1\"}"

# Send a JSON object
curl -X POST http://localhost:3001/produce ^
  -H "Content-Type: application/json" ^
  -d "{\"message\": {\"event\": \"user_signup\", \"email\": \"user@example.com\", \"userId\": \"usr_123\"}, \"key\": \"event-signup\", \"headers\": {\"eventType\": \"signup\"}}"

# Send a batch of messages
curl -X POST http://localhost:3001/produce-batch ^
  -H "Content-Type: application/json" ^
  -d "{\"messages\": [{\"message\": \"Batch msg 1\", \"key\": \"b1\"}, {\"message\": \"Batch msg 2\", \"key\": \"b2\"}, {\"message\": \"Batch msg 3\", \"key\": \"b3\"}]}"

# View consumed messages
curl http://localhost:3002/messages

# View consumer stats
curl http://localhost:3002/stats
```

---

## Project Structure

```
Kafka/
├── producer-server.js    # Server 1 - Producer API (Port 3001)
├── consumer-server.js    # Server 2 - Consumer API (Port 3002)
├── kafka-config.js       # Shared Kafka configuration & utilities
├── docker-compose.yml    # Kafka + Zookeeper + Kafka UI stack
├── package.json          # Dependencies & scripts
├── .env                  # Environment variables
└── .gitignore
```

---

## Configuration (.env)

| Variable          | Default                        | Description                            |
| ----------------- | ------------------------------ | -------------------------------------- |
| `KAFKA_BROKERS`   | `localhost:9092`               | Comma-separated Kafka broker addresses |
| `KAFKA_CLIENT_ID` | `kafka-message-queue`          | Client identifier for Kafka            |
| `KAFKA_TOPIC`     | `message-queue-topic`          | Kafka topic for messages               |
| `KAFKA_GROUP_ID`  | `message-queue-consumer-group` | Consumer group ID                      |
| `PRODUCER_PORT`   | `3001`                         | Producer server port                   |
| `CONSUMER_PORT`   | `3002`                         | Consumer server port                   |

---

## Key Features

### Producer Features

- Idempotent producer (exactly-once semantics)
- Single message and batch message support
- Custom keys, partitions, and headers
- Automatic topic creation with 3 partitions
- Message metadata tracking (partition, offset, timestamp)
- Graceful shutdown handling

### Consumer Features

- Consumer group coordination (scalable consumers)
- Auto-commit offsets every 5 seconds
- Message history buffer (last 100 messages)
- Partition-level statistics
- Automatic JSON parsing with fallback to raw string
- Comprehensive metadata capture (headers, timestamps, offsets)
- Crash recovery and error tracking

---

## Scaling the Consumer Group

To add more consumers (for parallel processing across partitions):

1. Copy `consumer-server.js` to create additional instances
2. Run them on different ports (update `CONSUMER_PORT` or pass `PORT` env variable)
3. Use the **same** `KAFKA_GROUP_ID` - Kafka will automatically distribute partitions across consumers
4. Kafka topic has 3 partitions → can scale up to 3 consumers in the group

Example:

```bash
# Terminal 1 - Consumer 1
SET CONSUMER_PORT=3002 && npm run consumer

# Terminal 2 - Consumer 2
SET CONSUMER_PORT=3003 && npm run consumer
```

---

## Kafka UI

Access the web-based Kafka UI at: **http://localhost:8080**

Features:

- View topics and partitions
- Browse messages
- Monitor consumer groups and offsets
- Cluster health and metrics

---

## Stopping the Stack

```bash
# Stop Node.js servers (Ctrl+C in each terminal)

# Stop Kafka stack
docker-compose down

# Stop and remove data volumes
docker-compose down -v
```

---

## Troubleshooting

### "Connection refused" to Kafka

- Ensure Docker containers are running: `docker ps`
- Wait 30 seconds after starting Docker Compose
- Verify Kafka broker logs: `docker logs kafka-broker`

### Consumer not receiving messages

- Check producer is sending successfully (check logs)
- Verify consumer group: Kafka UI → Consumers → `message-queue-consumer-group`
- Try restarting consumer

### Topic not created

- Both servers auto-create the topic on startup
- Or create manually via Kafka UI at http://localhost:8080
