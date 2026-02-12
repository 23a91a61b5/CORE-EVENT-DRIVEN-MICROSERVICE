# Core Event-Driven Microservice with Apache Kafka

A scalable and resilient microservice built with **Node.js/Express** that functions as both a Kafka **Producer** and **Consumer**. This project demonstrates the core principles of event-driven architecture, including asynchronous communication, message idempotency, and containerized orchestration.



## 🚀 Key Features
- **Kafka Integration**: Uses `kafkajs` for robust communication with Kafka brokers.
- **Idempotency**: Consumer logic ensures each `eventId` is processed exactly once using an in-memory Map structure.
- **Resiliency**: Producer is configured with retry logic to handle transient Kafka connection issues.
- **Health Checks**: Docker Compose is configured to ensure the application only starts after Kafka and Zookeeper are healthy.
- **RESTful API**: Endpoints for event generation and querying processed data.

---

## 🛠️ Tech Stack
- **Backend**: Node.js, Express.js
- **Messaging**: Apache Kafka, Zookeeper
- **Environment**: Docker, Docker Compose
- **Testing**: Jest, Supertest

---

## 🚦 Getting Started

### Prerequisites
- Docker Desktop installed and running.
- Git (optional, for cloning).

### 1. Setup Environment
Clone this repository and create a `.env` file (refer to `.env.example`):
```bash
KAFKA_BROKER=kafka:9092
PORT=3000
KAFKA_TOPIC=user-activity-events