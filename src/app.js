const express = require('express');
const { Kafka } = require('kafkajs');
const { v4: uuidv4 } = require('uuid'); // Correct UUID import
const dotenv = require('dotenv');

dotenv.config();
const app = express();
app.use(express.json());

// In-memory store for idempotency check and query endpoint
const processedEvents = new Map();

const kafka = new Kafka({
  clientId: process.env.KAFKA_CLIENT_ID || 'user-service',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
  // Add resilience: retry connecting if Kafka is still booting up
  retry: {
    initialRetryTime: 300,
    retries: 10
  }
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: process.env.KAFKA_GROUP_ID || 'user-activity-consumer-group' });

// --- PHASE 1 & 3: PRODUCER API ---
app.post('/events/generate', async (req, res) => {
  const { userId, eventType, payload } = req.body;

  // Validation
  if (!userId || !eventType) {
    return res.status(400).json({ error: 'Missing userId or eventType' });
  }

  const userEvent = {
    eventId: uuidv4(),
    userId,
    eventType,
    timestamp: new Date().toISOString(),
    payload: payload || {}
  };

  try {
    await producer.send({
      topic: process.env.KAFKA_TOPIC || 'user-activity-events',
      messages: [{ value: JSON.stringify(userEvent) }],
    });
    console.log(`Event Published: ${userEvent.eventId}`);
    res.status(201).json({ eventId: userEvent.eventId });
  } catch (error) {
    console.error('Producer Error:', error);
    res.status(500).json({ error: 'Failed to publish event to Kafka' });
  }
});

// --- PHASE 3: QUERY API ---
app.get('/events/processed', (req, res) => {
  const events = Array.from(processedEvents.values());
  res.json(events);
});

// --- PHASE 2: CONSUMER & IDEMPOTENCY ---
const runConsumer = async () => {
  await consumer.connect();
  await consumer.subscribe({ 
    topic: process.env.KAFKA_TOPIC || 'user-activity-events', 
    fromBeginning: true 
  });

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const rawValue = message.value.toString();
        const event = JSON.parse(rawValue);
        
        // --- IDEMPOTENCY CHECK ---
        if (processedEvents.has(event.eventId)) {
          console.log(`Duplicate event detected and skipped: ${event.eventId}`);
          return;
        }

        // Processing (Logging to standard output as required)
        console.log(`[CONSUMED] ID: ${event.eventId} | User: ${event.userId} | Type: ${event.eventType}`);
        
        // Store in memory
        processedEvents.set(event.eventId, {
            eventId: event.eventId,
            userId: event.userId,
            eventType: event.eventType,
            timestamp: event.timestamp
        });

      } catch (err) {
        console.error('Consumer Processing Error:', err.message);
        // We don't throw error here to prevent the consumer from crashing (Error Handling requirement)
      }
    },
  });
};

// Start the service
const start = async () => {
  try {
    await producer.connect();
    await runConsumer();
    const port = process.env.PORT || 3000;
    app.listen(port, () => {
      console.log(`✅ Service running on port ${port}`);
    });
  } catch (err) {
    console.error('❌ Failed to start service:', err);
    process.exit(1);
  }
};

start();