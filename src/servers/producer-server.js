require('dotenv').config();
const express = require('express');
const { kafka, kafkaConfig, ensureTopicExists } = require('../config/kafka-config');

const app = express();
const PORT = process.env.PRODUCER_PORT || 3001;

const MAX_MESSAGE_SIZE_BYTES = 1000000;
const MAX_BATCH_SIZE = 100;
const RATE_LIMIT_WINDOW_MS = 60000;
const RATE_LIMIT_MAX_REQUESTS = 1000;

const requestCounts = new Map();

function rateLimiter(req, res, next) {
  const clientIp = req.ip || 'unknown';
  const now = Date.now();
  let entry = requestCounts.get(clientIp);

  if (!entry || now - entry.windowStart >= RATE_LIMIT_WINDOW_MS) {
    entry = { windowStart: now, count: 0 };
  }

  entry.count++;
  requestCounts.set(clientIp, entry);

  if (entry.count > RATE_LIMIT_MAX_REQUESTS) {
    return res.status(429).json({
      success: false,
      error: 'Too many requests. Please try again later.',
      rateLimit: {
        maxRequests: RATE_LIMIT_MAX_REQUESTS,
        windowSeconds: RATE_LIMIT_WINDOW_MS / 1000,
      },
    });
  }

  next();
}

function requestLogger(req, res, next) {
  const start = Date.now();
  console.log(`[HTTP] ${new Date().toISOString()} → ${req.method} ${req.url} from ${req.ip}`);

  res.on('finish', () => {
    const duration = Date.now() - start;
    console.log(`[HTTP] ${new Date().toISOString()} ← ${req.method} ${req.url} [${res.statusCode}] (${duration}ms)`);
  });

  next();
}

app.use(express.json({ limit: '2mb' }));
app.use(rateLimiter);
app.use(requestLogger);

let producer;
let producerReady = false;
let messageCount = 0;
let errorCount = 0;
const recentErrors = [];
const MAX_ERROR_HISTORY = 50;

async function initializeProducer() {
  console.log('\n[Boot] ========================================');
  console.log('[Boot]  Starting Kafka Producer Server (Server 1)');
  console.log('[Boot] ========================================\n');

  let retries = 0;
  const maxRetries = 5;
  const retryDelayMs = 5000;

  while (retries < maxRetries) {
    try {
      console.log(`[Init] Step 1/3: Ensuring Kafka topic exists...`);
      await ensureTopicExists(kafkaConfig.topic);

      console.log(`[Init] Step 2/3: Creating Kafka producer instance...`);
      producer = kafka.producer({
        allowAutoTopicCreation: false,
        transactionTimeout: 30000,
        idempotent: true,
        maxInFlightRequests: 1,
        acks: 'all',
        retry: {
          initialRetryTime: 300,
          retries: 10,
          multiplier: 2,
        },
      });

      producer.on('producer.connect', () => {
        console.log('[Kafka] 🔗 Producer connected to Kafka broker');
        producerReady = true;
      });

      producer.on('producer.disconnect', () => {
        console.log('[Kafka] ⚠️  Producer disconnected from Kafka broker');
        producerReady = false;
      });

      producer.on('producer.network.request_timeout', (error) => {
        console.error('[Kafka] ⏱️  Network timeout:', error.message);
        trackError('network_timeout', error.message);
      });

      console.log(`[Init] Step 3/3: Connecting producer to Kafka...`);
      await producer.connect();
      producerReady = true;

      console.log('\n[Boot] ✅ Producer initialized successfully!');
      console.log(`[Boot]     - Kafka topic: ${kafkaConfig.topic}`);
      console.log(`[Boot]     - Brokers: ${kafkaConfig.brokers.join(', ')}`);
      console.log(`[Boot]     - Mode: Idempotent (exactly-once delivery)\n`);
      return;

    } catch (error) {
      retries++;
      producerReady = false;
      console.error(`[Init] ❌ Attempt ${retries}/${maxRetries} failed: ${error.message}`);

      if (retries < maxRetries) {
        console.log(`[Init] ⏳ Retrying in ${retryDelayMs / 1000} seconds...\n`);
        await new Promise(resolve => setTimeout(resolve, retryDelayMs));
      } else {
        console.error(`\n[Init] 💥 All ${maxRetries} attempts failed. Exiting.`);
        console.error(`[Init] 💡 Make sure Kafka is running! (docker-compose up -d)\n`);
        process.exit(1);
      }
    }
  }
}

function trackError(type, message) {
  errorCount++;
  recentErrors.unshift({
    type,
    message,
    timestamp: new Date().toISOString(),
  });
  if (recentErrors.length > MAX_ERROR_HISTORY) {
    recentErrors.pop();
  }
}

function jsonSizeBytes(obj) {
  return Buffer.byteLength(typeof obj === 'string' ? obj : JSON.stringify(obj), 'utf8');
}

app.use((req, res, next) => {
  if (!producerReady && req.method !== 'GET') {
    return res.status(503).json({
      success: false,
      error: 'Producer is not ready yet. Still connecting to Kafka...',
      retryAfterMs: 3000,
    });
  }
  next();
});

app.post('/produce', async (req, res) => {
  const { message, key, partition, headers = {} } = req.body;

  if (message === undefined || message === null || message === '') {
    return res.status(400).json({
      success: false,
      error: "'message' field is required and cannot be empty",
      example: {
        message: "Your message content here",
        key: "optional-unique-key",
        headers: { optional: "metadata" }
      }
    });
  }

  const messageSize = jsonSizeBytes(message);
  if (messageSize > MAX_MESSAGE_SIZE_BYTES) {
    return res.status(413).json({
      success: false,
      error: `Message too large (${messageSize} bytes). Max allowed is ${MAX_MESSAGE_SIZE_BYTES} bytes (1MB).`,
    });
  }

  if (partition !== undefined && (typeof partition !== 'number' || partition < 0 || partition > 2)) {
    return res.status(400).json({
      success: false,
      error: "Invalid 'partition'. Must be 0, 1, or 2 (our topic has 3 partitions).",
    });
  }

  if (typeof headers !== 'object' || Array.isArray(headers)) {
    return res.status(400).json({
      success: false,
      error: "'headers' must be an object (key-value pairs, not an array).",
    });
  }

  try {
    messageCount++;
    const messageKey = key || `msg-${Date.now()}-${messageCount}`;
    const timestamp = Date.now().toString();

    const kafkaMessage = {
      key: messageKey,
      value: typeof message === 'string' ? message : JSON.stringify(message),
      timestamp,
      headers: {
        ...Object.fromEntries(
          Object.entries(headers).map(([k, v]) => [k, String(v)])
        ),
        'producer-timestamp': timestamp,
        'message-id': messageCount.toString(),
        'producer-service': 'server-1-producer',
      },
    };

    if (partition !== undefined) {
      kafkaMessage.partition = partition;
    }

    const result = await producer.send({
      topic: kafkaConfig.topic,
      messages: [kafkaMessage],
    });

    console.log(
      `[Kafka] ✉️  Sent #${messageCount} | Key: ${messageKey} ` +
      `| Partition: ${result[0].partition} | Offset: ${result[0].offset}` +
      (messageSize > 100000 ? ` [LARGE: ${messageSize}B]` : '')
    );

    return res.json({
      success: true,
      message: 'Message published to Kafka successfully!',
      data: {
        messageId: messageCount,
        key: messageKey,
        topic: kafkaConfig.topic,
        partition: result[0].partition,
        offset: result[0].offset,
        timestamp: timestamp,
        timestampHuman: new Date(Number(timestamp)).toISOString(),
        sizeBytes: messageSize,
        acksReceived: 'all',
      },
    });

  } catch (error) {
    console.error(`[Kafka] ❌ Failed to send message #${messageCount}:`, error.message);
    trackError('produce_failed', error.message);

    return res.status(500).json({
      success: false,
      error: 'Failed to publish message to Kafka',
      details: error.message,
      suggestions: [
        'Check if Kafka broker is running (docker ps)',
        'Wait 10 seconds and try again (Kafka may still be starting)',
        'Check connection: http://localhost:8080 (Kafka UI)',
      ]
    });
  }
});

app.post('/produce-batch', async (req, res) => {
  const { messages = [] } = req.body;

  if (!Array.isArray(messages)) {
    return res.status(400).json({
      success: false,
      error: "'messages' must be an array (list) of message objects.",
      example: {
        messages: [
          { message: "First", key: "msg-1" },
          { message: "Second", key: "msg-2" }
        ]
      }
    });
  }

  if (messages.length === 0) {
    return res.status(400).json({
      success: false,
      error: "'messages' array cannot be empty. Include at least one message.",
    });
  }

  if (messages.length > MAX_BATCH_SIZE) {
    return res.status(400).json({
      success: false,
      error: `Batch too large: ${messages.length} messages. Maximum allowed is ${MAX_BATCH_SIZE} per request.`,
    });
  }

  for (let i = 0; i < messages.length; i++) {
    const m = messages[i];
    if (!m.message && m.message !== 0) {
      return res.status(400).json({
        success: false,
        error: `Message at index [${i}] is missing required 'message' field.`,
      });
    }
    const sz = jsonSizeBytes(m.message);
    if (sz > MAX_MESSAGE_SIZE_BYTES) {
      return res.status(413).json({
        success: false,
        error: `Message at index [${i}] is too large (${sz} bytes). Max is ${MAX_MESSAGE_SIZE_BYTES} bytes.`,
      });
    }
  }

  try {
    const timestamp = Date.now().toString();
    let totalBytes = 0;

    const kafkaMessages = messages.map((msg, index) => {
      messageCount++;
      const msgSize = jsonSizeBytes(msg.message);
      totalBytes += msgSize;

      return {
        key: msg.key || `msg-${Date.now()}-${messageCount}`,
        value: typeof msg.message === 'string' ? msg.message : JSON.stringify(msg.message),
        timestamp,
        headers: {
          ...Object.fromEntries(
            Object.entries(msg.headers || {}).map(([k, v]) => [k, String(v)])
          ),
          'producer-timestamp': timestamp,
          'message-id': messageCount.toString(),
          'batch-index': index.toString(),
          'batch-size': messages.length.toString(),
          'producer-service': 'server-1-producer',
        },
        ...(msg.partition !== undefined ? { partition: msg.partition } : {}),
      };
    });

    const results = await producer.sendBatch({
      topicMessages: [{
        topic: kafkaConfig.topic,
        messages: kafkaMessages,
      }],
    });

    console.log(
      `[Kafka] 📦 Sent BATCH of ${messages.length} msgs | ` +
      `Total: ${messageCount} lifetime | ` +
      `Size: ${Math.round(totalBytes / 1024)}KB`
    );

    return res.json({
      success: true,
      message: `Batch of ${messages.length} messages published successfully!`,
      data: {
        count: messages.length,
        totalLifetimeMessages: messageCount,
        totalBytes,
        totalKB: Math.round(totalBytes / 1024 * 100) / 100,
        topic: kafkaConfig.topic,
        results: results[0].messages.map((m, i) => ({
          key: kafkaMessages[i].key,
          partition: m.partition,
          offset: m.offset,
          originalIndex: i,
        })),
      },
    });

  } catch (error) {
    console.error(`[Kafka] ❌ Failed to send batch:`, error.message);
    trackError('batch_failed', error.message);

    return res.status(500).json({
      success: false,
      error: 'Failed to publish batch to Kafka',
      details: error.message,
    });
  }
});

app.get('/', (req, res) => {
  res.json({
    name: 'Kafka Producer Server (Server 1)',
    status: producerReady ? 'ready' : 'initializing',
    docs: 'Visit BEGINNER_WALKTHROUGH.md for full guide!',
    endpoints: {
      'POST /produce': {
        description: 'Send a single message to Kafka',
        body: {
          message: "string|object (required) - Your message content",
          key: "string (optional) - Unique key for ordering/compaction",
          partition: "number (optional) - 0, 1, or 2",
          headers: "object (optional) - Custom metadata",
        },
        example: {
          message: "Hello Kafka from Producer!",
          key: "greeting-001",
          headers: { priority: "normal", app: "demo" }
        }
      },
      'POST /produce-batch': {
        description: `Send multiple messages at once (max ${MAX_BATCH_SIZE})`,
        body: {
          messages: [
            { message: "...", key: "..." },
            { message: "...", key: "..." }
          ]
        }
      },
      'GET /health': 'Health check & status',
      'GET /stats': 'Detailed statistics',
    }
  });
});

app.get('/stats', (req, res) => {
  res.json({
    success: true,
    data: {
      service: 'kafka-producer-server-1',
      status: producerReady ? 'connected' : 'disconnected',
      kafka: {
        topic: kafkaConfig.topic,
        brokers: kafkaConfig.brokers,
        clientId: kafkaConfig.clientId,
      },
      production: {
        totalMessagesProduced: messageCount,
        totalErrors: errorCount,
        recentErrors: recentErrors.slice(0, 10),
      },
      rateLimiter: {
        windowMs: RATE_LIMIT_WINDOW_MS,
        maxPerWindow: RATE_LIMIT_MAX_REQUESTS,
        trackedClients: requestCounts.size,
      },
      limits: {
        maxMessageBytes: MAX_MESSAGE_SIZE_BYTES,
        maxBatchSize: MAX_BATCH_SIZE,
        partitions: 3,
      },
      uptimeSeconds: Math.round(process.uptime()),
      uptimeHuman: `${Math.floor(process.uptime() / 60)}m ${Math.floor(process.uptime() % 60)}s`,
      startedAt: new Date(Date.now() - process.uptime() * 1000).toISOString(),
      timestamp: new Date().toISOString(),
    },
  });
});

app.get('/health', (req, res) => {
  const status = producerReady ? 'healthy' : 'degraded';
  const code = producerReady ? 200 : 503;

  res.status(code).json({
    success: true,
    service: 'kafka-producer',
    serverId: 'server-1',
    status: status,
    kafkaConnected: producerReady,
    kafkaTopic: kafkaConfig.topic,
    totalMessagesProduced: messageCount,
    errorsSinceStart: errorCount,
    uptimeSeconds: Math.round(process.uptime()),
    timestamp: new Date().toISOString(),
    checks: {
      producerReady,
      topicConfigured: !!kafkaConfig.topic,
      brokersConfigured: kafkaConfig.brokers.length > 0,
    }
  });
});

async function gracefulShutdown(signal) {
  console.log(`\n\n[Shutdown] ========================================`);
  console.log(`[Shutdown] Received ${signal} signal.`);
  console.log(`[Shutdown] Cleaning up...\n`);

  const shutdownTimeout = setTimeout(() => {
    console.error('[Shutdown] ⚠️  Timeout reached. Forcing exit.');
    process.exit(1);
  }, 10000);

  if (producer && producerReady) {
    try {
      console.log('[Shutdown] Disconnecting Kafka producer...');
      await producer.disconnect();
      console.log('[Shutdown] ✅ Kafka producer disconnected cleanly.');
    } catch (error) {
      console.error('[Shutdown] ❌ Error disconnecting producer:', error.message);
    }
  }

  clearTimeout(shutdownTimeout);
  console.log(`\n[Shutdown] Stats:`);
  console.log(`[Shutdown]   - Total messages produced: ${messageCount}`);
  console.log(`[Shutdown]   - Errors: ${errorCount}`);
  console.log(`[Shutdown]   - Uptime: ${Math.round(process.uptime())}s`);
  console.log(`[Shutdown] Goodbye! 👋\n`);
  process.exit(0);
}

process.on('SIGINT', () => gracefulShutdown('SIGINT (Ctrl+C)'));
process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('uncaughtException', (err) => {
  console.error('\n[FATAL] Uncaught exception:', err.message);
  trackError('uncaught_exception', err.message);
  gracefulShutdown('UNCAUGHT_EXCEPTION');
});

initializeProducer().then(() => {
  app.listen(PORT, () => {
    console.log(`\n╔════════════════════════════════════════════════════════╗`);
    console.log(`║  🟥 PRODUCER SERVER (Server 1) is NOW RUNNING!        ║`);
    console.log(`║                                                        ║`);
    console.log(`║  📡 URL:        http://localhost:${PORT}                   ║`);
    console.log(`║  📝 API Docs:   http://localhost:${PORT}/                   ║`);
    console.log(`║  ❤️  Health:     http://localhost:${PORT}/health             ║`);
    console.log(`║  📊 Stats:      http://localhost:${PORT}/stats              ║`);
    console.log(`║  📬 Kafka Topic: ${kafkaConfig.topic.padEnd(32)}║`);
    console.log(`╚════════════════════════════════════════════════════════╝\n`);
    console.log(`💡 Tips:`);
    console.log(`   - Send a message → POST http://localhost:${PORT}/produce`);
    console.log(`   - See Kafka dashboard → http://localhost:8080`);
    console.log(`   - Read the Beginner Guide → BEGINNER_WALKTHROUGH.md\n`);
  });
});
