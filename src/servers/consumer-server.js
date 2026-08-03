require('dotenv').config();
const express = require('express');
const { kafka, kafkaConfig, ensureTopicExists } = require('../config/kafka-config');

const app = express();
const PORT = process.env.CONSUMER_PORT || 3002;

const MAX_HISTORY = 500;
const MAX_PAGE_SIZE = 100;
const MAX_ERROR_HISTORY = 100;

const consumedMessages = [];
const processedOffsets = new Map();
const recentErrors = [];

const stats = {
  totalConsumed: 0,
  totalBytesProcessed: 0,
  byPartition: {},
  byType: {},
  byKey: {},
  keysProcessed: 0,
  jsonMessages: 0,
  textMessages: 0,
  lastMessageAt: null,
  firstMessageAt: null,
  lastHeartbeatAt: null,
  connectedAt: null,
  errors: 0,
  retries: 0,
  rebalances: 0,
  batchesProcessed: 0,
  assignedPartitions: [],
};

let consumer;
let consumerReady = false;
let consumerGroupJoined = false;

function requestLogger(req, res, next) {
  const start = Date.now();
  console.log(`[HTTP] ${new Date().toISOString()} → ${req.method} ${req.url}`);
  res.on('finish', () => {
    console.log(`[HTTP] ${new Date().toISOString()} ← ${req.method} ${req.url} [${res.statusCode}] (${Date.now() - start}ms)`);
  });
  next();
}

app.use(express.json({ limit: '1mb' }));
app.use(requestLogger);

function trackError(type, message, details = {}) {
  stats.errors++;
  recentErrors.unshift({
    type,
    message,
    details,
    timestamp: new Date().toISOString(),
  });
  if (recentErrors.length > MAX_ERROR_HISTORY) {
    recentErrors.pop();
  }
}

async function initializeConsumer() {
  console.log('\n[Boot] ========================================');
  console.log('[Boot]  Starting Kafka Consumer Server (Server 2)');
  console.log('[Boot] ========================================\n');

  let retries = 0;
  const maxRetries = 5;
  const retryDelayMs = 5000;

  while (retries < maxRetries) {
    try {
      console.log(`[Init] Step 1/4: Ensuring Kafka topic exists...`);
      await ensureTopicExists(kafkaConfig.topic);

      console.log(`[Init] Step 2/4: Creating consumer instance (Group: ${kafkaConfig.groupId})...`);
      consumer = kafka.consumer({
        groupId: kafkaConfig.groupId,
        sessionTimeout: 45000,
        heartbeatInterval: 3000,
        maxBytesPerPartition: 1048576,
        minBytes: 1,
        maxWaitTimeInMs: 500,
        readUncommitted: false,
        autoCommitThreshold: 100,
        autoCommitInterval: 5000,
        retry: {
          initialRetryTime: 300,
          retries: 10,
          multiplier: 2,
        },
      });

      consumer.on('consumer.heartbeat', () => {
        stats.lastHeartbeatAt = new Date().toISOString();
      });

      consumer.on('consumer.connect', () => {
        console.log('[Kafka] 🔗 Consumer connected to Kafka broker');
        consumerReady = true;
        stats.connectedAt = new Date().toISOString();
      });

      consumer.on('consumer.disconnect', () => {
        console.log('[Kafka] ⚠️  Consumer disconnected from Kafka broker');
        consumerReady = false;
        consumerGroupJoined = false;
      });

      consumer.on('consumer.crash', (payload) => {
        const err = payload.error || {};
        console.error('[Kafka] 💥 Consumer crashed:', err.message || 'Unknown error');
        trackError('consumer_crash', err.message || 'Consumer crashed', { groupId: kafkaConfig.groupId });
        consumerGroupJoined = false;
      });

      consumer.on('consumer.group_join', (payload) => {
        console.log('[Kafka] 👥 Joined consumer group! Member ID:', payload.memberId);
        consumerGroupJoined = true;
        stats.assignedPartitions = payload.memberAssignment || payload.partitions || [];
        stats.rebalances++;
        console.log(`[Kafka] 📋 Assigned partitions: ${stats.assignedPartitions.join(', ') || 'pending'}`);
      });

      consumer.on('consumer.commit_offsets', (payload) => {
        const count = Object.keys(payload?.topics || {}).reduce((sum, t) => {
          return sum + Object.keys(payload.topics[t]).length;
        }, 0);
        if (count > 0) {
          console.log(`[Kafka] 💾 Auto-committed offsets for ${count} partition(s)`);
        }
      });

      consumer.on('consumer.fetch', (payload) => {
        if (payload?.batches?.length > 0) {
          stats.batchesProcessed++;
        }
      });

      stats.retries = retries;

      console.log(`[Init] Step 3/4: Connecting consumer to Kafka...`);
      await consumer.connect();
      consumerReady = true;

      console.log(`[Init] Step 4/4: Subscribing to topic "${kafkaConfig.topic}"...`);
      await consumer.subscribe({
        topic: kafkaConfig.topic,
        fromBeginning: false,
      });

      console.log('[Kafka] 📬 Subscribed! Will receive NEW messages published from now on.');
      console.log('         (Change fromBeginning: true in code to read OLD messages too)\n');

      await consumer.run({
        autoCommit: true,
        autoCommitInterval: 5000,
        autoCommitThreshold: 50,
        eachBatchAutoResolve: true,
        eachMessage: processKafkaMessage,
      });

      console.log('\n[Boot] ✅ Consumer initialized successfully!');
      console.log(`[Boot]     - Topic:       ${kafkaConfig.topic}`);
      console.log(`[Boot]     - Group ID:    ${kafkaConfig.groupId}`);
      console.log(`[Boot]     - Brokers:     ${kafkaConfig.brokers.join(', ')}`);
      console.log(`[Boot]     - Mode:        Auto-commit (5s / 50 msgs)`);
      console.log(`[Boot]     - History:     Last ${MAX_HISTORY} messages stored in memory\n`);
      return;

    } catch (error) {
      retries++;
      consumerReady = false;
      console.error(`[Init] ❌ Attempt ${retries}/${maxRetries} failed: ${error.message}`);

      if (retries < maxRetries) {
        stats.retries = retries;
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

async function processKafkaMessage({ topic, partition, message }) {
  const startTime = process.hrtime.bigint();

  try {
    const now = new Date();
    const timestamp = now.toISOString();

    const offsetKey = `${topic}-${partition}-${message.offset}`;
    if (processedOffsets.has(offsetKey)) {
      console.log(`[Dedup] Skipping duplicate offset: ${offsetKey}`);
      return;
    }
    processedOffsets.set(offsetKey, true);
    if (processedOffsets.size > MAX_HISTORY * 3) {
      const keysToDelete = [...processedOffsets.keys()].slice(0, MAX_HISTORY);
      keysToDelete.forEach(k => processedOffsets.delete(k));
    }

    const valueRaw = message.value ? message.value.toString() : null;
    const key = message.key ? message.key.toString() : null;
    const byteSize = message.value ? message.value.length : 0;

    let value;
    let wasJson = false;
    try {
      if (valueRaw) {
        value = JSON.parse(valueRaw);
        wasJson = true;
        stats.jsonMessages++;
      }
    } catch {
      value = valueRaw;
      stats.textMessages++;
    }

    const headers = {};
    if (message.headers) {
      for (const [hKey, hValue] of Object.entries(message.headers)) {
        headers[hKey] = hValue ? hValue.toString() : null;
      }
    }

    const messageType = headers['type'] || headers['eventType'] || (wasJson ? (value?.event || value?.type || 'json') : 'text');
    stats.byType[messageType] = (stats.byType[messageType] || 0) + 1;

    if (key) {
      stats.keysProcessed++;
      stats.byKey[key] = (stats.byKey[key] || 0) + 1;
    }

    const kafkaTimestamp = message.timestamp ? Number(message.timestamp) : null;
    const lagMs = kafkaTimestamp ? Date.now() - kafkaTimestamp : null;

    const consumedMessage = {
      id: stats.totalConsumed + 1,
      key,
      value,
      rawValue: (typeof value === 'string' && value.length > 5000) ? value.substring(0, 5000) + '... [TRUNCATED]' : value,
      isJson: wasJson,
      type: messageType,
      topic,
      partition: Number(partition),
      offset: message.offset,
      sizeBytes: byteSize,
      timestampConsumed: timestamp,
      timestampProduced: kafkaTimestamp ? new Date(kafkaTimestamp).toISOString() : null,
      lag: lagMs !== null ? {
        ms: lagMs,
        seconds: Math.round(lagMs / 1000 * 10) / 10,
      } : null,
      headers,
      processingMs: 0,
    };

    const endTime = process.hrtime.bigint();
    consumedMessage.processingMs = Math.round(Number(endTime - startTime) / 1e6);

    consumedMessages.unshift(consumedMessage);
    while (consumedMessages.length > MAX_HISTORY) {
      consumedMessages.pop();
    }

    stats.totalConsumed++;
    stats.totalBytesProcessed += byteSize;
    stats.byPartition[partition] = (stats.byPartition[partition] || 0) + 1;
    stats.lastMessageAt = timestamp;
    if (!stats.firstMessageAt) stats.firstMessageAt = timestamp;

    const lagInfo = lagMs !== null ? ` | Lag: ${lagMs < 1000 ? lagMs + 'ms' : (lagMs / 1000).toFixed(1) + 's'}` : '';
    const sizeInfo = byteSize > 500000 ? ` [LARGE: ${Math.round(byteSize / 1024)}KB]` : '';
    const contentPreview = (value !== null && value !== undefined)
      ? (typeof value === 'object'
          ? ` {${Object.keys(value).slice(0, 3).join(',')}${Object.keys(value).length > 3 ? '...' : ''}}`
          : ` "${String(value).substring(0, 60)}${String(value).length > 60 ? '...' : ''}"`)
      : '';

    console.log(
      `[Kafka] 📨 #${stats.totalConsumed} | P=${partition} O=${String(message.offset).padStart(4)} ` +
      `| Key: ${key || '(none)'}` +
      lagInfo +
      sizeInfo +
      contentPreview
    );

  } catch (error) {
    console.error('[Kafka] ❌ Error processing message:', error.message);
    trackError('message_processing', error.message, {
      topic,
      partition,
      offset: message?.offset,
    });
  }
}

app.get('/', (req, res) => {
  res.json({
    name: 'Kafka Consumer Server (Server 2)',
    status: consumerReady ? (consumerGroupJoined ? 'ready' : 'initializing') : 'disconnected',
    docs: 'Visit BEGINNER_WALKTHROUGH.md for full guide!',
    endpoints: {
      'GET /messages': {
        description: `Browse consumed messages (last ${MAX_HISTORY} in memory)`,
        params: {
          limit: `number (default 50, max ${MAX_PAGE_SIZE})`,
          offset: 'number (paginate: starting index)',
          partition: 'number (0, 1, or 2 - filter by partition)',
          type: 'string (filter by message type/event)',
          search: 'string (search in message content)',
          key: 'string (filter by message key)',
          format: "'json' (default) or 'pretty'"
        },
        examples: [
          '/messages?limit=20',
          '/messages?partition=0&limit=10',
          '/messages?search=order&limit=50',
          '/messages?type=security&limit=5'
        ]
      },
      'GET /messages/:id': 'Get a specific message by its sequential ID (#1, #2, etc.)',
      'GET /messages/by-offset/:partition/:offset': 'Find message by Kafka partition+offset',
      'GET /stats': 'Detailed consumer statistics',
      'GET /health': 'Health check & liveness probe',
      'GET /export': 'Export messages as JSON (last 100)',
      'GET /partitions': 'Partition distribution info',
    }
  });
});

app.get('/messages', (req, res) => {
  let limit = Math.min(parseInt(req.query.limit) || 50, MAX_PAGE_SIZE);
  let offset = parseInt(req.query.offset) || 0;
  const partitionFilter = req.query.partition !== undefined ? Number(req.query.partition) : null;
  const typeFilter = req.query.type ? String(req.query.type).toLowerCase() : null;
  const keyFilter = req.query.key ? String(req.query.key) : null;
  const searchFilter = req.query.search ? String(req.query.search).toLowerCase() : null;
  const format = req.query.format ? String(req.query.format).toLowerCase() : 'json';

  let results = consumedMessages;

  if (partitionFilter !== null && !isNaN(partitionFilter)) {
    results = results.filter(m => m.partition === partitionFilter);
  }
  if (typeFilter) {
    results = results.filter(m => m.type && String(m.type).toLowerCase().includes(typeFilter));
  }
  if (keyFilter) {
    results = results.filter(m => m.key && m.key.includes(keyFilter));
  }
  if (searchFilter) {
    results = results.filter(m => {
      const haystackParts = [];
      if (m.rawValue) haystackParts.push(String(m.rawValue).toLowerCase());
      if (m.key) haystackParts.push(m.key.toLowerCase());
      if (m.type) haystackParts.push(m.type.toLowerCase());
      if (m.headers) {
        for (const v of Object.values(m.headers)) {
          if (v) haystackParts.push(String(v).toLowerCase());
        }
      }
      return haystackParts.join(' | ').includes(searchFilter);
    });
  }

  const totalFiltered = results.length;
  results = results.slice(offset, offset + limit);

  const responseData = {
    pagination: {
      limit,
      offset,
      returned: results.length,
      totalFiltered,
      totalInHistory: consumedMessages.length,
      lifetimeTotal: stats.totalConsumed,
      hasMore: (offset + limit) < totalFiltered,
      nextOffset: (offset + limit) < totalFiltered ? offset + limit : null,
    },
    filters: {
      partition: partitionFilter,
      type: typeFilter,
      key: keyFilter,
      search: searchFilter,
    },
    messages: results,
  };

  if (format === 'pretty' || req.accepts('text/html')) {
    let html = `<!DOCTYPE html><html><head><title>Messages</title>
<style>body{font-family:Segoe UI,Arial;background:#f4f6f8;padding:20px;margin:0}
h1{color:#1a73e8}.card{background:#fff;border-radius:8px;padding:15px;margin:10px 0;box-shadow:0 2px 4px rgba(0,0,0,.08)}
.meta{color:#666;font-size:12px;margin-bottom:8px}.content{font-family:Consolas,monospace;background:#f8f9fa;padding:10px;border-radius:4px;overflow-x:auto}
.tag{display:inline-block;padding:2px 8px;border-radius:12px;font-size:11px;margin-right:4px}
.json{background:#e8f0fe;color:#1a73e8}.text{background:#e6f4ea;color:#137333}
.part0{background:#fce8e6;color:#c5221f}.part1{background:#fef7e0;color:#b06000}.part2{background:#e8f0fe;color:#1967d2}
</style></head><body>
<h1>📬 Consumed Messages</h1>
<div class="card"><strong>${results.length}</strong> of <strong>${totalFiltered}</strong> filtered messages (Lifetime total: <strong>${stats.totalConsumed}</strong>) |
Showing ${offset + 1} - ${offset + results.length}</div>`;
    for (const m of results) {
      const partitionClass = 'part' + m.partition;
      const contentType = m.isJson ? 'json' : 'text';
      const content = typeof m.value === 'object' ? JSON.stringify(m.value, null, 2) : String(m.value || '(null)');
      html += `<div class="card">
        <div class="meta">
          <span class="tag ${partitionClass}">P=${m.partition}</span>
          <span class="tag ${contentType}">${m.isJson ? 'JSON' : 'TEXT'}</span>
          <span class="tag" style="background:#f1f3f4">#${m.id}</span>
          <span class="tag" style="background:#f1f3f4">Key: ${m.key || '(none)'}</span>
          <span class="tag" style="background:#f1f3f4">Offset: ${m.offset}</span>
          ${m.lag ? `<span class="tag" style="background:#fff8e1;color:#8a6d00">Lag: ${m.lag.seconds}s</span>` : ''}
          <span style="margin-left:8px">${m.timestampConsumed}</span>
        </div>
        <div class="content">${content.replace(/</g, '&lt;').replace(/\n/g, '<br>')}</div>
      </div>`;
    }
    html += '</body></html>';
    res.type('html').send(html);
  } else {
    res.json({
      success: true,
      data: responseData,
    });
  }
});

app.get('/messages/by-offset/:partition/:offset', (req, res) => {
  const partition = Number(req.params.partition);
  const offset = String(req.params.offset);

  const message = consumedMessages.find(m => m.partition === partition && m.offset === offset);

  if (!message) {
    return res.status(404).json({
      success: false,
      error: `No message found at partition=${partition}, offset=${offset} in recent history.`,
    });
  }

  res.json({ success: true, data: message });
});

app.get('/messages/:id', (req, res) => {
  const id = parseInt(req.params.id);

  if (isNaN(id) || id < 1) {
    return res.status(400).json({
      success: false,
      error: 'Invalid message ID. Must be a positive integer (1, 2, 3...).',
    });
  }

  const message = consumedMessages.find(m => m.id === id);

  if (!message) {
    return res.status(404).json({
      success: false,
      error: `Message #${id} not found. Stored history has IDs: 1-${consumedMessages.length ? consumedMessages[0].id : 0} (lifetime total: ${stats.totalConsumed})`,
      hint: consumedMessages.length
        ? `Available IDs in memory: ${consumedMessages[consumedMessages.length - 1].id} to ${consumedMessages[0].id}`
        : 'No messages consumed yet. Send some messages first!'
    });
  }

  res.json({
    success: true,
    data: message,
  });
});

app.get('/partitions', (req, res) => {
  const partitionInfo = [];
  for (let p = 0; p < 3; p++) {
    const msgs = consumedMessages.filter(m => m.partition === p);
    partitionInfo.push({
      partition: p,
      count: stats.byPartition[p] || 0,
      countInHistory: msgs.length,
      latestOffset: msgs.length ? msgs[0].offset : null,
      oldestOffset: msgs.length ? msgs[msgs.length - 1].offset : null,
      assigned: stats.assignedPartitions.includes(p.toString()) || stats.assignedPartitions.includes(p),
    });
  }

  res.json({
    success: true,
    data: {
      totalPartitions: 3,
      assignedPartitions: stats.assignedPartitions,
      partitions: partitionInfo,
    }
  });
});

app.get('/export', (req, res) => {
  const limit = Math.min(parseInt(req.query.limit) || 100, MAX_HISTORY);
  const exportData = {
    exportedAt: new Date().toISOString(),
    lifetimeTotal: stats.totalConsumed,
    exportedCount: Math.min(consumedMessages.length, limit),
    messages: consumedMessages.slice(0, limit),
    statsSnapshot: {
      ...stats,
      byKey: Object.fromEntries(Object.entries(stats.byKey).slice(0, 50)),
    },
  };

  const filename = `kafka-messages-${new Date().toISOString().replace(/[:.]/g, '-')}.json`;
  res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
  res.setHeader('Content-Type', 'application/json');
  res.send(JSON.stringify(exportData, null, 2));
});

app.get('/stats', (req, res) => {
  const totalMB = Math.round(stats.totalBytesProcessed / 1024 / 1024 * 100) / 100;
  const avgMsgSize = stats.totalConsumed > 0 ? Math.round(stats.totalBytesProcessed / stats.totalConsumed) : 0;
  const uptimeS = process.uptime();
  const msgsPerMin = uptimeS > 60 ? Math.round(stats.totalConsumed / uptimeS * 60 * 10) / 10 : stats.totalConsumed;

  res.json({
    success: true,
    data: {
      service: 'kafka-consumer-server-2',
      status: {
        kafkaConnected: consumerReady,
        groupJoined: consumerGroupJoined,
      },
      kafka: {
        topic: kafkaConfig.topic,
        groupId: kafkaConfig.groupId,
        brokers: kafkaConfig.brokers,
        assignedPartitions: stats.assignedPartitions,
      },
      consumption: {
        totalMessages: stats.totalConsumed,
        totalMBProcessed: totalMB,
        totalBytes: stats.totalBytesProcessed,
        averageMessageSizeBytes: avgMsgSize,
        messagesPerMinute: msgsPerMin,
        jsonMessages: stats.jsonMessages,
        textMessages: stats.textMessages,
        totalErrors: stats.errors,
        retriesOnStartup: stats.retries,
        groupRebalances: stats.rebalances,
        batchesProcessed: stats.batchesProcessed,
        keysProcessed: stats.keysProcessed,
      },
      byPartition: Object.entries(stats.byPartition).map(([p, count]) => ({
        partition: Number(p),
        count,
        percentage: stats.totalConsumed > 0 ? Math.round(count / stats.totalConsumed * 100) + '%' : '0%',
      })).sort((a, b) => a.partition - b.partition),
      byType: Object.fromEntries(
        Object.entries(stats.byType).sort((a, b) => b[1] - a[1]).slice(0, 20)
      ),
      topKeys: Object.fromEntries(
        Object.entries(stats.byKey).sort((a, b) => b[1] - a[1]).slice(0, 20)
      ),
      timestamps: {
        connectedAt: stats.connectedAt,
        firstMessageAt: stats.firstMessageAt,
        lastMessageAt: stats.lastMessageAt,
        lastHeartbeatAt: stats.lastHeartbeatAt,
      },
      historyInfo: {
        bufferSize: MAX_HISTORY,
        stored: consumedMessages.length,
        recentErrors: recentErrors.slice(0, 10),
      },
      uptime: {
        seconds: Math.round(uptimeS),
        human: `${Math.floor(uptimeS / 86400)}d ${Math.floor((uptimeS % 86400) / 3600)}h ${Math.floor((uptimeS % 3600) / 60)}m ${Math.floor(uptimeS % 60)}s`,
      },
      server: {
        memoryMB: Math.round(process.memoryUsage().heapUsed / 1024 / 1024),
        memoryTotalMB: Math.round(process.memoryUsage().heapTotal / 1024 / 1024),
        pid: process.pid,
        nodeVersion: process.version,
        platform: process.platform,
      }
    },
  });
});

app.get('/health', (req, res) => {
  const fullyReady = consumerReady && consumerGroupJoined;
  const status = fullyReady ? 'healthy' : (consumerReady ? 'degraded' : 'unhealthy');
  const code = fullyReady ? 200 : (consumerReady ? 503 : 503);

  res.status(code).json({
    success: true,
    service: 'kafka-consumer',
    serverId: 'server-2',
    status,
    checks: {
      kafkaConnected: consumerReady,
      consumerGroupActive: consumerGroupJoined,
      topicConfigured: !!kafkaConfig.topic,
      brokersConfigured: kafkaConfig.brokers.length > 0,
    },
    kafka: {
      topic: kafkaConfig.topic,
      groupId: kafkaConfig.groupId,
      assignedPartitions: stats.assignedPartitions,
    },
    consumption: {
      totalMessages: stats.totalConsumed,
      errors: stats.errors,
      lastMessageAt: stats.lastMessageAt,
    },
    uptimeSeconds: Math.round(process.uptime()),
    timestamp: new Date().toISOString(),
  });
});

async function gracefulShutdown(signal) {
  console.log(`\n\n[Shutdown] ========================================`);
  console.log(`[Shutdown] Received ${signal} signal.`);
  console.log(`[Shutdown] Cleaning up...\n`);

  const shutdownTimeout = setTimeout(() => {
    console.error('[Shutdown] ⚠️  Timeout reached. Forcing exit.');
    process.exit(1);
  }, 15000);

  if (consumer && consumerReady) {
    try {
      console.log('[Shutdown] Stopping consumer and committing final offsets...');
      await consumer.disconnect();
      console.log('[Shutdown] ✅ Kafka consumer disconnected cleanly. Offsets committed.');
    } catch (error) {
      console.error('[Shutdown] ❌ Error disconnecting consumer:', error.message);
    }
  }

  clearTimeout(shutdownTimeout);

  const totalMB = Math.round(stats.totalBytesProcessed / 1024 / 1024 * 10) / 10;
  console.log(`\n[Shutdown] ╔════════════════════════════════════════════════╗`);
  console.log(`[Shutdown] ║           SESSION STATISTICS                   ║`);
  console.log(`[Shutdown] ╠════════════════════════════════════════════════╣`);
  console.log(`[Shutdown] ║  Messages consumed:  ${String(stats.totalConsumed).padEnd(28)}║`);
  console.log(`[Shutdown] ║  Data processed:     ${String(totalMB + ' MB').padEnd(28)}║`);
  console.log(`[Shutdown] ║  Errors:             ${String(stats.errors).padEnd(28)}║`);
  console.log(`[Shutdown] ║  Group rebalances:   ${String(stats.rebalances).padEnd(28)}║`);
  const parts = Object.entries(stats.byPartition).sort((a, b) => Number(a[0]) - Number(b[0]));
  for (const [p, c] of parts) {
    console.log(`[Shutdown] ║  Partition ${p}:          ${String(c).padEnd(28)}║`);
  }
  console.log(`[Shutdown] ║  Uptime:             ${String(Math.round(process.uptime()) + 's').padEnd(28)}║`);
  console.log(`[Shutdown] ╚════════════════════════════════════════════════╝`);
  console.log(`[Shutdown] Goodbye! 👋\n`);
  process.exit(0);
}

process.on('SIGINT', () => gracefulShutdown('SIGINT (Ctrl+C)'));
process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('uncaughtException', (err) => {
  console.error('\n[FATAL] Uncaught exception:', err.message, err.stack);
  trackError('uncaught_exception', err.message, { stack: err.stack?.substring(0, 500) });
  gracefulShutdown('UNCAUGHT_EXCEPTION');
});

initializeConsumer().then(() => {
  app.listen(PORT, () => {
    console.log(`\n╔════════════════════════════════════════════════════════╗`);
    console.log(`║  🟩 CONSUMER SERVER (Server 2) is NOW RUNNING!        ║`);
    console.log(`║                                                        ║`);
    console.log(`║  📡 URL:        http://localhost:${PORT}                   ║`);
    console.log(`║  📝 API Docs:   http://localhost:${PORT}/                   ║`);
    console.log(`║  📬 Messages:   http://localhost:${PORT}/messages           ║`);
    console.log(`║  📊 Stats:      http://localhost:${PORT}/stats              ║`);
    console.log(`║  ❤️  Health:     http://localhost:${PORT}/health             ║`);
    console.log(`║  📦 Export:     http://localhost:${PORT}/export             ║`);
    console.log(`║                                                        ║`);
    console.log(`║  📬 Topic: ${kafkaConfig.topic.padEnd(41)}║`);
    console.log(`║  👥 Group: ${kafkaConfig.groupId.padEnd(41)}║`);
    console.log(`╚════════════════════════════════════════════════════════╝\n`);
    console.log(`💡 Tips:`);
    console.log(`   - View messages as HTML → http://localhost:${PORT}/messages?format=pretty`);
    console.log(`   - View partition breakdown → http://localhost:${PORT}/partitions`);
    console.log(`   - See live Kafka dashboard → http://localhost:8080`);
    console.log(`   - Read the Beginner Guide → BEGINNER_WALKTHROUGH.md\n`);
  });
});
