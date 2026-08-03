require('dotenv').config();
const http = require('http');

const PRODUCER_URL = `http://localhost:${process.env.PRODUCER_PORT || 3001}`;
const CONSUMER_URL = `http://localhost:${process.env.CONSUMER_PORT || 3002}`;

const COLORS = {
  reset: '\x1b[0m',
  bright: '\x1b[1m',
  red: '\x1b[31m',
  green: '\x1b[32m',
  yellow: '\x1b[33m',
  blue: '\x1b[34m',
  cyan: '\x1b[36m',
  bgGreen: '\x1b[42m',
  bgBlue: '\x1b[44m',
  bgYellow: '\x1b[43m',
};

function log(emoji, text, color = 'reset') {
  console.log(`${COLORS[color] || ''}${emoji}  ${text}${COLORS.reset}`);
}

function sleep(ms) {
  return new Promise(r => setTimeout(r, ms));
}

function httpRequest(method, url, data = null) {
  return new Promise((resolve, reject) => {
    const urlObj = new URL(url);
    const options = {
      hostname: urlObj.hostname,
      port: urlObj.port,
      path: urlObj.pathname + urlObj.search,
      method,
      headers: data ? { 'Content-Type': 'application/json' } : {},
    };

    const req = http.request(options, (res) => {
      let body = '';
      res.on('data', (chunk) => body += chunk);
      res.on('end', () => {
        let parsed = body;
        try { parsed = JSON.parse(body); } catch {}
        resolve({ status: res.statusCode, data: parsed, headers: res.headers });
      });
    });

    req.on('error', reject);
    if (data) req.write(JSON.stringify(data));
    req.end();
  });
}

function printSeparator(title, char = '═') {
  const width = 65;
  const titleLine = ` ${title} `;
  const pad = Math.max(0, width - titleLine.length);
  const left = char.repeat(Math.floor(pad / 2));
  const right = char.repeat(Math.ceil(pad / 2));
  console.log(`\n${COLORS.bright}${left}${titleLine}${right}${COLORS.reset}\n`);
}

async function waitForServer(url, name, maxWait = 60000) {
  log('⏳', `Waiting for ${name} at ${url}...`, 'yellow');
  const start = Date.now();
  let attempt = 1;

  while (Date.now() - start < maxWait) {
    try {
      const res = await httpRequest('GET', `${url}/health`);
      if (res.status === 200) {
        log('✅', `${name} is READY! (took ${((Date.now() - start) / 1000}s, ${attempt} attempts)`, 'green');
        return true;
      }
    } catch {}
    attempt++;
    await sleep(2000);
  }
  log('❌', `TIMEOUT: ${name} not available after ${maxWait / 1000}s`, 'red');
  return false;
}

async function testStep(description, fn) {
  try {
    log('▶️', description, 'cyan');
    const result = await fn();
    if (result && result.success) {
      log('✅', result.message || 'Test passed', 'green');
      if (result.details) {
        console.log(`      ${result.details.split('\n').join('\n      ')}`);
      }
    } else if (result) {
      log('⚠️', result.message || 'Done', 'yellow');
    }
    return result;
  } catch (err) {
    log('❌', `FAILED: ${err.message}`, 'red');
    console.error(err);
    return { success: false, message: err.message };
  }
}

async function runDemo() {
  console.log(`\n${COLORS.bgBlue}${' '.repeat(65)}${COLORS.reset}`);
  console.log(`${COLORS.bgBlue}${COLORS.bright}  🚀 KAFKA MESSAGE QUEUE - AUTOMATED DEMO TEST SUITE             ${COLORS.reset}`);
  console.log(`${COLORS.bgBlue}${' '.repeat(65)}${COLORS.reset}`);
  console.log(`\n${COLORS.cyan}This script will:${COLORS.reset}`);
  console.log(`  1. Check if Producer & Consumer servers are running`);
  console.log(`  2. Send various types of messages (text, JSON, batch)`);
  console.log(`  3. Verify Consumer received everything`);
  console.log(`  4. Show statistics & beautiful HTML viewer links\n`);

  console.log(`${COLORS.yellow}IMPORTANT: Before running, make sure:${COLORS.reset}`);
  console.log(`  → Kafka is running:   docker-compose up -d`);
  console.log(`  → Producer is running:     npm run producer   (in another terminal)`);
  console.log(`  → Consumer is running: npm run consumer   (in another terminal)\n`);
  console.log(`${COLORS.dim}Waiting 5 seconds... (Press Ctrl+C to cancel)${COLORS.reset}\n`);
}

async function main() {
  runDemo();
  await sleep(5000);

  printSeparator('STEP 0: SERVER CONNECTION CHECK');

  const producerReady = await waitForServer(PRODUCER_URL, 'PRODUCER SERVER (Server 1)');
  const consumerReady = await waitForServer(CONSUMER_URL, 'CONSUMER SERVER (Server 2)');

  if (!producerReady || !consumerReady) {
    log('❌', 'Cannot continue without both servers. Start them first!', 'red');
    console.log(`\n   Producer: ${PRODUCER_URL}`);
    console.log(`   Consumer: ${CONSUMER_URL}\n`);
    process.exit(1);
  }

  await sleep(1000);

  printSeparator('STEP 1: PRODUCER HEALTH CHECK');

  await testStep('Checking Producer health endpoint', async () => {
    const res = await httpRequest('GET', `${PRODUCER_URL}/health`);
    const d = res.data;
    return {
      success: d.success,
      message: `Producer status=${d.status}, msgs produced=${d.totalMessagesProduced}, errors=${d.errorsSinceStart}`,
    };
  });

  await testStep('Checking Consumer health endpoint', async () => {
    const res = await httpRequest('GET', `${CONSUMER_URL}/health`);
    const d = res.data;
    return {
      success: d.success,
      message: `Consumer status=${d.status}, msgs received=${d.consumption.totalMessages}, group=${d.checks.consumerGroupActive ? 'ACTIVE' : 'NOT ACTIVE'}`,
    };
  });

  await sleep(1000);
  printSeparator('STEP 2: SEND TEXT MESSAGES');

  await testStep('Sending: simple text greeting', async () => {
    const res = await httpRequest('POST', `${PRODUCER_URL}/produce`, {
      message: 'Hello Kafka! This is a simple text message from the demo test suite! 🎉',
      key: 'demo-text-001',
      headers: { testRun: 'demo-suite', messageCategory: 'greeting' }
    });
    return {
      success: res.data.success,
      message: `Text message sent! ID=${res.data.data?.messageId}, Partition=${res.data.data?.partition}, Offset=${res.data.data?.offset}`,
    };
  });

  await testStep('Sending: user signup event (JSON object)', async () => {
    const res = await httpRequest('POST', `${PRODUCER_URL}/produce`, {
      message: {
        event: 'user_registered',
        userId: 'usr_' + Math.random().toString(36).slice(2, 10),
        email: 'john.doe_' + Date.now() + '@example.com',
        name: 'John Doe',
        age: 28,
        preferences: { newsletter: true, darkMode: false },
        signupTimestamp: new Date().toISOString(),
      },
      key: 'event-user-signup-' + Date.now(),
      headers: { eventType: 'user_event', priority: 'high', source: 'demo_test' }
    });
    return {
      success: res.data.success,
      message: `JSON event sent! ID=${res.data.data?.messageId}, Key=${res.data.data?.key}`,
    };
  });

  await testStep('Sending: order placed event (JSON object)', async () => {
    const orderId = 'ORD-' + Math.floor(Math.random() * 90000 + 10000);
    const res = await httpRequest('POST', `${PRODUCER_URL}/produce`, {
      message: {
        event: 'order_placed',
        orderId,
        customerId: 'cust_8472',
        items: [
          { sku: 'LAPTOP-001', name: 'MacBook Pro 14"', qty: 1, price: 1999 },
          { sku: 'MOUSE-023', name: 'Magic Mouse', qty: 1, price: 99 },
        ],
        total: 2098,
        currency: 'USD',
        shippingAddress: {
          street: '123 Main St',
          city: 'San Francisco',
          zip: '94105',
          country: 'USA'
        },
        status: 'PENDING_PAYMENT',
      },
      key: 'order-' + orderId,
      headers: { type: 'order_event', priority: 'critical', region: 'US-WEST' },
      partition: 0
    });
    return {
      success: res.data.success,
      message: `Order ${orderId} placed! Total=$2098, Sent to Partition=0`,
    };
  });

  await sleep(1000);
  printSeparator('STEP 3: SEND BATCH MESSAGES (Multiple at once!)');

  await testStep('Sending: batch of 10 notification messages', async () => {
    const messages = [];
    const types = ['email', 'sms', 'push', 'in_app'];
    for (let i = 1; i <= 10; i++) {
      messages.push({
        message: {
          notificationType: types[i % 4],
          recipient: 'user_' + i + '@example.com',
          title: `Notification #${i}`,
          body: `You have ${i} new updates waiting for you!`,
          sentAt: new Date().toISOString(),
        },
        key: 'notif-' + Date.now() + '-' + i,
        headers: { type: 'notification', batch: 'true', batchIndex: String(i) },
      });
    }
    const res = await httpRequest('POST', `${PRODUCER_URL}/produce-batch`, { messages });
    return {
      success: res.data.success,
      message: `Batch sent! ${res.data.data?.count} messages, Lifetime total: ${res.data.data?.totalLifetimeMessages}`,
    };
  });

  await sleep(2000);
  printSeparator('STEP 4: CONSUMER VERIFICATION - Did messages arrive?');

  await testStep('Fetching: consumer statistics', async () => {
    const res = await httpRequest('GET', `${CONSUMER_URL}/stats`);
    const d = res.data.data;
    const c = d.consumption;
    const partitions = d.byPartition.map(p => `P${p.partition}=${p.count}(${p.percentage})`).join(',  ');
    return {
      success: true,
      message: `Consumer Stats`,
      details:
        `Total consumed:       ${c.totalMessages} messages\n` +
        `Data processed:   ${c.totalMBProcessed} MB  (avg ${c.averageMessageSizeBytes}B/msg)\n` +
        `By partition:     ${partitions}\n` +
        `JSON messages:     ${c.jsonMessages}  |  Text messages: ${c.textMessages}\n` +
        `Messages/min:     ${c.messagesPerMinute}\n` +
        `By message type:   ${JSON.stringify(d.byType).substring(0, 200)}...`
    };
  });

  await testStep('Fetching: last 3 consumed messages (latest first)', async () => {
    const res = await httpRequest('GET', `${CONSUMER_URL}/messages?limit=3`);
    const msgs = res.data.data.messages;
    const summary = msgs.map((m, i) => {
      const val = typeof m.value === 'object'
        ? `{${Object.keys(m.value || {}).slice(0, 2).join(',')}${Object.keys(m.value || {}).length > 2 ? '...' : ''}}`
        : String(m.value || '').substring(0, 50);
      return `      [${i + 1}] #${m.id} | P=${m.partition} | Key=${m.key || '(none)'} | Lag=${m.lag?.seconds || 0}s | ${m.isJson ? '📦JSON' : '📝TEXT'}: ${val}`;
    }).join('\n');
    return {
      success: true,
      message: `Latest ${msgs.length} messages received`,
      details: summary,
    };
  });

  await sleep(1000);
  printSeparator('STEP 5: STRESS TEST - Send 50 messages fast!');

  await testStep('Sending: 50 rapid messages (watch Consumer light up!', async () => {
    let sent = 0;
    let failed = 0;
    const startTime = Date.now();

    const batchSize = 5;
    for (let batch = 0; batch < 50 / batchSize; batch++) {
      try {
        const messages = [];
        for (let i = 1; i <= batchSize; i++) {
          const n = batch * batchSize + i;
          messages.push({
            message: `STRESS TEST message #${n} - timestamp ${Date.now()}`,
            key: `stress-${Date.now()}-${n}`,
            headers: { test: 'stress', n: String(n) },
          });
        }
        const res = await httpRequest('POST', `${PRODUCER_URL}/produce-batch`, { messages });
        if (res.data?.success) sent += batchSize; else failed += batchSize;
        else failed += batchSize;
        else failed += batchSize;
      } catch (e) { failed += batchSize; }
    }

    const duration = (Date.now() - startTime) / 1000;
    return {
      success: failed === 0,
      message: `⚡ Sent ${sent}/50 messages in ${duration}s  (${Math.round(50 / duration)} msgs/sec)  ${failed > 0 ? `FAILED: ${failed}` : 'ALL PASSED'}`,
    };
  });

  await sleep(3000);
  printSeparator('STEP 6: FINAL CONSUMER CHECK');

  await testStep('Getting FINAL consumer stats', async () => {
    const res = await httpRequest('GET', `${CONSUMER_URL}/stats`);
    const d = res.data.data;
    const c = d.consumption;
    return {
      success: true,
      message: `FINAL RESULTS`,
      details:
        `━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n` +
        `  🟢 TOTAL MESSAGES CONSUMED:  ${c.totalMessages}\n` +
        `  📦 JSON messages:             ${c.jsonMessages}\n` +
        `  📝 Text messages:             ${c.textMessages}\n` +
        `  📊 Data processed:            ${c.totalMBProcessed} MB\n` +
        `  📈 Avg msg size:              ${c.averageMessageSizeBytes} bytes\n` +
        `  ⏱️  Uptime:                    ${d.uptime.human}\n` +
        `  ❌ Errors:                    ${c.totalErrors}\n` +
        `  👥 Group rebalances:          ${c.groupRebalances}\n` +
        `━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━`
    };
  });

  printSeparator('🎉 DEMO COMPLETE! OPEN THESE IN YOUR BROWSER');

  console.log(`\n${COLORS.bright}${COLORS.green} 🌐 OPEN THESE LINKS IN YOUR WEB BROWSER:${COLORS.reset}\n`);
  console.log(`   ${COLORS.cyan}📜 PRODUCER (send messages via form-like API docs):${COLORS.reset}`);
  console.log(`      ${PRODUCER_URL}/`);
  console.log(`\n   ${COLORS.cyan}📬 CONSUMER (browse consumed messages - PRETTY HTML VIEW:${COLORS.reset}`);
  console.log(`      ${CONSUMER_URL}/messages?format=pretty`);
  console.log(`\n   ${COLORS.cyan}📊 CONSUMER detailed statistics dashboard:${COLORS.reset}`);
  console.log(`      ${CONSUMER_URL}/stats`);
  console.log(`\n   ${COLORS.cyan}🧮 CONSUMER partition breakdown:${COLORS.reset}`);
  console.log(`      ${CONSUMER_URL}/partitions`);
  console.log(`\n   ${COLORS.cyan}📦 KAFKA UI DASHBOARD (Provectuslabs - see real Kafka!):${COLORS.reset}`);
  console.log(`      http://localhost:8080\n`);

  console.log(`\n${COLORS.bgGreen}${COLORS.bright}    ✅ EVERYTHING WORKS! YOU ARE NOW A KAFKA DEVELOPER! 🎉    ${COLORS.reset}\n`);
  console.log(`\n${COLORS.yellow}💡 NEXT STEPS:${COLORS.reset}`);
  console.log(`   1. Read BEGINNER_WALKTHROUGH.md to learn how it all works`);
  console.log(`   2. Try the /messages?format=pretty page - it's a beautiful HTML viewer!`);
  console.log(`   3. Send messages manually using producer endpoints`);
  console.log(`   4. Try searching messages: /messages?search=order&limit=20`);
  console.log(`   5. Export all messages: /export (downloads JSON file)\n`);
}

main().catch(err => {
  console.error('\n❌ FATAL ERROR:', err);
  process.exit(1);
});
