require('dotenv').config();
const { Kafka } = require('kafkajs');

const kafkaConfig = {
  clientId: process.env.KAFKA_CLIENT_ID || 'kafka-message-queue',
  brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
  topic: process.env.KAFKA_TOPIC || 'message-queue-topic',
  groupId: process.env.KAFKA_GROUP_ID || 'message-queue-consumer-group',
};

const kafka = new Kafka({
  clientId: kafkaConfig.clientId,
  brokers: kafkaConfig.brokers,
  retry: {
    initialRetryTime: 100,
    retries: 8,
  },
});

async function ensureTopicExists(topic) {
  const admin = kafka.admin();
  try {
    await admin.connect();
    const topics = await admin.listTopics();
    if (!topics.includes(topic)) {
      console.log(`[Kafka] Creating topic: ${topic}`);
      await admin.createTopics({
        topics: [{
          topic,
          numPartitions: 3,
          replicationFactor: 1,
        }],
      });
      console.log(`[Kafka] Topic created successfully: ${topic}`);
    } else {
      console.log(`[Kafka] Topic already exists: ${topic}`);
    }
  } catch (error) {
    console.error(`[Kafka] Error ensuring topic exists:`, error.message);
  } finally {
    await admin.disconnect();
  }
}

module.exports = {
  kafka,
  kafkaConfig,
  ensureTopicExists,
};
