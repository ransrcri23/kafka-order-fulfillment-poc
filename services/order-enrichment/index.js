require('dotenv').config({ path: require('path').resolve(__dirname, '../../.env') });
const { Kafka } = require('kafkajs');
const express = require('express');
const { register, Counter, Histogram, collectDefaultMetrics } = require('prom-client');

const kafka = new Kafka({
  clientId: 'order-enrichment-service',
  brokers: [process.env.KAFKA_BOOTSTRAP_SERVERS],
  ssl: true,
  sasl: {
    mechanism: 'plain',
    username: process.env.KAFKA_API_KEY,
    password: process.env.KAFKA_API_SECRET,
  },
});

const consumer = kafka.consumer({ groupId: 'order-enrichment-group-v4' });
const producer = kafka.producer({
  idempotent: true,
  transactionalId: 'order-enrichment-producer',
});

// Metrics
collectDefaultMetrics({ prefix: 'order_enrichment_' });

const messagesProcessed = new Counter({
  name: 'messages_processed_total',
  help: 'Total messages processed',
  labelNames: ['status'],
});

const messagesErrors = new Counter({
  name: 'messages_errors_total',
  help: 'Total message processing errors',
  labelNames: ['type'],
});

const processingDuration = new Histogram({
  name: 'message_processing_duration_seconds',
  help: 'Message processing duration in seconds',
  buckets: [0.01, 0.05, 0.1, 0.5, 1, 5],
});

const customerTable = new Map();

async function sendToDLQ(message, error, source) {
  const dlqProducer = kafka.producer();
  await dlqProducer.connect();
  await dlqProducer.send({
    topic: 'dlq.errors',
    messages: [{
      key: message.key ? message.key.toString() : null,
      value: JSON.stringify({
        original_message: message.value.toString(),
        error: error.message,
        source_service: source,
        source_topic: 'orders.placed',
        timestamp: new Date().toISOString(),
      }),
    }],
  });
  await dlqProducer.disconnect();
  console.log(`⚠ Sent to DLQ: ${error.message}`);
}

async function loadCustomers() {
  const admin = kafka.admin();
  await admin.connect();
  const topicOffsets = await admin.fetchTopicOffsets('customers.reference');
  await admin.disconnect();

  const endOffsets = new Map();
  let totalToConsume = 0;
  for (const { partition, high } of topicOffsets) {
    const highVal = parseInt(high, 10);
    if (highVal > 0) {
      endOffsets.set(partition, highVal);
      totalToConsume++;
    }
  }

  if (totalToConsume === 0) {
    console.log('customers.reference topic is empty, skipping load');
    return;
  }

  console.log(`Partitions to consume: ${totalToConsume}, end offsets:`, Object.fromEntries(endOffsets));

  const customerConsumer = kafka.consumer({ groupId: `customer-loader-${Date.now()}` });
  await customerConsumer.connect();
  await customerConsumer.subscribe({ topic: 'customers.reference', fromBeginning: true });

  const donePartitions = new Set();
  let processedMessages = 0;
  let lastBatchTime = Date.now();

  return new Promise((resolve) => {
    const stallCheck = setInterval(() => {
      if (processedMessages > 0 && Date.now() - lastBatchTime > 10000) {
        clearInterval(stallCheck);
        customerConsumer.disconnect();
        resolve();
      }
    }, 2000);

    customerConsumer.run({
      eachBatchAutoResolve: true,
      eachBatch: async ({ batch }) => {
        lastBatchTime = Date.now();
        for (const message of batch.messages) {
          try {
            const customer = JSON.parse(message.value.toString())[0];
            customerTable.set(customer.customer_id, customer);
          } catch (err) {
            console.warn(`Skipping bad customer record: ${err.message}`);
          }
          processedMessages++;
          const currentOffset = parseInt(message.offset, 10);
          if (currentOffset >= endOffsets.get(batch.partition) - 1) {
            donePartitions.add(batch.partition);
          }
        }
        console.log(`  ...processed ${processedMessages} messages, ${customerTable.size} unique customers`);
        if (donePartitions.size === endOffsets.size) {
          clearInterval(stallCheck);
          customerConsumer.disconnect();
          resolve();
        }
      },
    });
  });
}

const app = express();
const METRICS_PORT = 3001;

app.get('/metrics', async (req, res) => {
  res.set('Content-Type', register.contentType);
  res.end(await register.metrics());
});

app.get('/health', (req, res) => {
  res.json({ status: 'healthy', uptime: process.uptime(), customers_loaded: customerTable.size });
});

app.listen(METRICS_PORT, () => {
  console.log(`Metrics server on port ${METRICS_PORT}`);
});

async function run() {
  console.log('Loading customer reference data...');
  await loadCustomers();
  console.log(`Loaded ${customerTable.size} customers into lookup table`);

  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: 'orders.placed', fromBeginning: false });

  console.log('Listening for orders (exactly-once + DLQ enabled)...');

  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
      const stopTimer = processingDuration.startTimer();
      let order;
      try {
        order = JSON.parse(message.value.toString())[0];
      } catch (err) {
        await sendToDLQ(message, err, 'order-enrichment-service');
        await consumer.commitOffsets([{ topic, partition, offset: (parseInt(message.offset) + 1).toString() }]);
        messagesErrors.labels('parse_error').inc();
        stopTimer();
        return;
      }

      if (!order.order_id) {
        await sendToDLQ(message, new Error('Missing order_id'), 'order-enrichment-service');
        await consumer.commitOffsets([{ topic, partition, offset: (parseInt(message.offset) + 1).toString() }]);
        messagesErrors.labels('validation_error').inc();
        stopTimer();
        return;
      }

      const customer = customerTable.get(order.customer_id);

      const enrichedOrder = {
        order_id: order.order_id,
        customer_id: order.customer_id,
        order_status: order.order_status,
        order_purchase_timestamp: order.order_purchase_timestamp,
        customer_city: customer ? customer.customer_city : null,
        customer_state: customer ? customer.customer_state : null,
      };

      const transaction = await producer.transaction();
      try {
        await transaction.send({
          topic: 'orders.enriched',
          messages: [{ key: order.order_id, value: JSON.stringify(enrichedOrder) }],
        });

        await transaction.sendOffsets({
          consumerGroupId: 'order-enrichment-group-v4',
          topics: [{
            topic,
            partitions: [{
              partition,
              offset: (parseInt(message.offset) + 1).toString(),
            }],
          }],
        });

        await transaction.commit();
        messagesProcessed.labels('enriched').inc();
        stopTimer();
        await consumer.commitOffsets([{ topic, partition, offset: (parseInt(message.offset) + 1).toString() }]);
      } catch (err) {
        console.error(`Transaction failed for ${order.order_id}:`, err.message);
        messagesErrors.labels('transaction_error').inc();
        stopTimer();
        try {
          await transaction.abort();
        } catch (abortErr) {
          console.error(`Abort also failed: ${abortErr.message}`);
        }
      }

    },
  });
}

run().catch(console.error);
