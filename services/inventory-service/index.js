require('dotenv').config({ path: require('path').resolve(__dirname, '../../.env') });
const { Kafka } = require('kafkajs');
const express = require('express');
const { register, Counter, Histogram, collectDefaultMetrics } = require('prom-client');

const kafka = new Kafka({
  clientId: 'inventory-service',
  brokers: [process.env.KAFKA_BOOTSTRAP_SERVERS],
  ssl: true,
  sasl: {
    mechanism: 'plain',
    username: process.env.KAFKA_API_KEY,
    password: process.env.KAFKA_API_SECRET,
  },
});

const consumer = kafka.consumer({ groupId: 'inventory-service-group-v3' });
const producer = kafka.producer({
  idempotent: true,
  transactionalId: 'inventory-service-producer',
});

// Metrics
collectDefaultMetrics({ prefix: 'inventory_service_' });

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

// Simulate inventory check — 95% in stock
function checkInventory(payment) {
  const inStock = Math.random() < 0.95;
  return {
    order_id: payment.order_id,
    reservation_status: inStock ? 'reserved' : 'out_of_stock',
    reserved_at: new Date().toISOString(),
  };
}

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
        source_topic: 'payments.processed',
        timestamp: new Date().toISOString(),
      }),
    }],
  });
  await dlqProducer.disconnect();
  console.log(`⚠ Sent to DLQ: ${error.message}`);
}

const app = express();
const METRICS_PORT = 3003;

app.get('/metrics', async (req, res) => {
  res.set('Content-Type', register.contentType);
  res.end(await register.metrics());
});

app.get('/health', (req, res) => {
  res.json({ status: 'healthy', uptime: process.uptime() });
});

app.listen(METRICS_PORT, () => {
  console.log(`Metrics server on port ${METRICS_PORT}`);
});

async function run() {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: 'payments.processed', fromBeginning: false });

  console.log('Inventory service listening on payments.processed (exactly-once + DLQ enabled)...');

  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
      const stopTimer = processingDuration.startTimer();
      let payment;
      try {
        payment = JSON.parse(message.value.toString());
      } catch (err) {
        await sendToDLQ(message, err, 'inventory-service');
        await consumer.commitOffsets([{ topic, partition, offset: (parseInt(message.offset) + 1).toString() }]);
        messagesErrors.labels('parse_error').inc();
        stopTimer();
        return;
      }

      if (!payment.order_id) {
        await sendToDLQ(message, new Error('Missing order_id'), 'inventory-service');
        await consumer.commitOffsets([{ topic, partition, offset: (parseInt(message.offset) + 1).toString() }]);
        messagesErrors.labels('validation_error').inc();
        stopTimer();
        return;
      }

      const result = checkInventory(payment);

      const transaction = await producer.transaction();
      try {
        if (result.reservation_status === 'reserved') {
          await transaction.send({
            topic: 'inventory.reserved',
            messages: [{ key: result.order_id, value: JSON.stringify(result) }],
          });
          console.log(`✓ Inventory reserved: ${result.order_id}`);
        } else {
          await transaction.send({
            topic: 'saga.compensate',
            messages: [{
              key: result.order_id,
              value: JSON.stringify({
                order_id: result.order_id,
                failed_step: 'inventory',
                reason: 'Item out of stock',
                compensate_steps: ['payment'],
                timestamp: result.reserved_at,
              }),
            }],
          });
          console.log(`✗ Out of stock: ${result.order_id}`);
        }

        await transaction.sendOffsets({
          consumerGroupId: 'inventory-service-group-v3',
          topics: [{
            topic,
            partitions: [{
              partition,
              offset: (parseInt(message.offset) + 1).toString(),
            }],
          }],
        });

        await transaction.commit();
        messagesProcessed.labels(result.reservation_status).inc();
        stopTimer();
        await consumer.commitOffsets([{ topic, partition, offset: (parseInt(message.offset) + 1).toString() }]);
      } catch (err) {
        console.error(`Transaction failed for ${result.order_id}:`, err.message);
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
