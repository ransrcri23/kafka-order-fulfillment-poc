require('dotenv').config({ path: require('path').resolve(__dirname, '../../.env') });
const { Kafka } = require('kafkajs');
const express = require('express');
const { register, Counter, Histogram, Gauge, collectDefaultMetrics } = require('prom-client');


const kafka = new Kafka({
  clientId: 'payment-service',
  brokers: [process.env.KAFKA_BOOTSTRAP_SERVERS],
  ssl: true,
  sasl: {
    mechanism: 'plain',
    username: process.env.KAFKA_API_KEY,
    password: process.env.KAFKA_API_SECRET,
  },
});

const consumer = kafka.consumer({ groupId: 'payment-service-group-v3' });

// Metrics
collectDefaultMetrics({ prefix: 'payment_service_' });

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

const producer = kafka.producer({
  idempotent: true,
  transactionalId: 'payment-service-producer',
});

// Simulate payment processing — 90% success rate
const PAYMENT_METHODS = ['credit_card', 'debit_card', 'paypal', 'bank_transfer'];

function processPayment(order) {
  const success = Math.random() < 0.9;
  return {
    order_id: order.order_id,
    payment_status: success ? 'approved' : 'declined',
    payment_amount: Math.round(Math.random() * 500 * 100) / 100,
    processed_at: new Date().toISOString(),
    payment_method: PAYMENT_METHODS[Math.floor(Math.random() * PAYMENT_METHODS.length)],
    currency: 'BRL',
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
        source_topic: 'orders.enriched',
        timestamp: new Date().toISOString(),
      }),
    }],
  });
  await dlqProducer.disconnect();
  console.log(`⚠ Sent to DLQ: ${error.message}`);
}

const app = express();
const METRICS_PORT = 3002;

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
  await consumer.subscribe({ topic: 'orders.enriched', fromBeginning: false });

  console.log('Payment service listening on orders.enriched (exactly-once + DLQ enabled)...');

  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
      const stopTimer = processingDuration.startTimer();
      let order;
      try {
        order = JSON.parse(message.value.toString());
      } catch (err) {
        await sendToDLQ(message, err, 'payment-service');
        await consumer.commitOffsets([{ topic, partition, offset: (parseInt(message.offset) + 1).toString() }]);
        messagesErrors.labels('parse_error').inc();
        stopTimer();
        return;
      }

      if (!order.order_id) {
        await sendToDLQ(message, new Error('Missing order_id'), 'payment-service');
        await consumer.commitOffsets([{ topic, partition, offset: (parseInt(message.offset) + 1).toString() }]);
        messagesErrors.labels('validation_error').inc();
        stopTimer();
        return;
      }
      
      const result = processPayment(order);

      const transaction = await producer.transaction();
      try {
        if (result.payment_status === 'approved') {
          await transaction.send({
            topic: 'payments.processed',
            messages: [{ key: result.order_id, value: JSON.stringify(result) }],
          });
          console.log(`✓ Payment approved: ${result.order_id} ($${result.payment_amount})`);
        } else {
          await transaction.send({
            topic: 'saga.compensate',
            messages: [{
              key: result.order_id,
              value: JSON.stringify({
                order_id: result.order_id,
                failed_step: 'payment',
                reason: 'Payment declined',
                timestamp: result.processed_at,
              }),
            }],
          });
          console.log(`✗ Payment declined: ${result.order_id}`);
        }

        await transaction.sendOffsets({
          consumerGroupId: 'payment-service-group-v3',
          topics: [{
            topic,
            partitions: [{
              partition,
              offset: (parseInt(message.offset) + 1).toString(),
            }],
          }],
        });

        await transaction.commit();
        messagesProcessed.labels(result.payment_status).inc();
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
