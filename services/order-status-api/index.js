require('dotenv').config({ path: require('path').resolve(__dirname, '../../.env') });
const express = require('express');
const { Kafka } = require('kafkajs');

const app = express();
const PORT = 3000;

const kafka = new Kafka({
  clientId: 'order-status-api',
  brokers: [process.env.KAFKA_BOOTSTRAP_SERVERS],
  ssl: true,
  sasl: {
    mechanism: 'plain',
    username: process.env.KAFKA_API_KEY,
    password: process.env.KAFKA_API_SECRET,
  },
});

// CQRS Read Model — in-memory projection of all order events
const orders = new Map();

function getOrCreate(orderId) {
  if (!orders.has(orderId)) {
    orders.set(orderId, { order_id: orderId, status: 'unknown', events: [] });
  }
  return orders.get(orderId);
}

const topics = [
  'orders.enriched',
  'payments.processed',
  'inventory.reserved',
  'shipping.scheduled',
  'orders.completed',
  'saga.compensate',
];

const handlers = {
  'orders.enriched': (order, data) => {
    order.status = 'enriched';
    order.customer_id = data.customer_id;
    order.customer_city = data.customer_city;
    order.customer_state = data.customer_state;
    order.order_purchase_timestamp = data.order_purchase_timestamp;
  },
  'payments.processed': (order, data) => {
    order.status = 'payment_processed';
    order.payment_status = data.payment_status;
    order.payment_amount = data.payment_amount;
  },
  'inventory.reserved': (order, data) => {
    order.status = 'inventory_reserved';
    order.reservation_status = data.reservation_status;
  },
  'shipping.scheduled': (order, data) => {
    order.status = 'shipping_scheduled';
    order.shipping_status = data.shipping_status;
    order.estimated_delivery = data.estimated_delivery;
  },
  'orders.completed': (order, data) => {
    order.status = 'completed';
    order.completed_at = data.completed_at;
  },
  'saga.compensate': (order, data) => {
    order.status = 'failed';
    order.failed_step = data.failed_step;
    order.failure_reason = data.reason;
    order.compensate_steps = data.compensate_steps || [];
  },
};

async function startConsumers() {
  const consumer = kafka.consumer({ groupId: 'order-status-api-group' });
  await consumer.connect();

  for (const topic of topics) {
    await consumer.subscribe({ topic, fromBeginning: true });
  }

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const data = JSON.parse(message.value.toString());
      const orderId = data.order_id;
      const order = getOrCreate(orderId);
      handlers[topic](order, data);
      order.events.push({ topic, timestamp: new Date().toISOString() });
    },
  });

  console.log(`Subscribed to ${topics.length} topics, building read model...`);
}

// REST API endpoints
app.get('/orders/:id', (req, res) => {
  const order = orders.get(req.params.id);
  if (!order) return res.status(404).json({ error: 'Order not found' });
  res.json(order);
});

app.get('/orders', (req, res) => {
  const { status, limit = 20 } = req.query;
  let results = Array.from(orders.values());
  if (status) results = results.filter(o => o.status === status);
  res.json({ total: results.length, orders: results.slice(0, parseInt(limit)) });
});

app.get('/stats', (req, res) => {
  const statusCounts = {};
  for (const order of orders.values()) {
    statusCounts[order.status] = (statusCounts[order.status] || 0) + 1;
  }
  res.json({ total_orders: orders.size, by_status: statusCounts });
});

async function run() {
  await startConsumers();
  app.listen(PORT, () => {
    console.log(`Order Status API running on http://localhost:${PORT}`);
    console.log('Endpoints:');
    console.log('  GET /orders/:id  — single order status');
    console.log('  GET /orders?status=completed&limit=10  — filtered list');
    console.log('  GET /stats  — order count by status');
  });
}

run().catch(console.error);
