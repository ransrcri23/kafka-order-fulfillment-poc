require('dotenv').config({ path: require('path').resolve(__dirname, '../../.env') });
const { Kafka } = require('kafkajs');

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

const consumer = kafka.consumer({ groupId: 'payment-service-group' });
const producer = kafka.producer();

// Simulate payment processing — 90% success rate
function processPayment(order) {
  const success = Math.random() < 0.9;
  return {
    order_id: order.order_id,
    payment_status: success ? 'approved' : 'declined',
    payment_amount: Math.round(Math.random() * 500 * 100) / 100,
    processed_at: new Date().toISOString(),
  };
}

async function run() {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: 'orders.enriched', fromBeginning: true });

  console.log('Payment service listening on orders.enriched...');

  await consumer.run({
    eachMessage: async ({ message }) => {
      const order = JSON.parse(message.value.toString());
      const result = processPayment(order);

      if (result.payment_status === 'approved') {
        await producer.send({
          topic: 'payments.processed',
          messages: [{ key: result.order_id, value: JSON.stringify(result) }],
        });
        console.log(`✓ Payment approved: ${result.order_id} ($${result.payment_amount})`);
      } else {
        await producer.send({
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
    },
  });
}

run().catch(console.error);
