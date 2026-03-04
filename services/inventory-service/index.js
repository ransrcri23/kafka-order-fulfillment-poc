require('dotenv').config({ path: require('path').resolve(__dirname, '../../.env') });
const { Kafka } = require('kafkajs');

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

const consumer = kafka.consumer({ groupId: 'inventory-service-group' });
const producer = kafka.producer();

// Simulate inventory check — 95% in stock
function checkInventory(payment) {
  const inStock = Math.random() < 0.95;
  return {
    order_id: payment.order_id,
    reservation_status: inStock ? 'reserved' : 'out_of_stock',
    reserved_at: new Date().toISOString(),
  };
}

async function run() {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: 'payments.processed', fromBeginning: true });

  console.log('Inventory service listening on payments.processed...');

  await consumer.run({
    eachMessage: async ({ message }) => {
      const payment = JSON.parse(message.value.toString());
      const result = checkInventory(payment);

      if (result.reservation_status === 'reserved') {
        await producer.send({
          topic: 'inventory.reserved',
          messages: [{ key: result.order_id, value: JSON.stringify(result) }],
        });
        console.log(`✓ Inventory reserved: ${result.order_id}`);
      } else {
        await producer.send({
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
    },
  });
}

run().catch(console.error);
