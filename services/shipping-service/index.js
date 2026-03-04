require('dotenv').config({ path: require('path').resolve(__dirname, '../../.env') });
const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'shipping-service',
  brokers: [process.env.KAFKA_BOOTSTRAP_SERVERS],
  ssl: true,
  sasl: {
    mechanism: 'plain',
    username: process.env.KAFKA_API_KEY,
    password: process.env.KAFKA_API_SECRET,
  },
});

const consumer = kafka.consumer({ groupId: 'shipping-service-group' });
const producer = kafka.producer();

// Simulate shipping scheduling — 98% success rate
function scheduleShipping(reservation) {
  const success = Math.random() < 0.98;
  const deliveryDays = Math.floor(Math.random() * 14) + 3;
  const estimatedDelivery = new Date(Date.now() + deliveryDays * 86400000).toISOString();

  return {
    order_id: reservation.order_id,
    shipping_status: success ? 'scheduled' : 'failed',
    estimated_delivery: success ? estimatedDelivery : null,
    scheduled_at: new Date().toISOString(),
  };
}

async function run() {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: 'inventory.reserved', fromBeginning: true });

  console.log('Shipping service listening on inventory.reserved...');

  await consumer.run({
    eachMessage: async ({ message }) => {
      const reservation = JSON.parse(message.value.toString());
      const result = scheduleShipping(reservation);

      if (result.shipping_status === 'scheduled') {
        await producer.send({
          topic: 'shipping.scheduled',
          messages: [{ key: result.order_id, value: JSON.stringify(result) }],
        });

        // Final saga step — also publish order completed
        await producer.send({
          topic: 'orders.completed',
          messages: [{
            key: result.order_id,
            value: JSON.stringify({
              order_id: result.order_id,
              status: 'completed',
              completed_at: result.scheduled_at,
            }),
          }],
        });
        console.log(`✓ Shipping scheduled: ${result.order_id} (delivery: ${result.estimated_delivery})`);
      } else {
        await producer.send({
          topic: 'saga.compensate',
          messages: [{
            key: result.order_id,
            value: JSON.stringify({
              order_id: result.order_id,
              failed_step: 'shipping',
              reason: 'Shipping unavailable',
              compensate_steps: ['inventory', 'payment'],
              timestamp: result.scheduled_at,
            }),
          }],
        });
        console.log(`✗ Shipping failed: ${result.order_id}`);
      }
    },
  });
}

run().catch(console.error);
