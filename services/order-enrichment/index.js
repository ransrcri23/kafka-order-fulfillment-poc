require('dotenv').config({ path: require('path').resolve(__dirname, '../../.env'), quiet: true });
const { Kafka } = require('kafkajs');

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

const consumer = kafka.consumer({ groupId: 'order-enrichment-group-v2' });
const producer = kafka.producer();

// In-memory customer lookup table
const customerTable = new Map();

async function loadCustomers() {
  const admin = kafka.admin();
  await admin.connect();

  // Get the end offsets (high watermarks) for each partition
  const topicOffsets = await admin.fetchTopicOffsets('customers.reference');
  await admin.disconnect();

  // Build a map of partition → end offset
  // If a partition's offset is '0', it's empty — nothing to consume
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

  console.log(`Partitions to consume: ${totalToConsume}, end offsets:`,
    Object.fromEntries(endOffsets));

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
          const customer = JSON.parse(message.value.toString())[0];
          customerTable.set(customer.customer_id, customer);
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

async function run() {
  console.log('Loading customer reference data...');
  await loadCustomers();
  console.log(`Loaded ${customerTable.size} customers into lookup table`);

  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: 'orders.placed', fromBeginning: true });

  console.log('Listening for orders...');

  await consumer.run({
    eachMessage: async ({ message }) => {
      const order = JSON.parse(message.value.toString())[0];
      const customer = customerTable.get(order.customer_id);

      const enrichedOrder = {
        order_id: order.order_id,
        customer_id: order.customer_id,
        order_status: order.order_status,
        order_purchase_timestamp: order.order_purchase_timestamp,
        customer_city: customer ? customer.customer_city : null,
        customer_state: customer ? customer.customer_state : null,
      };

      await producer.send({
        topic: 'orders.enriched',
        messages: [{
          key: order.order_id,
          value: JSON.stringify(enrichedOrder),
        }],
      });
    },
  });
}

run().catch(console.error);
