require('dotenv').config();
const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'test-consumer',
  brokers: [process.env.KAFKA_BOOTSTRAP_SERVERS],
  ssl: true,
  sasl: {
    mechanism: 'plain',
    username: process.env.KAFKA_API_KEY,
    password: process.env.KAFKA_API_SECRET,
  },
});

const consumer = kafka.consumer({ groupId: 'test-consumer-group' });

const run = async () => {
  await consumer.connect();
  console.log('Connected to Kafka');

  await consumer.subscribe({ topic: 'orders.placed', fromBeginning: true });
  console.log('Subscribed to orders.placed');

  let count = 0;

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      count++;
      if (count <= 5) {
        console.log({
          partition,
          offset: message.offset,
          key: message.key?.toString(),
          value: JSON.parse(message.value.toString()),
        });
      }
      if (count === 5) {
        console.log('...received 5 messages. Test successful. Press Ctrl+C to exit.');
      }
    },
  });
};

run().catch(console.error);
