const { Kafka } = require('kafkajs');
const mongoose = require('mongoose');
require('dotenv').config();

// MongoDB Schema
const messageSchema = new mongoose.Schema({
  topic:     String,
  partition: Number,
  offset:    String,
  key:       String,
  payload:   Object,
  createdAt: { type: Date, default: Date.now },
});
const KafkaMessage = mongoose.model('KafkaMessage', messageSchema);

// Kafka setup
const kafka = new Kafka({
  clientId: 'tp9-consumer',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});
const consumer = kafka.consumer({ groupId: 'tp9-group' });
const topic = process.env.KAFKA_TOPIC || 'test-topic';

const run = async () => {
  // Connect to MongoDB
  await mongoose.connect(process.env.MONGO_URI);
  console.log('MongoDB connecté');

  // Connect to Kafka
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const key = message.key?.toString();
      const payload = JSON.parse(message.value.toString());
      const offset = message.offset;

      console.log(`Reçu [${topic}/${partition}@${offset}]:`, payload);

      // Save to MongoDB
      await KafkaMessage.create({ topic, partition, offset, key, payload });
    },
  });
};

run().catch(console.error);