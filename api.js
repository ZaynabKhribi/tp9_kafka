const express = require('express');
const mongoose = require('mongoose');
require('dotenv').config();

const app = express();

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

// Connect to MongoDB
mongoose.connect(process.env.MONGO_URI)
  .then(() => console.log('MongoDB connecté'));

// GET all messages
app.get('/messages', async (req, res) => {
  const messages = await KafkaMessage.find().sort({ createdAt: -1 }).limit(100);
  res.json(messages);
});

// GET one message by ID
app.get('/messages/:id', async (req, res) => {
  try {
    const message = await KafkaMessage.findById(req.params.id);
    if (!message) return res.status(404).json({ error: 'Not found' });
    res.json(message);
  } catch (err) {
    res.status(400).json({ error: 'Invalid ID' });
  }
});

app.listen(3000, () => console.log('API running on http://localhost:3000'));