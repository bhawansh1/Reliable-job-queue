import express from 'express';
import cors from 'cors';
import { queueEngine } from './queue.js';
import { workerManager } from './workers.js';

const app = express();
const PORT = process.env.PORT || 5000;

app.use(cors());
app.use(express.json());

// Keep track of connected SSE clients
let sseClients = [];

/**
   Helper to broadcast events to all active dashboard connections
 */
function broadcast(eventType, data) {
  const payload = `event: ${eventType}\ndata: ${JSON.stringify(data)}\n\n`;
  sseClients.forEach(client => client.res.write(payload));
}

// Listen to Queue Engine change events and push updated stats
queueEngine.on('change', () => {
  const stats = queueEngine.getStats();
  const workers = workerManager.listWorkers();
  broadcast('state', { stats, workers });
});

// Listen to Worker Manager status updates
workerManager.on('status_change', () => {
  const stats = queueEngine.getStats();
  const workers = workerManager.listWorkers();
  broadcast('state', { stats, workers });
});

// Listen to Worker logs and broadcast them to the dashboard timeline
workerManager.on('log', (logEntry) => {
  broadcast('log', logEntry);
});

// SSE endpoint
app.get('/api/events', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  const clientId = Date.now();
  const newClient = { id: clientId, res };
  sseClients.push(newClient);

  // Send initial state immediately
  const stats = queueEngine.getStats();
  const workers = workerManager.listWorkers();
  res.write(`event: state\ndata: ${JSON.stringify({ stats, workers })}\n\n`);

  req.on('close', () => {
    sseClients = sseClients.filter(c => c.id !== clientId);
  });
});

// REST API Endpoints

// Enqueue new job
app.post('/api/jobs', (req, res) => {
  const { name, payload = {}, priority = 0, delayMs = 0, dependencies = [], maxAttempts = 5 } = req.body;
  try {
    const id = queueEngine.enqueue(name, payload, {
      priority,
      delayMs,
      dependencies,
      maxAttempts
    });
    res.status(201).json({ success: true, jobId: id });
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

// Replay a dead job
app.post('/api/jobs/:id/replay', (req, res) => {
  const { id } = req.params;
  const success = queueEngine.replayDeadLetter(id);
  if (success) {
    res.json({ success: true, message: `Job ${id} re-enqueued.` });
  } else {
    res.status(404).json({ success: false, error: 'Job not found or not in dead-letter state.' });
  }
});

// Get current stats
app.get('/api/stats', (req, res) => {
  const stats = queueEngine.getStats();
  const workers = workerManager.listWorkers();
  res.json({ stats, workers });
});

// Spawn worker
app.post('/api/workers/spawn', (req, res) => {
  const workerId = workerManager.spawnWorker();
  res.json({ success: true, workerId });
});

// Terminate/Kill worker
app.post('/api/workers/:id/kill', async (req, res) => {
  const { id } = req.params;
  const success = await workerManager.killWorker(id);
  if (success) {
    res.json({ success: true, message: `Worker ${id} terminated.` });
  } else {
    res.status(404).json({ success: false, error: 'Worker not found.' });
  }
});

// Clear all queue data (Reset)
app.post('/api/clear', (req, res) => {
  queueEngine.clearAll();
  res.json({ success: true, message: 'Queue database cleared.' });
});

// Start Express server
const server = app.listen(PORT, () => {
  console.log(`Server listening on port ${PORT}`);
  
  // Spawn 2 workers automatically on start
  workerManager.spawnWorker();
  workerManager.spawnWorker();
});

// Clean termination on process shutdown
process.on('SIGTERM', async () => {
  console.log('Shutting down server...');
  await workerManager.stopAll();
  server.close(() => {
    console.log('Server stopped.');
    process.exit(0);
  });
});

process.on('SIGINT', async () => {
  console.log('Shutting down server...');
  await workerManager.stopAll();
  server.close(() => {
    console.log('Server stopped.');
    process.exit(0);
  });
});
