import { Worker } from 'worker_threads';
import path from 'path';
import { fileURLToPath } from 'url';
import crypto from 'crypto';
import { EventEmitter } from 'events';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const workerScriptPath = path.join(__dirname, 'worker-thread.js');

class WorkerManager extends EventEmitter {
  constructor() {
    super();
    this.workers = new Map();
  }

  /**
   * Spawns a new worker thread.
   */
  spawnWorker() {
    const workerId = `worker-${crypto.randomBytes(3).toString('hex')}`;
    
    const worker = new Worker(workerScriptPath, {
      workerData: { workerId }
    });

    const workerState = {
      id: workerId,
      status: 'idle',
      currentJobId: null,
      currentJobName: null,
      startedAt: Date.now(),
      workerInstance: worker
    };

    worker.on('message', (msg) => {
      if (msg.type === 'log') {
        this.emit('log', {
          workerId,
          timestamp: msg.timestamp,
          message: msg.message
        });
      } else if (msg.type === 'job_started') {
        workerState.status = 'busy';
        workerState.currentJobId = msg.jobId;
        workerState.currentJobName = msg.jobName;
        this.emit('status_change');
      } else if (msg.type === 'job_finished' || msg.type === 'job_failed') {
        workerState.status = 'idle';
        workerState.currentJobId = null;
        workerState.currentJobName = null;
        this.emit('status_change');
      } else if (msg.type === 'crash_ready') {
        this.emit('log', {
          workerId,
          timestamp: Date.now(),
          message: `⚠️ Job is in critical stage. READY TO SIMULATE A CRASH. Click 'Kill Worker' to test visibility lease timeout!`
        });
      }
    });

    worker.on('error', (err) => {
      this.emit('log', {
        workerId,
        timestamp: Date.now(),
        message: `❌ Worker error: ${err.message}`
      });
    });

    worker.on('exit', (code) => {
      this.workers.delete(workerId);
      this.emit('log', {
        workerId,
        timestamp: Date.now(),
        message: `Worker exited with code ${code}.`
      });
      this.emit('status_change');
    });

    this.workers.set(workerId, workerState);
    this.emit('status_change');
    
    this.emit('log', {
      workerId,
      timestamp: Date.now(),
      message: `Worker spawned successfully.`
    });

    return workerId;
  }

  /**
   * Abruptly terminates a worker mid-job.
   */
  async killWorker(workerId) {
    const workerState = this.workers.get(workerId);
    if (!workerState) return false;

    this.emit('log', {
      workerId,
      timestamp: Date.now(),
      message: `💥 CRASH TRIGGERED: Terminating worker process immediately...`
    });

    await workerState.workerInstance.terminate();
    this.workers.delete(workerId);
    this.emit('status_change');
    return true;
  }

  /**
   * Lists all active workers with details.
   */
  listWorkers() {
    return Array.from(this.workers.values()).map(w => ({
      id: w.id,
      status: w.status,
      currentJobId: w.currentJobId,
      currentJobName: w.currentJobName,
      startedAt: w.startedAt
    }));
  }

  /**
   * Terminate all workers cleanly.
   */
  async stopAll() {
    const promises = [];
    for (const [id, workerState] of this.workers.entries()) {
      workerState.workerInstance.postMessage('stop');
      promises.push(workerState.workerInstance.terminate());
    }
    await Promise.all(promises);
    this.workers.clear();
    this.emit('status_change');
  }
}

export const workerManager = new WorkerManager();
