import { parentPort, workerData } from 'worker_threads';
import { queueEngine } from './queue.js';

const { workerId } = workerData;

function log(msg) {
  parentPort.postMessage({
    type: 'log',
    workerId,
    timestamp: Date.now(),
    message: msg
  });
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

// Map of task executors
const jobExecutors = {
  simple_success: async (job) => {
    log(`Starting simple_success job. Payload: ${JSON.stringify(job.payload)}`);
    await sleep(3000); // Simulate network work
    log(`Successfully processed simple_success job.`);
  },

  simple_failure: async (job) => {
    log(`Starting simple_failure job.`);
    await sleep(1500);
    throw new Error('SimulationError: Database constraint check failed.');
  },

  flaky_success: async (job) => {
    log(`Starting flaky_success job. Current attempt: ${job.attempts}`);
    await sleep(2000);
    if (job.attempts < 3) {
      throw new Error(`SimulationError: Intermittent connection timeout (Attempt ${job.attempts}).`);
    }
    log(`Flaky job succeeded on attempt ${job.attempts}!`);
  },

  idempotent_payment: async (job) => {
    const { amount, sourceAccount, targetAccount, shouldCrashAfterStep2 } = job.payload;
    log(`Starting idempotent_payment: Transferring $${amount} from ${sourceAccount} to ${targetAccount}`);

    // Step 1: Validate accounts (always idempotent read)
    await sleep(1500);
    log(`Step 1: Account credentials validated.`);

    // Step 2: Deduct balance from source account
    const step2Name = 'deduct_balance';
    const isStep2Done = !queueEngine.recordIdempotentStep(job.id, step2Name, { amount, account: sourceAccount });
    
    if (isStep2Done) {
      log(`Step 2: Balance was ALREADY deducted on previous run. Skipping to avoid double-deduction (Idempotent safety).`);
    } else {
      await sleep(1500);
      log(`Step 2: Successfully deducted $${amount} from ${sourceAccount}.`);
    }

    // Simulate worker crash / lease expiry trigger if instructed
    if (shouldCrashAfterStep2 && !isStep2Done) {
      log(`CRITICAL: Simulating worker crash right after Step 2! Worker will stop heartbeating...`);
      // Sleep forever to allow the visibility timeout to expire and let the user force-kill this thread.
      // Alternatively, we can notify the dashboard to invite the user to crash the worker manually.
      parentPort.postMessage({ type: 'crash_ready', jobId: job.id });
      await sleep(60000); 
      throw new Error('SimulationError: Worker hung and did not complete transaction.');
    }

    // Step 3: Credit balance to target account
    const step3Name = 'credit_balance';
    const isStep3Done = !queueEngine.recordIdempotentStep(job.id, step3Name, { amount, account: targetAccount });

    if (isStep3Done) {
      log(`Step 3: Target account was ALREADY credited. Skipping.`);
    } else {
      await sleep(1500);
      log(`Step 3: Successfully credited $${amount} to ${targetAccount}.`);
    }

    log(`Idempotent Payment Transfer job completed successfully!`);
  }
};

let active = true;

async function pollLoop() {
  log(`Worker is online, listening for jobs...`);

  while (active) {
    let job = null;
    let heartbeatInterval = null;

    try {
      // Poll next job (visibility timeout of 10 seconds for quick testing/demo)
      job = queueEngine.fetchNextJob(workerId, 10000);

      if (job) {
        log(`Claimed job ${job.name} (ID: ${job.id})`);
        parentPort.postMessage({ type: 'job_started', jobId: job.id, jobName: job.name });

        // Start heartbeat to renew lease every 3 seconds
        heartbeatInterval = setInterval(() => {
          const success = queueEngine.heartbeat(job.id, workerId);
          if (success) {
            log(`Heartbeat sent: Lease renewed.`);
          } else {
            log(`Heartbeat failed: Lease lost! Stopping execution.`);
            clearInterval(heartbeatInterval);
          }
        }, 3000);

        const executor = jobExecutors[job.name];
        if (!executor) {
          throw new Error(`ExecutorNotFoundError: No handler for job type '${job.name}'`);
        }

        // Execute task handler
        await executor(job);

        // Success
        clearInterval(heartbeatInterval);
        queueEngine.completeJob(job.id, workerId);
        log(`Finished job ${job.id}`);
        parentPort.postMessage({ type: 'job_finished', jobId: job.id });
      } else {
        // No job found, sleep 1.5 seconds before polling again
        await sleep(1500);
      }
    } catch (err) {
      if (heartbeatInterval) clearInterval(heartbeatInterval);

      if (job) {
        log(`Error executing job ${job.id}: ${err.message}`);
        queueEngine.failJob(job.id, err.stack || err.message, workerId);
        parentPort.postMessage({ type: 'job_failed', jobId: job.id, error: err.message });
      } else {
        log(`Polling loop error: ${err.message}`);
      }
      
      // Cool down briefly on error
      await sleep(1500);
    }
  }

  log(`Worker offline.`);
}

parentPort.on('message', (msg) => {
  if (msg === 'stop') {
    active = false;
  }
});

// Start loop
pollLoop();
