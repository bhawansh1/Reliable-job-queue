import { EventEmitter } from 'events';
import crypto from 'crypto';
import db from './db.js';

class QueueEngine extends EventEmitter {
  constructor() {
    super();
    this.db = db;
  }

  notifyChange() {
    this.emit('change');
  }

  /**
   * Enqueues a job with priority, schedule, and optional dependencies.
   */
  enqueue(name, payload, options = {}) {
    const {
      priority = 0,
      delayMs = 0,
      dependencies = [], // Array of job IDs
      maxAttempts = 5,
      id = crypto.randomUUID()
    } = options;

    const now = Date.now();
    const runAt = now + delayMs;

    // Use a transaction to insert both job and dependencies atomically
    const insertJob = this.db.prepare(`
      INSERT INTO jobs (id, name, payload, priority, status, attempts, max_attempts, run_at, created_at)
      VALUES (?, ?, ?, ?, 'pending', 0, ?, ?, ?)
    `);

    const insertDep = this.db.prepare(`
      INSERT INTO job_dependencies (job_id, depends_on_job_id)
      VALUES (?, ?)
    `);

    // In node:sqlite DatabaseSync, there is no direct db.transaction() helper.
    // We execute BEGIN/COMMIT manually.
    try {
      this.db.exec('BEGIN IMMEDIATE TRANSACTION');

      insertJob.run(id, name, JSON.stringify(payload), priority, maxAttempts, runAt, now);

      for (const depId of dependencies) {
        insertDep.run(id, depId);
      }

      this.db.exec('COMMIT');
      this.notifyChange();
      return id;
    } catch (err) {
      this.db.exec('ROLLBACK');
      throw err;
    }
  }

  /**
   * Fetches the next eligible job and locks it with a visibility lease.
   */
  fetchNextJob(workerId, visibilityTimeoutMs = 15000) {
    const now = Date.now();

    // Query for next eligible job:
    // 1. status is 'pending' OR status is 'processing' but lease expired
    // 2. run_at is in the past
    // 3. All dependencies are status = 'completed'
    const selectQuery = `
      SELECT j.* FROM jobs j
      WHERE (j.status = 'pending' OR (j.status = 'processing' AND j.locked_at < ?))
        AND j.run_at <= ?
        AND NOT EXISTS (
          SELECT 1 FROM job_dependencies d
          JOIN jobs parent ON d.depends_on_job_id = parent.id
          WHERE d.job_id = j.id AND parent.status != 'completed'
        )
      ORDER BY j.priority DESC, j.run_at ASC, j.created_at ASC
      LIMIT 1
    `;

    const updateQuery = `
      UPDATE jobs
      SET status = 'processing',
          locked_at = ?,
          locked_by = ?,
          attempts = attempts + 1
      WHERE id = ?
    `;

    try {
      this.db.exec('BEGIN IMMEDIATE TRANSACTION');

      const stmtSelect = this.db.prepare(selectQuery);
      const job = stmtSelect.get(now - visibilityTimeoutMs, now);

      if (!job) {
        this.db.exec('COMMIT');
        return null;
      }

      const stmtUpdate = this.db.prepare(updateQuery);
      stmtUpdate.run(now, workerId, job.id);

      // Fetch the updated job state to return
      const stmtFetch = this.db.prepare('SELECT * FROM jobs WHERE id = ?');
      const updatedJob = stmtFetch.get(job.id);

      this.db.exec('COMMIT');
      this.notifyChange();
      return {
        ...updatedJob,
        payload: JSON.parse(updatedJob.payload)
      };
    } catch (err) {
      this.db.exec('ROLLBACK');
      throw err;
    }
  }

  /**
   * Extends the lease of an actively running job (heartbeat).
   */
  heartbeat(jobId, workerId) {
    const now = Date.now();
    const stmt = this.db.prepare(`
      UPDATE jobs
      SET locked_at = ?
      WHERE id = ? AND locked_by = ? AND status = 'processing'
    `);
    const info = stmt.run(now, jobId, workerId);
    if (info.changes > 0) {
      this.notifyChange();
      return true;
    }
    return false;
  }

  /**
   * Marks a job as completed.
   */
  completeJob(jobId, workerId) {
    const now = Date.now();
    const stmt = this.db.prepare(`
      UPDATE jobs
      SET status = 'completed',
          completed_at = ?,
          locked_at = NULL,
          locked_by = NULL
      WHERE id = ? AND locked_by = ? AND status = 'processing'
    `);
    const info = stmt.run(now, jobId, workerId);
    if (info.changes > 0) {
      this.notifyChange();
      return true;
    }
    return false;
  }

  /**
   * Marks a job as failed, triggers backoff or moves to DLQ.
   */
  failJob(jobId, errorMsg, workerId) {
    try {
      this.db.exec('BEGIN IMMEDIATE TRANSACTION');

      const stmtGet = this.db.prepare('SELECT attempts, max_attempts FROM jobs WHERE id = ?');
      const job = stmtGet.get(jobId);

      if (!job) {
        this.db.exec('COMMIT');
        return false;
      }

      const isDead = job.attempts >= job.max_attempts;
      if (isDead) {
        // Move to DLQ (Dead Letter Queue status = 'dead')
        const stmtDLQ = this.db.prepare(`
          UPDATE jobs
          SET status = 'dead',
              last_error = ?,
              locked_at = NULL,
              locked_by = NULL
          WHERE id = ?
        `);
        stmtDLQ.run(errorMsg, jobId);
      } else {
        // Exponential backoff
        const backoffMs = Math.pow(2, job.attempts) * 1000;
        const runAt = Date.now() + backoffMs;
        const stmtRetry = this.db.prepare(`
          UPDATE jobs
          SET status = 'pending',
              run_at = ?,
              last_error = ?,
              locked_at = NULL,
              locked_by = NULL
          WHERE id = ?
        `);
        stmtRetry.run(runAt, errorMsg, jobId);
      }

      this.db.exec('COMMIT');
      this.notifyChange();
      return true;
    } catch (err) {
      this.db.exec('ROLLBACK');
      throw err;
    }
  }

  /**
   * Replays a dead job by moving it back to pending status.
   */
  replayDeadLetter(jobId) {
    const stmt = this.db.prepare(`
      UPDATE jobs
      SET status = 'pending',
          attempts = 0,
          run_at = ?,
          last_error = NULL,
          locked_at = NULL,
          locked_by = NULL
      WHERE id = ? AND status = 'dead'
    `);
    const info = stmt.run(Date.now(), jobId);
    if (info.changes > 0) {
      this.notifyChange();
      return true;
    }
    return false;
  }

  /**
   * Get ledger status for a job (to prove idempotency).
   */
  getIdempotencyLedger(jobId) {
    const stmt = this.db.prepare('SELECT * FROM idempotency_ledger WHERE job_id = ?');
    return stmt.all(jobId);
  }

  /**
   * Log an idempotent step.
   */
  recordIdempotentStep(jobId, step, metadata = {}) {
    const stmt = this.db.prepare(`
      INSERT OR IGNORE INTO idempotency_ledger (job_id, step, metadata, created_at)
      VALUES (?, ?, ?, ?)
    `);
    const info = stmt.run(jobId, step, JSON.stringify(metadata), Date.now());
    return info.changes > 0; // True if step was successfully recorded now (wasn't double-applied)
  }

  /**
   * Retrieves stats for the queue dashboard.
   */
  getStats() {
    const counts = this.db.prepare(`
      SELECT status, COUNT(*) as count FROM jobs GROUP BY status
    `).all();

    const inFlight = this.db.prepare(`
      SELECT COUNT(*) as count FROM jobs WHERE status = 'processing'
    `).get().count;

    const allJobs = this.db.prepare(`
      SELECT id, name, priority, status, attempts, max_attempts, run_at, locked_at, locked_by, last_error, created_at, completed_at
      FROM jobs
      ORDER BY created_at DESC
      LIMIT 100
    `).all().map(j => ({ ...j, payload: undefined })); // Exclude large payload to keep stat queries small

    const dependencies = this.db.prepare(`
      SELECT * FROM job_dependencies
    `).all();

    const stats = {
      pending: 0,
      processing: 0,
      completed: 0,
      failed: 0,
      dead: 0,
      inFlight,
      jobs: allJobs,
      dependencies
    };

    for (const row of counts) {
      stats[row.status] = row.count;
    }

    return stats;
  }

  /**
   * Clean up database completely (useful for tests).
   */
  clearAll() {
    this.db.exec('DELETE FROM job_dependencies');
    this.db.exec('DELETE FROM idempotency_ledger');
    this.db.exec('DELETE FROM jobs');
    this.notifyChange();
  }
}

export const queueEngine = new QueueEngine();
