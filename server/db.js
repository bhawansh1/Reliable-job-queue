import { DatabaseSync } from 'node:sqlite';
import path from 'node:path';
import { fileURLToPath } from 'url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const dbPath = path.join(__dirname, 'queue.db');

const db = new DatabaseSync(dbPath);

// Enable WAL mode for concurrency and enforce foreign keys
db.exec('PRAGMA journal_mode = WAL;');
db.exec('PRAGMA foreign_keys = ON;');

// Initialize tables
db.exec(`
  CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    payload TEXT NOT NULL, -- JSON string
    priority INTEGER DEFAULT 0,
    status TEXT DEFAULT 'pending', -- pending, processing, completed, failed, dead
    attempts INTEGER DEFAULT 0,
    max_attempts INTEGER DEFAULT 5,
    run_at INTEGER NOT NULL, -- Unix timestamp (ms)
    locked_at INTEGER, -- Unix timestamp (ms)
    locked_by TEXT, -- worker ID
    last_error TEXT,
    created_at INTEGER NOT NULL, -- Unix timestamp (ms)
    completed_at INTEGER -- Unix timestamp (ms)
  );

  CREATE TABLE IF NOT EXISTS job_dependencies (
    job_id TEXT NOT NULL,
    depends_on_job_id TEXT NOT NULL,
    PRIMARY KEY (job_id, depends_on_job_id),
    FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE,
    FOREIGN KEY (depends_on_job_id) REFERENCES jobs(id) ON DELETE CASCADE
  );

  CREATE TABLE IF NOT EXISTS idempotency_ledger (
    job_id TEXT NOT NULL,
    step TEXT NOT NULL,
    metadata TEXT,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (job_id, step)
  );
`);

// Add indexes for efficient querying of pending and timed-out jobs
db.exec(`
  CREATE INDEX IF NOT EXISTS idx_jobs_status_run_at ON jobs(status, run_at);
  CREATE INDEX IF NOT EXISTS idx_jobs_locked ON jobs(locked_at) WHERE status = 'processing';
`);

export default db;
