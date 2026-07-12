# ⚙️ Reliable Job Queue Engine with Dead-Letter Recovery (POC)

A production-grade, zero-dependency background job queue engine built from scratch in Node.js, backed by SQLite (using WAL mode for high concurrency), and visualized with a high-fidelity glassmorphism React dashboard. 

Most developers learn how to use APIs like Celery or BullMQ, but not the **underlying engineering**. This Proof-of-Concept is designed to dissect and solve core distributed systems challenges: exactly-once delivery myths, worker crashes, network backoffs, and DAG-based task scheduling.

---

## 🏗️ Architecture & System Design

```mermaid
graph TD
    UI[React Dashboard] <-->|Server-Sent Events / REST| Express[Express Server]
    Express <-->|Database Connections| DB[(SQLite Database WAL Mode)]
    Express <-->|Spawn / Terminate| WP[Worker Thread Pool]
    WP <-->|Fetch, Lock, Complete| DB
```

### 1. The Storage Layer (`server/db.js`)
We use SQLite configured with **Write-Ahead Logging (WAL)**. Unlike standard rollback journals, WAL allows multiple read connections to execute concurrently while a write operation is in progress. We enforce foreign keys and index tables on `(status, run_at)` to support fast retrieval.

### 2. Core Queue Engine (`server/queue.js`)
Handles state management, task schedules, retries, and locking logic:
*   **Atomic Selection & Lease Pattern**: Prevents double-delivery. Next eligible jobs are claimed inside a `BEGIN IMMEDIATE TRANSACTION` which locks the database row.
*   **Visibility Timeout**: When worker $A$ fetches a job, it secures a lease (e.g. 10s). If worker $A$ crashes, the lease expires and worker $B$ reclaims the job.
*   **Exponential Backoff**: Transient errors trigger a retry schedule delayed by $2^{\text{attempts}}$ seconds, preventing retry storms on failing downstream services.
*   **Dead-Letter Queue (DLQ)**: Once a job exceeds `max_attempts`, its status changes to `dead`. It stays in isolation to prevent lockups and can be replayed manually via the UI.

### 3. Worker Threads Pool (`server/workers.js` & `worker-thread.js`)
*   Workers run as physical Node.js `worker_threads` rather than simple async event loop loops.
*   Each worker periodically sends **Heartbeats** to the database to extend its active lease on a running job.
*   The dashboard allows you to forcefully call `worker.terminate()`, simulating a hardware/server crash mid-job.

---

## 💡 Key Distributed System Concepts Demonstrated

### 🛡️ 1. Idempotency & Partial Failure Recovery
A major myth is "exactly-once delivery." In reality, workers crash, connections drop, and networks fail. Systems must be designed for **At-Least-Once delivery** combined with **Idempotent job execution**.

We demonstrate this with the `idempotent_payment` job:
*   **Step 1:** Validate accounts (Read-only, naturally idempotent).
*   **Step 2:** Deduct balance from Alice. Before executing, the worker attempts to write a record to the `idempotency_ledger` table. If the write succeeds, the step runs. If it fails (due to primary key conflict), it is skipped.
*   **Step 3:** Credit balance to Bob (also ledger-guaranteed).
*   *If the worker crashes between Step 2 and Step 3, the next worker checks the ledger, detects Step 2 was already completed, skips it, and successfully runs Step 3, preventing double-deductions.*

### 🕸️ 2. Directed Acyclic Graph (DAG) Job Dependencies
Sometimes, Job B can only run after Job A succeeds. Our engine prevents child jobs from being fetched by checking if parent relations in the `job_dependencies` table are completed. The UI visualizes this chain dynamically.

---

## 🚦 Quick Start

### Prerequisites
*   Node.js v22.19.0+ (utilizing the native, zero-dependency `node:sqlite` module).

### Installation
Clone the repository and install dependencies at the root:
```bash
# Installs backend, frontend, and concurrent runner utilities
npm install
npm install --prefix server
npm install --prefix frontend
```

### Running the Development Environment
Start the Express server (port 5000) and the React Vite dev server (port 5173) concurrently:
```bash
npm run dev
```
Open your browser and navigate to: **[http://localhost:5173](http://localhost:5173)**

---

## 🎮 Walkthrough: Manual Testing Scenarios

Use the React Dashboard to simulate production errors:

### Scenario A: Worker Crash Recovery & Idempotency Check
1.  Under **Enqueue Test Job**, select **Idempotent Fund Transfer (Crash Test)**.
2.  Ensure **"Crash Worker right after Step 2"** is checked.
3.  Click **Dispatch to Queue**.
4.  Watch the **Live Execution Timeline** logs. You will see the worker start and output:
    `Step 2: Successfully deducted $150 from Alice.` followed by a warning that it has entered a critical stage.
5.  In the **Worker Pool** panel, locate the busy worker and click **Kill** (physically terminating the thread mid-job).
6.  *Observe:* The job stays in the database ledger in a `processing` state.
7.  Wait **10 seconds** (the visibility timeout). 
8.  Another worker will automatically reclaim the orphaned job. In the logs, verify that it outputs:
    `Step 2: Balance was ALREADY deducted on previous run. Skipping to avoid double-deduction (Idempotent safety).`
9.  The job finishes Step 3 and completes safely.

### Scenario B: Dependency Graph (DAG) Execution
1.  Click the green **Trigger Dependency Chain** button in the header.
2.  Switch the tab view to the **Dependency DAG Visualizer**.
3.  Observe three jobs (Pre-Auth -> Billing -> Email) connected by curves.
4.  Watch them execute sequentially in real-time. Child tasks remain blocked until parent tasks turn green.

### Scenario C: Retry Backoff & Dead-Letter Queue
1.  Select **Hard Failure (DB Constraints Error)**, set **Max Retries** to `2`.
2.  Click **Dispatch**.
3.  The job fails immediately. After 2 unsuccessful attempts, the job is labeled `DEAD` and isolated.
4.  The DLQ counter increments. In the ledger, click **Replay** next to the dead job to reset and re-run it.
