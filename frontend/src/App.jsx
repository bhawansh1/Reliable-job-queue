import React, { useState, useEffect, useRef } from 'react';
import './App.css';

function App() {
  const [stats, setStats] = useState({
    pending: 0,
    processing: 0,
    completed: 0,
    failed: 0,
    dead: 0,
    inFlight: 0,
    jobs: [],
    dependencies: []
  });
  const [workers, setWorkers] = useState([]);
  const [logs, setLogs] = useState([]);
  const [activeTab, setActiveTab] = useState('jobs'); // 'jobs' | 'dag'

  // Job Form States
  const [jobType, setJobType] = useState('simple_success');
  const [priority, setPriority] = useState(0);
  const [delaySec, setDelaySec] = useState(0);
  const [maxAttempts, setMaxAttempts] = useState(3);

  // Payment Job States
  const [paymentAmount, setPaymentAmount] = useState(150);
  const [shouldCrash, setShouldCrash] = useState(true);

  const terminalEndRef = useRef(null);

  // Connect to SSE Events on Mount
  useEffect(() => {
    const eventSource = new EventSource('http://localhost:5000/api/events');

    eventSource.addEventListener('state', (event) => {
      const data = JSON.parse(event.data);
      setStats(data.stats);
      setWorkers(data.workers);
    });

    eventSource.addEventListener('log', (event) => {
      const logEntry = JSON.parse(event.data);
      setLogs((prev) => [...prev.slice(-150), logEntry]); // Cap at 150 logs
    });

    eventSource.onerror = (err) => {
      console.error("SSE Error:", err);
      eventSource.close();
    };

    return () => {
      eventSource.close();
    };
  }, []);

  // Auto-scroll logs terminal
  useEffect(() => {
    if (terminalEndRef.current) {
      terminalEndRef.current.scrollIntoView({ behavior: 'smooth' });
    }
  }, [logs]);

  // Actions
  const handleEnqueue = async (e) => {
    e.preventDefault();
    let payload = {};
    if (jobType === 'idempotent_payment') {
      payload = {
        amount: paymentAmount,
        sourceAccount: 'Alice',
        targetAccount: 'Bob',
        shouldCrashAfterStep2: shouldCrash
      };
    } else {
      payload = { message: `Simulated task running at ${new Date().toLocaleTimeString()}` };
    }

    await fetch('http://localhost:5000/api/jobs', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        name: jobType,
        payload,
        priority: parseInt(priority),
        delayMs: parseInt(delaySec) * 1000,
        maxAttempts: parseInt(maxAttempts)
      })
    });
  };

  const handleTriggerChain = async () => {
    // Creates a DAG dependency chain: Job A (Email Check) -> Job B (Process Billing) -> Job C (Send Invoice)
    const enqueueJob = async (name, payload, deps = []) => {
      const res = await fetch('http://localhost:5000/api/jobs', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ name, payload, dependencies: deps, maxAttempts: 3 })
      });
      const data = await res.json();
      return data.jobId;
    };

    try {
      const jobAId = await enqueueJob('simple_success', { message: 'Chain Step 1: Pre-authorization validation.' });
      const jobBId = await enqueueJob('flaky_success', { message: 'Chain Step 2: Payment invoice generation.' }, [jobAId]);
      await enqueueJob('simple_success', { message: 'Chain Step 3: Confirmation email dispatched.' }, [jobBId]);
    } catch (err) {
      console.error(err);
    }
  };

  const handleReplay = async (id) => {
    await fetch(`http://localhost:5000/api/jobs/${id}/replay`, { method: 'POST' });
  };

  const handleSpawnWorker = async () => {
    await fetch('http://localhost:5000/api/workers/spawn', { method: 'POST' });
  };

  const handleKillWorker = async (id) => {
    await fetch(`http://localhost:5000/api/workers/${id}/kill`, { method: 'POST' });
  };

  const handleClearQueue = async () => {
    if (window.confirm("Are you sure you want to clear the queue and reset the ledger?")) {
      await fetch('http://localhost:5000/api/clear', { method: 'POST' });
      setLogs([]);
    }
  };

  // DAG Layout Coordinates Generator
  const renderDAG = () => {
    const { jobs = [], dependencies = [] } = stats;
    if (jobs.length === 0) return <div style={{ color: 'var(--text-muted)' }}>No jobs currently in database.</div>;

    // Build dependency map
    const adjList = {};
    const inDegree = {};
    jobs.forEach(j => {
      adjList[j.id] = [];
      inDegree[j.id] = 0;
    });

    dependencies.forEach(d => {
      if (adjList[d.depends_on_job_id]) {
        adjList[d.depends_on_job_id].push(d.job_id);
      }
      inDegree[d.job_id] = (inDegree[d.job_id] || 0) + 1;
    });

    // Compute topological layers
    const layers = {};
    const visited = {};

    const computeLayer = (jobId) => {
      if (visited[jobId] !== undefined) return visited[jobId];

      const parentDeps = dependencies.filter(d => d.job_id === jobId);
      if (parentDeps.length === 0) {
        visited[jobId] = 0;
        return 0;
      }

      let maxParentLayer = -1;
      parentDeps.forEach(d => {
        maxParentLayer = Math.max(maxParentLayer, computeLayer(d.depends_on_job_id));
      });

      visited[jobId] = maxParentLayer + 1;
      return maxParentLayer + 1;
    };

    jobs.forEach(j => computeLayer(j.id));

    // Group by layers
    const layerGroups = {};
    jobs.forEach(j => {
      const l = visited[j.id] || 0;
      if (!layerGroups[l]) layerGroups[l] = [];
      layerGroups[l].push(j);
    });

    // Layout configuration
    const colWidth = 220;
    const rowHeight = 80;
    const paddingX = 40;
    const paddingY = 40;

    const nodeCoords = {};
    const svgWidth = Math.max(3, Object.keys(layerGroups).length) * colWidth + paddingX * 2;

    let maxLayerSize = 0;
    Object.keys(layerGroups).forEach(l => {
      maxLayerSize = Math.max(maxLayerSize, layerGroups[l].length);
    });
    const svgHeight = maxLayerSize * rowHeight + paddingY * 2;

    // Generate node coordinates
    Object.keys(layerGroups).forEach(layer => {
      const group = layerGroups[layer];
      const startY = (svgHeight - (group.length * rowHeight)) / 2;
      group.forEach((job, index) => {
        nodeCoords[job.id] = {
          x: paddingX + layer * colWidth,
          y: startY + index * rowHeight + rowHeight / 2,
          job
        };
      });
    });

    // Render node badge borders
    const getStatusColor = (status) => {
      switch (status) {
        case 'pending': return 'var(--color-warning)';
        case 'processing': return 'var(--color-primary)';
        case 'completed': return 'var(--color-success)';
        case 'dead': return 'var(--color-danger)';
        default: return 'var(--text-muted)';
      }
    };

    return (
      <div className="dag-container">
        <svg className="dag-svg" width={svgWidth} height={svgHeight}>
          {/* Render edges */}
          {dependencies.map((dep, idx) => {
            const start = nodeCoords[dep.depends_on_job_id];
            const end = nodeCoords[dep.job_id];
            if (!start || !end) return null;

            // Draw a beautiful bezier curve between columns
            const dx = end.x - start.x;
            const pathData = `M ${start.x + 130} ${start.y} C ${start.x + 130 + dx / 2} ${start.y}, ${start.x + 130 + dx / 2} ${end.y}, ${end.x} ${end.y}`;
            const isActive = start.job.status === 'completed' && end.job.status === 'processing';

            return (
              <g key={`edge-${idx}`}>
                <path className={`edge-path ${isActive ? 'active' : ''}`} d={pathData} />
                <circle cx={end.x} cy={end.y} r="3" fill={isActive ? 'var(--color-primary)' : 'var(--text-muted)'} />
              </g>
            );
          })}

          {/* Render nodes */}
          {Object.keys(nodeCoords).map(jobId => {
            const { x, y, job } = nodeCoords[jobId];
            return (
              <g key={`node-${jobId}`} transform={`translate(${x}, ${y - 25})`}>
                <rect
                  className="node-rect"
                  width="130"
                  height="50"
                  rx="8"
                  fill="rgba(15, 23, 42, 0.95)"
                  stroke={getStatusColor(job.status)}
                  style={{ filter: 'drop-shadow(0px 4px 10px rgba(0,0,0,0.5))' }}
                />
                <text className="node-text" x="12" y="20" fill="white">
                  {job.name.substring(0, 15)}
                </text>
                <text className="node-text" x="12" y="38" fill="var(--text-secondary)" fontSize="9">
                  ID: {job.id.substring(0, 8)} | Att: {job.attempts}/{job.max_attempts}
                </text>

                {/* Priority Indicator */}
                {job.priority > 0 && (
                  <circle cx="118" cy="12" r="5" fill="var(--color-secondary)" />
                )}
              </g>
            );
          })}
        </svg>
      </div>
    );
  };

  return (
    <div className="app-container">
      {/* Header */}
      <header className="header glass-panel">
        <div>
          <h1>⚙️ Reliable Queue Engine</h1>
          <div className="subtitle">Durable lock-lease scheduling & dead-letter recovery demonstration</div>
        </div>
        <div className="header-actions">
          <button className="glow-btn" onClick={handleTriggerChain} style={{ background: 'var(--gradient-success)', boxShadow: '0 0 15px rgba(16, 185, 129, 0.3)' }}>
            ⛓️ Trigger Dependency Chain
          </button>
          <button className="btn-kill" onClick={handleClearQueue} style={{ padding: '10px 16px', borderRadius: '8px' }}>
            🧹 Reset Database
          </button>
        </div>
      </header>

      {/* Metrics Grid */}
      <section className="metrics-grid">
        <div className="metric-card glass-panel pending">
          <span className="metric-label">⏳ Pending / Delayed</span>
          <span className="metric-value">{stats.pending}</span>
        </div>
        <div className="metric-card glass-panel processing">
          <span className="metric-label">⚡ In-Flight (Leased)</span>
          <span className="metric-value">{stats.processing}</span>
        </div>
        <div className="metric-card glass-panel completed">
          <span className="metric-label">✅ Completed</span>
          <span className="metric-value">{stats.completed}</span>
        </div>
        <div className="metric-card glass-panel dead">
          <span className="metric-label">💀 Dead-Letter (DLQ)</span>
          <span className="metric-value">{stats.dead}</span>
        </div>
      </section>

      {/* Sidebar Controls */}
      <aside className="sidebar">
        {/* Active Workers Panel */}
        <div className="glass-panel">
          <div className="card-header">
            <h2>👾 Worker Pool</h2>
            <button className="btn-replay" onClick={handleSpawnWorker}>+ Spawn</button>
          </div>
          <div className="card-body">
            <div className="workers-list">
              {workers.length === 0 ? (
                <div style={{ color: 'var(--text-muted)', fontSize: '0.85rem' }}>No workers online. Spawn one!</div>
              ) : (
                workers.map(w => (
                  <div key={w.id} className="worker-card">
                    <div className="worker-info">
                      <div className="worker-name">
                        <span className={`worker-status-dot ${w.status}`} />
                        {w.id}
                      </div>
                      {w.status === 'busy' ? (
                        <div className="worker-job">
                          Running: {w.currentJobName} ({w.currentJobId?.substring(0, 8)})
                        </div>
                      ) : (
                        <div className="worker-job" style={{ color: 'var(--text-muted)' }}>Idle</div>
                      )}
                    </div>
                    <button className="btn-kill" onClick={() => handleKillWorker(w.id)}>Kill</button>
                  </div>
                ))
              )}
            </div>
          </div>
        </div>

        {/* Enqueue Form Panel */}
        <div className="glass-panel">
          <div className="card-header">
            <h2>📥 Enqueue Test Job</h2>
          </div>
          <div className="card-body">
            <form onSubmit={handleEnqueue}>
              <div className="form-group">
                <label>Job Scenario</label>
                <select className="form-control" value={jobType} onChange={(e) => setJobType(e.target.value)}>
                  <option value="simple_success">Immediate Success (Email Notification)</option>
                  <option value="simple_failure">Hard Failure (DB Constraints Error)</option>
                  <option value="flaky_success">Transient Flaky Retries (Backoff Test)</option>
                  <option value="idempotent_payment">Idempotent Fund Transfer (Crash Test)</option>
                </select>
              </div>

              {jobType === 'idempotent_payment' ? (
                <div className="glass-panel" style={{ padding: '12px', marginBottom: '16px', background: 'rgba(0,0,0,0.2)' }}>
                  <div className="form-group">
                    <label>Transfer Amount ($)</label>
                    <input type="number" className="form-control" value={paymentAmount} onChange={(e) => setPaymentAmount(e.target.value)} />
                  </div>
                  <div className="form-group" style={{ marginBottom: 0 }}>
                    <label className="checkbox-label">
                      <input type="checkbox" checked={shouldCrash} onChange={(e) => setShouldCrash(e.target.checked)} />
                      Crash Worker right after Step 2
                    </label>
                  </div>
                </div>
              ) : (
                <>
                  <div className="form-group">
                    <label>Priority (Higher runs first)</label>
                    <select className="form-control" value={priority} onChange={(e) => setPriority(e.target.value)}>
                      <option value="0">Normal (0)</option>
                      <option value="5">High (5)</option>
                      <option value="10">Urgent (10)</option>
                    </select>
                  </div>

                  <div className="form-group">
                    <label>Delayed Execution (Seconds)</label>
                    <input type="number" className="form-control" min="0" value={delaySec} onChange={(e) => setDelaySec(e.target.value)} />
                  </div>
                </>
              )}

              <div className="form-group">
                <label>Max Retries (DLQ threshold)</label>
                <input type="number" className="form-control" min="1" max="10" value={maxAttempts} onChange={(e) => setMaxAttempts(e.target.value)} />
              </div>

              <button type="submit" className="glow-btn" style={{ width: '100%', justifyContent: 'center' }}>
                🚀 Dispatch to Queue
              </button>
            </form>
          </div>
        </div>
      </aside>

      {/* Main Panel */}
      <main className="dashboard-main">
        {/* Navigation Tabs */}
        <div className="glass-panel" style={{ padding: '6px', borderRadius: '12px', display: 'flex', gap: '8px', maxWidth: 'fit-content' }}>
          <button className="glow-btn" onClick={() => setActiveTab('jobs')} style={{ background: activeTab === 'jobs' ? 'var(--gradient-brand)' : 'transparent', boxShadow: activeTab === 'jobs' ? undefined : 'none' }}>
            📋 Jobs Database
          </button>
          <button className="glow-btn" onClick={() => setActiveTab('dag')} style={{ background: activeTab === 'dag' ? 'var(--gradient-brand)' : 'transparent', boxShadow: activeTab === 'dag' ? undefined : 'none' }}>
            🕸️ Dependency DAG Visualizer
          </button>
        </div>

        {/* Active Content */}
        <div className="glass-panel" style={{ minHeight: '400px', display: 'flex', flexDirection: 'column' }}>
          <div className="card-header">
            <h2>{activeTab === 'jobs' ? 'Jobs Ledger' : 'DAG Execution Layout'}</h2>
          </div>
          <div className="card-body" style={{ flexGrow: 1 }}>
            {activeTab === 'jobs' ? (
              <div className="jobs-table-wrapper">
                <table className="jobs-table">
                  <thead>
                    <tr>
                      <th>Job ID</th>
                      <th>Job Name</th>
                      <th>Priority</th>
                      <th>Status</th>
                      <th>Attempts</th>
                      <th>Scheduled (run_at)</th>
                      <th>Error Info</th>
                      <th>Action</th>
                    </tr>
                  </thead>
                  <tbody>
                    {stats.jobs.length === 0 ? (
                      <tr>
                        <td colSpan="8" style={{ textAlign: 'center', color: 'var(--text-muted)', padding: '24px' }}>
                          No jobs processed yet. Dispatch one on the left panel!
                        </td>
                      </tr>
                    ) : (
                      stats.jobs.map(j => (
                        <tr key={j.id}>
                          <td>{j.id.substring(0, 8)}...</td>
                          <td className="job-name-col">{j.name}</td>
                          <td>{j.priority}</td>
                          <td>
                            <span className={`badge badge-${j.status}`}>
                              {j.status}
                            </span>
                          </td>
                          <td>{j.attempts} / {j.max_attempts}</td>
                          <td>
                            {j.run_at <= Date.now() ? 'Immediate' : new Date(j.run_at).toLocaleTimeString()}
                          </td>
                          <td className="job-err" title={j.last_error}>
                            {j.last_error || '-'}
                          </td>
                          <td>
                            {j.status === 'dead' ? (
                              <button className="btn-replay" onClick={() => handleReplay(j.id)}>Replay</button>
                            ) : '-'}
                          </td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </div>
            ) : (
              renderDAG()
            )}
          </div>
        </div>

        {/* Live Execution Timeline Log Terminal */}
        <div className="glass-panel">
          <div className="card-header">
            <h2>🖥️ Live Execution Timeline</h2>
          </div>
          <div className="card-body">
            <div className="terminal">
              {logs.length === 0 ? (
                <div style={{ color: 'var(--text-muted)' }}>Waiting for worker logs...</div>
              ) : (
                logs.map((log, index) => (
                  <div key={index} className="terminal-line">
                    <span className="terminal-time">[{new Date(log.timestamp).toLocaleTimeString()}]</span>
                    <span className="terminal-worker">{log.workerId}:</span>
                    <span>{log.message}</span>
                  </div>
                ))
              )}
              <div ref={terminalEndRef} />
            </div>
          </div>
        </div>
      </main>
    </div>
  );
}

export default App;
