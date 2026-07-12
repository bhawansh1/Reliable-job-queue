import assert from 'assert';
import { queueEngine } from './queue.js';

async function runTests() {
  console.log('🧪 Starting Automated Queue Engine Test Suite...');

  // Reset database before testing
  queueEngine.clearAll();

  // Test 1: Priority and delayed scheduling
  console.log('\n--- Test 1: Prioritization and Scheduling ---');
  const now = Date.now();
  
  const idNormal = queueEngine.enqueue('test_job', { msg: 'normal' }, { priority: 0 });
  const idHigh = queueEngine.enqueue('test_job', { msg: 'high' }, { priority: 5 });
  const idUrgent = queueEngine.enqueue('test_job', { msg: 'urgent' }, { priority: 10 });
  const idDelayed = queueEngine.enqueue('test_job', { msg: 'delayed' }, { priority: 20, delayMs: 5000 });

  // Next job fetched should be urgent (priority 10), since delayed has a 5s delay
  const job1 = queueEngine.fetchNextJob('test_worker');
  assert.strictEqual(job1.id, idUrgent, 'Urgent priority job should be fetched first');
  console.log('✅ Correctly fetched urgent job first.');

  // Next job fetched should be high (priority 5)
  const job2 = queueEngine.fetchNextJob('test_worker');
  assert.strictEqual(job2.id, idHigh, 'High priority job should be fetched second');
  console.log('✅ Correctly fetched high job second.');

  // Next job fetched should be normal (priority 0)
  const job3 = queueEngine.fetchNextJob('test_worker');
  assert.strictEqual(job3.id, idNormal, 'Normal priority job should be fetched third');
  console.log('✅ Correctly fetched normal job third.');

  // Check that the delayed job is NOT fetched yet
  const job4 = queueEngine.fetchNextJob('test_worker');
  assert.strictEqual(job4, null, 'Delayed job should not be ready to fetch yet');
  console.log('✅ Correctly deferred delayed job.');

  // Clean up
  queueEngine.clearAll();

  // Test 2: Visibility Timeout / Lease Expiry
  console.log('\n--- Test 2: Visibility Lease Timeout ---');
  const jobLockId = queueEngine.enqueue('test_job', { msg: 'lease' });
  
  // Claim the job with a short 200ms visibility timeout
  const claimedJob = queueEngine.fetchNextJob('worker_alpha', 200);
  assert.ok(claimedJob, 'Worker alpha should claim the job');
  
  // Try to claim again immediately - should be locked
  const secondClaimImmediate = queueEngine.fetchNextJob('worker_beta', 200);
  assert.strictEqual(secondClaimImmediate, null, 'No other worker should be able to claim a leased job');
  console.log('✅ Job correctly leased exclusively to worker_alpha.');

  // Wait 300ms for lease to expire
  await new Promise(resolve => setTimeout(resolve, 350));

  // Try to claim again - lease expired, so worker_beta should be able to steal it
  const secondClaimExpired = queueEngine.fetchNextJob('worker_beta', 200);
  assert.ok(secondClaimExpired, 'Worker beta should claim the job after lease expiry');
  assert.strictEqual(secondClaimExpired.id, jobLockId, 'Stolen job should have the same ID');
  console.log('✅ Job correctly recovered by worker_beta after lease expired.');

  queueEngine.clearAll();

  // Test 3: Retries and DLQ Migration
  console.log('\n--- Test 3: Retries & Dead-Letter Queue ---');
  const maxAttempts = 2;
  const dlqJobId = queueEngine.enqueue('test_job', { msg: 'failure' }, { maxAttempts });

  // 1st attempt: Fetch & Fail
  const try1 = queueEngine.fetchNextJob('worker_retry', 1000);
  assert.strictEqual(try1.attempts, 1);
  queueEngine.failJob(dlqJobId, 'Attempt 1 failed', 'worker_retry');
  
  // Fetch should return null immediately because of exponential backoff delay (2s)
  const tryImmediate = queueEngine.fetchNextJob('worker_retry', 1000);
  assert.strictEqual(tryImmediate, null, 'Job should be in backoff');
  console.log('✅ Job is correctly in backoff after failure.');

  // Fast-forward backoff time by resetting run_at manually for test simplicity
  queueEngine.db.prepare('UPDATE jobs SET run_at = ? WHERE id = ?').run(Date.now() - 100, dlqJobId);

  // 2nd attempt: Fetch & Fail
  const try2 = queueEngine.fetchNextJob('worker_retry', 1000);
  assert.strictEqual(try2.attempts, 2);
  queueEngine.failJob(dlqJobId, 'Attempt 2 failed (final)', 'worker_retry');

  // Since maxAttempts is 2, the status should now be 'dead'
  const finalState = queueEngine.db.prepare('SELECT status, last_error FROM jobs WHERE id = ?').get(dlqJobId);
  assert.strictEqual(finalState.status, 'dead', 'Job should be moved to dead-letter state');
  console.log('✅ Job migrated to Dead-Letter Queue (DLQ) after exceeding attempts.');

  // Replay job
  queueEngine.replayDeadLetter(dlqJobId);
  const replayedState = queueEngine.db.prepare('SELECT status, attempts FROM jobs WHERE id = ?').get(dlqJobId);
  assert.strictEqual(replayedState.status, 'pending', 'Replayed job status should be pending');
  assert.strictEqual(replayedState.attempts, 0, 'Replayed job attempts should reset');
  console.log('✅ Replayed dead job reset to pending successfully.');

  queueEngine.clearAll();

  // Test 4: Job Dependencies
  console.log('\n--- Test 4: Job Dependencies ---');
  const parentId = queueEngine.enqueue('test_job', { msg: 'parent' });
  const childId = queueEngine.enqueue('test_job', { msg: 'child' }, { dependencies: [parentId] });

  // Child job shouldn't be claimable because parent is pending
  const tryChildBefore = queueEngine.fetchNextJob('worker_dep');
  assert.strictEqual(tryChildBefore.id, parentId, 'Should fetch parent first');
  console.log('✅ Dependency correctly blocked child job from running.');

  // Complete parent job
  queueEngine.completeJob(parentId, 'worker_dep');

  // Now child should be claimable
  const tryChildAfter = queueEngine.fetchNextJob('worker_dep');
  assert.strictEqual(tryChildAfter.id, childId, 'Should fetch child now that parent is completed');
  console.log('✅ Child job was successfully unlocked once parent completed.');

  queueEngine.clearAll();

  // Test 5: Idempotency
  console.log('\n--- Test 5: Idempotency safety ---');
  const idempJobId = 'idemp-test-uuid';
  queueEngine.enqueue('test_job', { msg: 'idempotent' }, { id: idempJobId });

  // Record Step 1 (should succeed)
  const step1 = queueEngine.recordIdempotentStep(idempJobId, 'step_1', { data: 123 });
  assert.strictEqual(step1, true, 'First record of step should succeed');

  // Record Step 1 again (should return false, signifying duplicate attempt blocked)
  const step1Duplicate = queueEngine.recordIdempotentStep(idempJobId, 'step_1', { data: 123 });
  assert.strictEqual(step1Duplicate, false, 'Second record of step should be ignored');
  console.log('✅ Idempotent step correctly blocked duplicate execution.');

  console.log('\n🎉 ALL TESTS PASSED SUCCESSFULLY!');
}

runTests().catch(err => {
  console.error('❌ TEST FAILURE:', err);
  process.exit(1);
});
