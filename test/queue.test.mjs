import test from 'node:test';
import assert from 'node:assert/strict';
import { createQueue } from '../queue.mjs';

const NOW = Date.UTC(2027, 0, 5, 12);
const PAST = NOW - 1000; // Default schedule: clearly due, so only the boundary test depends on `<=`.
const NEXT_DAY = Date.UTC(2027, 0, 6);

function setup({ dailyLimit = 10, publish = async () => {} } = {}) {
  const published = [];
  const queue = createQueue({
    dailyLimit,
    publish: async job => {
      published.push(job.requestId);
      await publish(job);
    },
  });
  const add = (requestId, overrides = {}) =>
    queue.enqueue({ workspaceId: 'a', requestId, destination: 'x', scheduledAt: PAST, ...overrides });
  const get = id => queue.list().find(job => job.id === id);
  return { queue, published, add, get };
}

// Publisher that stays pending until the test releases it.
function gate() {
  const { promise, resolve } = Promise.withResolvers();
  return { wait: promise, open: resolve };
}

test('request IDs are unique per workspace, not globally', () => {
  const { queue, add } = setup();
  const a = add('same');
  const b = add('same', { workspaceId: 'b' });
  assert.notEqual(a.id, b.id);
  assert.equal(queue.list().length, 2);
});

test('replay returns the original row, including after send or cancel', async () => {
  const { queue, add } = setup();
  const sent = add('sent');
  await queue.processDue(NOW);
  const cancelled = add('cancelled');
  queue.cancel(cancelled.id);

  for (const [original, status] of [[sent, 'sent'], [cancelled, 'cancelled']]) {
    const replay = add(original.requestId, { destination: 'other', scheduledAt: NOW + 1 });
    assert.equal(replay.id, original.id);
    assert.equal(replay.status, status);
    assert.equal(replay.destination, 'x');
    assert.equal(replay.scheduledAt, PAST);
  }
  assert.equal(queue.list().length, 2);
});

test('a job is due exactly at now, but not one millisecond later', async () => {
  const { queue, published, add } = setup();
  add('exact', { scheduledAt: NOW });
  add('future', { scheduledAt: NOW + 1 });
  await queue.processDue(NOW);
  assert.deepEqual(published, ['exact']);
});

test('publishes by scheduled time, then enqueue order', async () => {
  const { queue, published, add } = setup();
  add('late');
  add('early-1', { scheduledAt: PAST - 10 });
  add('early-2', { scheduledAt: PAST - 10 });
  await queue.processDue(NOW);
  assert.deepEqual(published, ['early-1', 'early-2', 'late']);
});

test('cancelled jobs are never published', async () => {
  const { queue, published, add, get } = setup();
  const job = add('cancelled');
  assert.equal(queue.cancel(job.id), true);
  await queue.processDue(NOW);
  assert.deepEqual(published, []);
  assert.equal(get(job.id).status, 'cancelled');
});

test('a full workspace stays queued while other workspaces continue', async () => {
  const { queue, published, add, get } = setup({ dailyLimit: 1 });
  add('a1');
  const a2 = add('a2');
  add('b1', { workspaceId: 'b' });
  await queue.processDue(NOW);
  assert.deepEqual(published, ['a1', 'b1']);
  assert.equal(get(a2.id).status, 'queued');
});

test('quota reopens at UTC midnight and is counted by send time', async () => {
  const { queue, published, add } = setup({ dailyLimit: 1 });
  add('first');
  add('second');
  await queue.processDue(NOW);
  await queue.processDue(NEXT_DAY - 1);
  assert.deepEqual(published, ['first']);
  await queue.processDue(NEXT_DAY);
  assert.deepEqual(published, ['first', 'second']);
});

test('one rejection neither rejects the pass, blocks other jobs nor uses quota', async () => {
  const { queue, published, add, get } = setup({
    dailyLimit: 1,
    publish: async job => {
      if (job.requestId === 'bad') throw new Error('boom');
    },
  });
  const bad = add('bad');
  const good = add('good');
  await queue.processDue(NOW);
  assert.deepEqual(published, ['bad', 'good']);
  assert.equal(get(good.id).status, 'sent');
  const { status, attempts, lastError } = get(bad.id);
  assert.deepEqual({ status, attempts, lastError }, { status: 'queued', attempts: 1, lastError: 'boom' });
});

test('a job fails terminally on the third attempt', async () => {
  const { queue, published, add, get } = setup({
    publish: async () => {
      throw new Error('boom');
    },
  });
  const job = add('bad');
  const statuses = [];
  for (let i = 0; i < 4; i += 1) {
    await queue.processDue(NOW);
    statuses.push(get(job.id).status);
  }
  assert.deepEqual(statuses, ['queued', 'queued', 'failed', 'failed']);
  assert.equal(published.length, 3);
  assert.equal(get(job.id).attempts, 3);
});

test('a later success clears the old error and counts every attempt', async () => {
  let calls = 0;
  const { queue, add, get } = setup({
    publish: async () => {
      calls += 1;
      if (calls === 1) throw new Error('boom');
    },
  });
  const job = add('flaky');
  await queue.processDue(NOW);
  await queue.processDue(NOW);
  const { status, attempts, lastError } = get(job.id);
  assert.deepEqual({ status, attempts, lastError }, { status: 'sent', attempts: 2, lastError: null });
});

test('overlapping calls never double-publish or exceed the quota', async () => {
  const { wait, open } = gate();
  const { queue, published, add } = setup({ dailyLimit: 2, publish: () => wait });
  add('1');
  add('2');
  add('3');
  const calls = [queue.processDue(NOW), queue.processDue(NOW), queue.processDue(NOW)];
  open();
  await Promise.all(calls);
  assert.deepEqual(published, ['1', '2']);
});

test('an overlapping call runs its own pass and can retry an earlier failure', async () => {
  let calls = 0;
  const { queue, published, add, get } = setup({
    publish: async () => {
      calls += 1;
      if (calls === 1) throw new Error('boom');
    },
  });
  const flaky = add('flaky');
  add('later', { scheduledAt: NOW + 4 });
  await Promise.all([queue.processDue(NOW), queue.processDue(NOW + 5)]);
  assert.deepEqual(published, ['flaky', 'flaky', 'later']);
  assert.equal(get(flaky.id).status, 'sent');
});

test('an overlapping call with an earlier now does not retry the failure', async () => {
  const { queue, published, add, get } = setup({
    publish: async () => {
      throw new Error('boom');
    },
  });
  const job = add('bad');
  await Promise.all([queue.processDue(NOW), queue.processDue(NOW - 1)]);
  assert.deepEqual(published, ['bad']);
  assert.equal(get(job.id).attempts, 1);
  await queue.processDue(NOW);
  assert.equal(get(job.id).attempts, 2);
});

test('a job being published cannot be cancelled, but one still waiting can', async () => {
  const { wait, open } = gate();
  const { queue, published, add, get } = setup({ publish: () => wait });
  const first = add('first');
  const second = add('second');
  const pass = queue.processDue(NOW);
  assert.equal(get(first.id).status, 'sending');
  assert.equal(queue.cancel(first.id), false);
  assert.equal(queue.cancel(second.id), true);
  open();
  await pass;
  assert.deepEqual(published, ['first']);
  assert.equal(get(first.id).status, 'sent');
  assert.equal(get(second.id).status, 'cancelled');
});

test('list returns detached snapshots in enqueue order', () => {
  const { queue, add } = setup();
  add('1');
  add('2', { scheduledAt: PAST - 1 });
  queue.list()[0].status = 'sent';
  assert.deepEqual(queue.list().map(job => [job.requestId, job.status]), [['1', 'queued'], ['2', 'queued']]);
});
