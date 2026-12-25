const MAX_ATTEMPTS = 3;
const DAY_MS = 24 * 60 * 60 * 1000;

const utcDay = ms => Math.floor(ms / DAY_MS);

export function createQueue({ dailyLimit, publish }) {
  const jobs = [];
  const lastFailedAt = new Map(); // job id -> `now` of its latest failed attempt
  let nextId = 1;
  let lastPass = null; // null = no pass is running or waiting

  function enqueue({ workspaceId, requestId, destination, scheduledAt }) {
    // FIX 1: also match workspaceId, so two workspaces can use the same requestId.
    const existing = jobs.find(
      job => job.workspaceId === workspaceId && job.requestId === requestId,
    );
    if (existing) return { ...existing };

    const job = {
      id: String(nextId++),
      workspaceId,
      requestId,
      destination,
      scheduledAt,
      status: 'queued',
      attempts: 0,
      sentAt: null,
      lastError: null,
    };
    jobs.push(job);
    return { ...job };
  }

  function cancel(id) {
    const job = jobs.find(row => row.id === id);
    if (job?.status !== 'queued') return false;
    job.status = 'cancelled';
    return true;
  }

  function list() {
    return jobs.map(job => ({ ...job }));
  }

  // Linear scan per job: fine in memory, keep a per-workspace/day counter if the list grows large.
  // FIX 4: count sends per workspace and per UTC day, not all sends ever made.
  function hasCapacity(workspaceId, now) {
    const sentToday = jobs.filter(
      job =>
        job.status === 'sent' &&
        job.workspaceId === workspaceId &&
        utcDay(job.sentAt) === utcDay(now),
    ).length;
    return sentToday < dailyLimit;
  }

  async function runPass(now) {
    const due = jobs
      // FIX 2: `<=` instead of `<`, so a job scheduled exactly at `now` is due.
      // FIX 3: only queued jobs are eligible, so cancelled jobs are never published.
      .filter(job => job.status === 'queued' && job.scheduledAt <= now)
      // FIX 9: a call with an earlier `now` must not retry a failure from a later one.
      .filter(job => !(lastFailedAt.get(job.id) > now))
      .sort((a, b) => a.scheduledAt - b.scheduledAt || Number(a.id) - Number(b.id));

    for (const job of due) {
      // FIX 3: recheck, the job may have been cancelled while an earlier one was publishing.
      // FIX 5: `continue` instead of `return`, so one full workspace does not stop the others.
      if (job.status !== 'queued' || !hasCapacity(job.workspaceId, now)) continue;

      // FIX 10: mark as sending before publishing, so cancel() returns false from here on.
      job.status = 'sending';
      job.attempts += 1;
      try {
        await publish({ ...job });
        job.status = 'sent';
        job.sentAt = now;
        // FIX 8: clear the error left by an earlier failed attempt.
        job.lastError = null;
      } catch (error) {
        job.lastError = error instanceof Error ? error.message : String(error);
        lastFailedAt.set(job.id, now);
        // FIX 6: `>=` instead of `>`, so the job fails on attempt 3, not 4.
        // FIX 7: no rethrow, so one failed job does not stop the rest of the pass.
        job.status = job.attempts >= MAX_ATTEMPTS ? 'failed' : 'queued';
      }
    }
  }

  // FIX 9: prevent duplicate publishes and quota overruns when calls overlap.
  // Overlapping calls run one after another, in call order. Each still runs its own full pass.
  async function processDue(now) {
    const previousPass = lastPass;
    const { promise, resolve: finishPass } = Promise.withResolvers();
    lastPass = promise;
    try {
      if (previousPass) await previousPass;
      await runPass(now);
    } finally {
      // Only the last call in line may mark the queue as idle.
      if (lastPass === promise) lastPass = null;
      finishPass();
    }
  }

  return { enqueue, cancel, list, processDue };
}
