# Findings

All fixes are in `queue.mjs`; the public API is unchanged and there are no new dependencies. Tests are in `test/queue.test.mjs`. Run them with `npm test`.

"Observed" describes the original starter code.

| # | Reproduce | Expected | Observed | Change | Test |
|---|---|---|---|---|---|
| 1 | Enqueue the same `requestId` in workspaces `a` and `b` | Two separate jobs | `b` gets `a`'s job back | Match on `workspaceId` and `requestId` | request IDs are unique per workspace |
| 2 | Process with `now === scheduledAt` | Job is sent | Job is skipped | `<` became `<=` | a job is due exactly at now |
| 3 | Cancel a due job, then process | Never published | Published and marked `sent` | Only `queued` jobs are eligible, rechecked just before publishing | cancelled jobs are never published |
| 4 | Limit 1, send one job, process again the next UTC day | New capacity | Blocked forever: all sends ever, in all workspaces, share one count | Count sends per workspace and UTC day of `sentAt` | quota reopens at UTC midnight |
| 5 | Limit 1, two jobs in `a`, one in `b` | `a1` and `b1` are sent, `a2` waits | The pass stops after `a1` | Per-workspace count, and `continue` instead of `return` | a full workspace stays queued |
| 6 | Publisher always rejects, process repeatedly | `failed` after attempt 3 | `failed` after attempt 4 | `>` became `>=` | a job fails terminally on the third attempt |
| 7 | First job rejects, second is fine | Error recorded, second job sent | `processDue` rejects and the second job is not tried | Record the error and carry on | one rejection neither rejects the pass... |
| 8 | Reject once, then succeed | `lastError` is `null` | Old error remains | Clear it on success | a later success clears the old error |
| 9 | Call `processDue` several times without awaiting | One publish per job, limit respected | Duplicate publishes and quota overrun | Overlapping calls run in order, each with its own full pass. A call with an earlier `now` does not retry a failure from a later one | the three "overlapping call" tests |
| 10 | Cancel a job while its publish is pending | Returns `false` | Returns `true`, then the job becomes `sent` anyway | Set status to `sending` before publishing | a job being published cannot be cancelled |

## Why the tests catch these

I ran the new tests against the original `queue.mjs`, then undid each fix one at a time in the corrected version. Each time, at least one test failed. For cancellation (3) there are two guards, so both had to be removed.

The first version of the cancellation test passed on the original code by accident: its job was scheduled exactly at `now`, so bug 2 hid bug 3. Test jobs are now scheduled in the past by default, and only the boundary test uses `scheduledAt === now`.

## Tradeoffs and cases not covered

- **Overlapping calls are serialized.** This is simple and makes the quota safe, but a slow publisher delays every workspace, and one that never settles blocks later calls. A publisher that awaits `processDue` on the same queue would deadlock. A production version would need a publish timeout, which raises the unknown-outcome problem the brief excludes.
- **Retries never go back in time.** The brief lets an overlapping call for the same or later time retry a failure. I apply the same rule to every call, so a later non-overlapping call with an earlier `now` also skips that job.
- **`processDue` no longer rejects when a publish fails.** I read "recorded" and "other eligible jobs can still run" this way. Callers should check `list()` for errors.
- **Quota is counted by scanning the job list** for each due job. That is fine for a small in-memory queue. With many jobs I would keep a counter per workspace and day.

## Tools

I used Claude Code (AI) to review the starter, write the fixes and tests, and draft this document. The output was checked by running the test suite, running it against the original code, and undoing each fix to confirm a test fails.
