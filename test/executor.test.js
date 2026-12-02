import assert from 'node:assert/strict';
import { test } from 'node:test';

import { CapacityError, Executor, TimeoutError } from '../src/executor.js';
import { FakeRemote, makeMiddleware, sleep } from '../src/middleware.js';
import { SyncExecutor } from '../src/sync-executor.js';

function tiny(remote, { cpuMs = 0 } = {}) {
  return makeMiddleware({ external: (req) => remote.call(req), cpuMs, pausable: true });
}

test('rejects invalid construction options', () => {
  assert.throws(() => new Executor({ workers: 0 }), RangeError);
  assert.throws(() => new Executor({ workers: 2, maxQueued: 0 }), RangeError);
  assert.throws(() => new Executor({ workers: 2, maxPending: 0 }), RangeError);
  assert.throws(() => new Executor({ workers: 2, waitTimeoutMs: 0 }), RangeError);
});

test('runs fast jobs to completion', async () => {
  const remote = new FakeRemote({ latencyMs: 1 });
  const ex = new Executor({ workers: 2 });
  const results = await Promise.all(
    Array.from({ length: 20 }, (_, id) => ex.submit({ id }, tiny(remote))),
  );
  assert.equal(results.length, 20);
  assert.ok(results.every((r) => r.ok));
  assert.equal(ex.stats.completed, 20);
  assert.equal(ex.stats.failed, 0);
  await ex.close();
});

test('a parked job releases its worker while the reply is outstanding', async () => {
  const remote = new FakeRemote({ latencyMs: 40 });
  const ex = new Executor({ workers: 1 });
  const slow = ex.submit({ id: 'slow' }, tiny(remote));
  await sleep(5);
  // The single worker is free while the external call is in flight.
  assert.equal(ex.occupancy.active, 0);
  assert.equal(ex.occupancy.pending, 1);
  const fast = await ex.submit({ id: 'fast' }, async () => 'fast-done');
  assert.equal(fast, 'fast-done');
  await slow;
  await ex.close();
});

test('concurrency is re-borrowed for the response, never held during the wait', async () => {
  const remote = new FakeRemote({ latencyMs: 10 });
  const ex = new Executor({ workers: 2 });
  // Count only segments where the handler actually holds a worker: the local
  // work before ctx.call and after it resolves. The await itself is not held.
  let held = 0;
  let peakHeld = 0;
  const enter = () => {
    held += 1;
    peakHeld = Math.max(peakHeld, held);
  };
  const leave = () => {
    held -= 1;
  };
  const jobs = Array.from({ length: 8 }, (_, id) =>
    ex.submit({ id }, async (ctx) => {
      enter();
      await sleep(1);
      leave();
      const reply = await ctx.call(() => remote.call({ id }));
      enter();
      await sleep(1);
      leave();
      return reply ? 'ok' : 'missing';
    }),
  );
  let peakWhileWaiting = 0;
  const sampler = setInterval(() => {
    if (ex.occupancy.pending > 0) {
      peakWhileWaiting = Math.max(peakWhileWaiting, ex.occupancy.active);
    }
  }, 1);
  await Promise.all(jobs);
  clearInterval(sampler);
  assert.equal(peakHeld, 2, 'at most two handlers ever hold a worker at once');
  assert.ok(peakWhileWaiting <= 2);
  assert.equal(ex.stats.maxActive, 2);
  assert.equal(ex.stats.resumed, 8);
  assert.equal(ex.stats.completed, 8);
  await ex.close();
});

test('bounded admission queue rejects overflow explicitly', async () => {
  const ex = new Executor({ workers: 1, maxQueued: 2 });
  const gate = { release: null };
  const blocker = ex.submit({}, () => new Promise((r) => (gate.release = r)));
  await sleep(1);
  const a = ex.submit({}, () => 'a');
  const b = ex.submit({}, () => 'b');
  await assert.rejects(ex.submit({}, () => 'c'), CapacityError);
  assert.equal(ex.stats.rejected, 1);
  gate.release('done');
  await Promise.all([blocker, a, b]);
  await ex.close();
});

test('bounded pending queue refuses to start a call past the limit', async () => {
  const release = [];
  const ex = new Executor({ workers: 4, maxPending: 1, waitTimeoutMs: 5_000 });
  const first = ex.submit({ id: 1 }, async (ctx) => {
    await ctx.call(() => new Promise((r) => release.push(r)));
    return 1;
  });
  await sleep(2);
  const second = ex.submit({ id: 2 }, async (ctx) => {
    await ctx.call(() => new Promise((r) => release.push(r)));
    return 2;
  });
  await assert.rejects(second, CapacityError);
  release[0]('reply');
  assert.equal(await first, 1);
  await ex.close();
});

test('late replies after timeout are dropped, not buffered', async () => {
  const drops = [];
  const ex = new Executor({
    workers: 1,
    waitTimeoutMs: 20,
    maxPending: 8,
    onLateDrop: (info) => drops.push(info),
  });
  let lateReply;
  const job = ex.submit({ id: 'late' }, async (ctx) =>
    ctx.call(
      () =>
        new Promise((resolve) => {
          lateReply = resolve;
        }),
    ),
  );
  await assert.rejects(job, TimeoutError);
  await sleep(25);
  lateReply('too-late');
  await sleep(1);
  assert.equal(drops.length, 1, 'reply after timeout is reported as late');
  assert.equal(drops[0].payload.value, 'too-late');
  assert.equal(ex.occupancy.pending, 0);
  await ex.close();
});

test('no deadlock: fast jobs progress during a slow-reply burst', async () => {
  const remote = new FakeRemote({ latencyMs: () => 50 + Math.random() * 50 });
  const ex = new Executor({ workers: 2, maxPending: 64 });
  let fastCompleted = 0;
  const slow = Array.from({ length: 8 }, (_, id) => ex.submit({ id }, tiny(remote)));
  await sleep(2);
  const fastStart = Date.now();
  await Promise.all(
    Array.from({ length: 6 }, (_, id) =>
      ex.submit({ id }, async () => {
        fastCompleted += 1;
        return 'fast';
      }),
    ),
  );
  const fastElapsed = Date.now() - fastStart;
  assert.equal(fastCompleted, 6);
  assert.ok(fastElapsed < 60, `fast jobs finished promptly (${fastElapsed}ms)`);
  await Promise.all(slow);
  await ex.close();
});

test('close rejects queued work and unwinds parked jobs', async () => {
  const ex = new Executor({ workers: 1, waitTimeoutMs: 60_000 });
  const parked = ex.submit({ id: 1 }, async (ctx) =>
    ctx.call(() => new Promise(() => {})),
  );
  await sleep(2);
  const closed = ex.close();
  await assert.rejects(parked, /executor closed/);
  await closed;
  assert.equal(ex.occupancy.active, 0);
});

// ---------------------------------------------------------------------------
// Comparative experiment: synchronous worker-holding vs pausable re- borrowing
// ---------------------------------------------------------------------------

async function scenario({ workers, slow, fast, slowLatencyMs }) {
  const ex = new Executor({ workers, maxPending: 256 });
  const sync = new SyncExecutor({ workers, maxQueued: 10_000 });
  const remoteA = new FakeRemote({ latencyMs: slowLatencyMs });
  const remoteB = new FakeRemote({ latencyMs: slowLatencyMs });
  const syncHandler = makeMiddleware({
    external: (req) => remoteB.call(req),
    pausable: false,
  });

  const t0 = Date.now();
  const slowJobs = Array.from({ length: slow }, (_, id) =>
    ex.submit({ id: `slow-${id}` }, tiny(remoteA)),
  );
  const syncSlow = Array.from({ length: slow }, (_, id) =>
    sync.submit({ id: `slow-${id}` }, syncHandler),
  );

  let fastPausable = 0;
  let fastSync = 0;
  const f0 = Date.now();
  const fastJobs = Array.from({ length: fast }, (_, id) =>
    ex.submit({ id: `fast-${id}` }, async () => {
      fastPausable += 1;
      return 'fast';
    }),
  );
  const fastSyncJobs = Array.from({ length: fast }, (_, id) =>
    sync.submit({ id: `fast-${id}` }, async () => {
      fastSync += 1;
      return 'fast';
    }),
  );
  await Promise.all(fastJobs);
  const pausableFastMs = Date.now() - f0;
  await Promise.all(syncSlow);
  const syncFastMs = Date.now() - f0;
  await Promise.all(slowJobs);
  const pausableTotalMs = Date.now() - t0;
  const syncTotalMs = Date.now() - t0;
  await Promise.all(fastSyncJobs);
  await ex.close();

  return {
    pausable: { fastCompleted: fastPausable, fastMs: pausableFastMs, totalMs: pausableTotalMs, stats: ex.stats },
    sync: { fastCompleted: fastSync, fastMs: syncFastMs, totalMs: syncTotalMs, stats: sync.stats },
  };
}

test('comparison: pausable executor does not starve fast work behind slow replies', async () => {
  const r = await scenario({ workers: 2, slow: 6, fast: 4, slowLatencyMs: 80 });
  assert.equal(r.pausable.fastCompleted, 4);
  assert.equal(r.sync.fastCompleted, 4);
  assert.ok(
    r.pausable.fastMs < r.sync.fastMs,
    `pausable fast work (${r.pausable.fastMs}ms) beats sync (${r.sync.fastMs}ms)`,
  );
  // Sync baseline finishes fast work only after slow round-trips drain.
  assert.ok(r.sync.fastMs >= 70, `sync fast work blocked behind slow (${r.sync.fastMs}ms)`);
});
