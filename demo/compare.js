#!/usr/bin/env node
/**
 * Comparative demo: synchronous (worker-holding) vs pausable (re-borrowing).
 *
 * Workload: a burst of slow jobs (each waits on a simulated external service),
 * then a small batch of fast jobs arrives while the slow round-trips are still
 * outstanding. The question is whether the fast batch makes progress.
 *
 * Run: node demo/compare.js
 */

import { Executor } from '../src/executor.js';
import { FakeRemote, makeMiddleware, sleep } from '../src/middleware.js';
import { SyncExecutor } from '../src/sync-executor.js';

const WORKERS = 2;
const SLOW_JOBS = 6;
const FAST_JOBS = 4;
const SLOW_LATENCY_MS = 120;

function row(name, value) {
  return `${name.padEnd(34)} ${value}`;
}

async function runBaseline() {
  // SyncExecutor holds a worker for the whole external round-trip.
  const remote = new FakeRemote({ latencyMs: SLOW_LATENCY_MS });
  const ex = new SyncExecutor({ workers: WORKERS, maxQueued: 10_000 });
  const handler = makeMiddleware({ external: (r) => remote.call(r), pausable: false });

  const t0 = performance.now();
  const slow = Array.from({ length: SLOW_JOBS }, (_, id) =>
    ex.submit({ id: `slow-${id}` }, handler),
  );
  await sleep(5);

  const fastStart = performance.now();
  await Promise.all(
    Array.from({ length: FAST_JOBS }, (_, id) =>
      ex.submit({ id: `fast-${id}` }, async () => ({ ok: true })),
    ),
  );
  const fastMs = performance.now() - fastStart;
  await Promise.all(slow);
  const totalMs = performance.now() - t0;

  return { fastMs, totalMs, stats: ex.stats, peak: remote.peak };
}

async function runPausable() {
  const remote = new FakeRemote({ latencyMs: SLOW_LATENCY_MS });
  const ex = new Executor({ workers: WORKERS, maxPending: 64, waitTimeoutMs: 5_000 });
  const handler = makeMiddleware({ external: (r) => remote.call(r), pausable: true });

  const t0 = performance.now();
  const slow = Array.from({ length: SLOW_JOBS }, (_, id) =>
    ex.submit({ id: `slow-${id}` }, handler),
  );
  await sleep(5);

  const fastStart = performance.now();
  await Promise.all(
    Array.from({ length: FAST_JOBS }, (_, id) =>
      ex.submit({ id: `fast-${id}` }, async () => ({ ok: true })),
    ),
  );
  const fastMs = performance.now() - fastStart;
  await Promise.all(slow);
  const totalMs = performance.now() - t0;
  const stats = ex.stats;
  await ex.close();

  return { fastMs, totalMs, stats, peak: remote.peak };
}

const baseline = await runBaseline();
const pausable = await runPausable();

console.log('\nWorkload');
console.log(row('workers', WORKERS));
console.log(row('slow jobs (each blocks on a reply)', SLOW_JOBS));
console.log(row('slow reply latency', `${SLOW_LATENCY_MS}ms`));
console.log(row('fast jobs arriving mid-flight', FAST_JOBS));

console.log('\nFast-batch completion (lower is better)');
console.log(row('sync (worker held during wait)', `${baseline.fastMs.toFixed(1)}ms`));
console.log(row('pausable (worker re-borrowed)', `${pausable.fastMs.toFixed(1)}ms`));
const improvement = baseline.fastMs / Math.max(pausable.fastMs, 0.1);
console.log(row('speedup', `${improvement.toFixed(1)}x`));

console.log('\nWhole-batch completion');
console.log(row('sync total', `${baseline.totalMs.toFixed(1)}ms`));
console.log(row('pausable total', `${pausable.totalMs.toFixed(1)}ms`));

console.log('\nBounded-resource stats');
console.log(row('pausable peak parked replies', pausable.stats.maxPending));
console.log(row('pausable max workers busy', pausable.stats.maxActive));
console.log(row('pausable late replies dropped', pausable.stats.lateDropped));
console.log(row('pausable admission queue peak', pausable.stats.maxQueued));
console.log(row('sync max workers busy', baseline.stats.maxActive));

const ok = pausable.fastMs < baseline.fastMs * 0.5;
console.log(
  `\n${ok ? 'PASS' : 'FAIL'}: fast jobs retain progress during the slow burst ` +
    `(${pausable.fastMs.toFixed(1)}ms vs ${baseline.fastMs.toFixed(1)}ms).\n`,
);
process.exitCode = ok ? 0 : 1;
