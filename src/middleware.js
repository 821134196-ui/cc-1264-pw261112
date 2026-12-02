/**
 * Middleware shape used by both executors and the demo.
 *
 * A job is middleware over a synthetic request. It does some local CPU work,
 * consults a "remote" service (whose latency we control), then does more local
 * work and returns the transformed request.
 *
 * The important detail: `external()` is injected. The pausable executor passes
 * a connector that wraps it in `ctx.call`, so the worker is released while the
 * remote reply is outstanding. The baseline passes the raw function.
 */

/**
 * A controllable fake external service with a concurrency-independent latency
 * profile and first-class observability.
 */
export class FakeRemote {
  #inFlight = 0;
  #peak = 0;
  #served = 0;
  #latenciesMs;
  #replyDelay;
  #rng;

  /**
   * @param {{latencyMs: number|(() => number), seed?: number}} options
   */
  constructor({ latencyMs, seed = 1 }) {
    this.#latenciesMs = latencyMs;
    this.#rng = mulberry32(seed);
    this.#replyDelay = typeof latencyMs === 'function' ? latencyMs : () => latencyMs;
  }

  get inFlight() {
    return this.#inFlight;
  }
  get peak() {
    return this.#peak;
  }
  get served() {
    return this.#served;
  }

  /**
   * @param {unknown} request
   * @returns {Promise<unknown>}
   */
  call(request) {
    this.#inFlight += 1;
    this.#served += 1;
    this.#peak = Math.max(this.#peak, this.#inFlight);
    const delay = Math.max(0, this.#replyDelay(this.#rng));
    return new Promise((resolve) => {
      setTimeout(() => {
        this.#inFlight -= 1;
        resolve({ echoed: request, at: Date.now() });
      }, delay);
    });
  }
}

export function mulberry32(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/**
 * Build a middleware handler.
 *
 * @param {object} options
 * @param {(req: unknown) => Promise<unknown>} options.external
 * @param {number} [options.cpuMs] simulated non-blocking local work before/after
 * @param {boolean} [options.pausable] when true, use ctx.call (needs it present)
 */
export function makeMiddleware({ external, cpuMs = 0, pausable = false, rng }) {
  const random = rng ?? Math.random;
  return async function middleware(ctx) {
    const req = ctx.job;
    const phase = () => (cpuMs > 0 ? random() * cpuMs : 0);
    await sleep(phase());
    let reply;
    if (pausable && typeof ctx.call === 'function') {
      reply = await ctx.call(() => external(req));
    } else {
      reply = await external(req);
    }
    await sleep(phase());
    return { ok: true, reply, id: req.id };
  };
}

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
