/**
 * Bounded middleware executor with pausable external work.
 *
 * Model
 * -----
 * A fixed pool of `workers` is the only consumer of middleware code. A worker
 * is occupied from the moment it starts a handler until that handler settles.
 * When a handler needs a slow external reply it calls `ctx.call(initiator)`:
 *
 *   1. The initiator is invoked immediately to start the external operation.
 *   2. The worker slot is released right away.
 *   3. The handler suspends on a gate. The external reply only moves the job
 *      into a *resume queue*; the gate is not opened until the dispatcher
 *      grants a fresh worker slot to the job. In other words concurrency is
 *      borrowed for the request and must be re-borrowed for the response.
 *
 * Safety properties, enforced by construction (no polling, no timers that
 * "watch" for starvation):
 *
 *  - At most `workers` handlers execute at once; the dispatcher is the only
 *    place slots are granted.
 *  - Waiting on an external reply never holds a slot. Therefore the state
 *    "all workers are waiting on callbacks while work is queued" cannot be
 *    represented: parked jobs are not workers.
 *  - Resume work has its own bounded queue and is scheduled in a round-robin
 *    with new admissions, so a late-reply flood cannot starve fresh jobs and
 *    a submission flood cannot starve replies.
 *  - `maxQueued` bounds waiting admissions; `maxPending` bounds outstanding
 *    external calls. Both overflow paths reject explicitly. A reply that
 *    arrives after its pending slot was settled (timeout / close) is counted
 *    and dropped, never buffered.
 */

const noop = () => {};

export class CapacityError extends Error {
  constructor(message) {
    super(message);
    this.name = 'CapacityError';
  }
}

export class TimeoutError extends Error {
  constructor(message = 'external reply timed out') {
    super(message);
    this.name = 'TimeoutError';
  }
}

/**
 * @typedef {object} Ctx
 * @property {object} job The submitted payload.
 * @property {(initiator: () => Promise<any>|any) => Promise<any>} call
 *   Start external work, release the worker, and resume only after a fresh
 *   worker slot is granted. Resolves with the reply; rejects on external
 *   failure, timeout, or executor close.
 */

export class Executor {
  #workers;
  #maxQueued;
  #maxPending;
  #waitTimeoutMs;
  #onLateDrop;

  /** @type {object[]} jobs waiting for their first worker slot */
  #admitQueue = [];
  /** @type {object[]} parked jobs whose reply arrived, waiting for a slot */
  #resumeQueue = [];
  /** @type {Set<object>} one record per occupied worker slot */
  #running = new Set();
  /** @type {Map<number, object>} id -> suspended job awaiting external reply */
  #pending = new Map();

  #nextId = 1;
  #nextTicket = 1;
  #drainScheduled = false;
  #preferResume = true;
  #closed = false;
  #closedPromise = null;

  #stats = {
    submitted: 0,
    started: 0,
    completed: 0,
    failed: 0,
    rejected: 0,
    parked: 0,
    resumed: 0,
    timedOut: 0,
    lateDropped: 0,
    maxQueued: 0,
    maxPending: 0,
    maxActive: 0,
  };

  constructor({
    workers,
    maxQueued = 64,
    maxPending = 256,
    waitTimeoutMs = 30_000,
    onLateDrop = noop,
  } = {}) {
    for (const [name, value] of [
      ['workers', workers],
      ['maxQueued', maxQueued],
      ['maxPending', maxPending],
    ]) {
      if (!Number.isInteger(value) || value < 1) {
        throw new RangeError(`${name} must be a positive integer`);
      }
    }
    if (!Number.isFinite(waitTimeoutMs) || waitTimeoutMs <= 0) {
      throw new RangeError('waitTimeoutMs must be a positive finite number');
    }
    this.#workers = workers;
    this.#maxQueued = maxQueued;
    this.#maxPending = maxPending;
    this.#waitTimeoutMs = waitTimeoutMs;
    this.#onLateDrop = onLateDrop;
  }

  get stats() {
    return {
      ...this.#stats,
      waitingAdmissions: this.#admitQueue.length,
      waitingResumes: this.#resumeQueue.length,
      pendingReplies: this.#pending.size,
      activeWorkers: this.#running.size,
    };
  }

  get occupancy() {
    return {
      workers: this.#workers,
      active: this.#running.size,
      queuedAdmissions: this.#admitQueue.length,
      queuedResumes: this.#resumeQueue.length,
      pending: this.#pending.size,
    };
  }

  /**
   * Submit middleware work. The returned promise settles with the handler's
   * final value or error.
   *
   * @template T
   * @param {object} job
   * @param {(ctx: Ctx) => Promise<T>|T} handler
   * @returns {Promise<T>}
   */
  submit(job, handler) {
    if (typeof handler !== 'function') {
      throw new TypeError('handler must be a function');
    }
    if (this.#closed) {
      this.#stats.rejected += 1;
      return Promise.reject(new CapacityError('executor is closed'));
    }
    if (this.#admitQueue.length >= this.#maxQueued) {
      this.#stats.rejected += 1;
      return Promise.reject(
        new CapacityError(`admission queue full (${this.#maxQueued})`),
      );
    }

    let resolve;
    let reject;
    const promise = new Promise((res, rej) => {
      resolve = res;
      reject = rej;
    });

    const entry = {
      id: this.#nextId++,
      job,
      handler,
      resolve,
      reject,
      settled: false,
      suspended: false,
      finalResult: null, // {ok, value} captured if handler settles while parked
      record: null, // current occupied-slot record
      ctx: null,
    };
    entry.ctx = this.#makeCtx(entry);

    this.#stats.submitted += 1;
    this.#admitQueue.push(entry);
    this.#stats.maxQueued = Math.max(this.#stats.maxQueued, this.#admitQueue.length);
    this.#scheduleDrain();
    return promise;
  }

  #makeCtx(entry) {
    const ctx = {
      job: entry.job,
      call: (initiator) => this.#suspend(entry, ctx, initiator),
    };
    return ctx;
  }

  /**
   * Suspend `entry` on an external call and release its worker.
   * @returns {Promise<any>} gate opened only after re-admission.
   */
  #suspend(entry, ctx, initiator) {
    if (entry.settled) {
      return Promise.reject(new Error('job already settled'));
    }
    if (entry.suspended) {
      return Promise.reject(new Error('job is already suspended on a call'));
    }
    if (typeof initiator !== 'function') {
      return Promise.reject(new TypeError('call() requires an initiator function'));
    }
    if (this.#closed) {
      return Promise.reject(new Error('executor is closed'));
    }
    if (this.#pending.size >= this.#maxPending) {
      this.#stats.rejected += 1;
      return Promise.reject(
        new CapacityError(`pending replies full (${this.#maxPending})`),
      );
    }

    // Release the worker before starting the external call, so the reply can
    // never find the pool occupied by the very request that awaits it.
    const record = entry.record;
    if (record) {
      this.#running.delete(record);
      entry.record = null;
    }
    entry.suspended = true;
    this.#stats.parked += 1;
    this.#scheduleDrain();

    let gateResolve;
    let gateReject;
    const gate = new Promise((res, rej) => {
      gateResolve = res;
      gateReject = rej;
    });
    const ticket = {
      id: this.#nextTicket++,
      entry,
      ctx,
      done: false,
      timer: null,
      gateResolve,
      gateReject,
    };

    const finishWaiting = (payload) => {
      if (ticket.done) {
        this.#stats.lateDropped += 1;
        this.#onLateDrop({ id: entry.id, payload });
        return;
      }
      ticket.done = true;
      if (ticket.timer) clearTimeout(ticket.timer);
      ticket.timer = null;
      // The pending slot stays accounted until the job is re-admitted and
      // finally settles. This is what makes `maxPending` bound late replies
      // *and* queued resumes, not just calls still on the wire.
      this.#resumeQueue.push({ entry, ticket, payload });
      this.#scheduleDrain();
    };

    entry.pendingTicketId = ticket.id;
    this.#pending.set(ticket.id, ticket);
    this.#stats.maxPending = Math.max(this.#stats.maxPending, this.#pending.size);

    ticket.timer = setTimeout(() => {
      ticket.timer = null;
      finishWaiting({ error: new TimeoutError() });
      this.#stats.timedOut += 1;
    }, this.#waitTimeoutMs);
    ticket.timer.unref?.();

    let started;
    try {
      started = initiator();
    } catch (error) {
      finishWaiting({ error });
      return gate;
    }
    Promise.resolve(started).then(
      (value) => finishWaiting({ value }),
      (error) => finishWaiting({ error }),
    );
    return gate;
  }

  #scheduleDrain() {
    if (this.#drainScheduled) return;
    this.#drainScheduled = true;
    queueMicrotask(() => {
      this.#drainScheduled = false;
      this.#drain();
    });
  }

  /**
   * The only consumer. Grants slots until the pool is full or both queues are
   * empty. Alternates between resume and admission work so neither side can
   * starve the other.
   */
  #drain() {
    while (this.#running.size < this.#workers) {
      const next = this.#pickNext();
      if (!next) break;
      this.#grant(next);
    }
  }

  #pickNext() {
    const resumeAvailable = this.#resumeQueue.length > 0;
    const admitAvailable = this.#admitQueue.length > 0;
    if (!resumeAvailable && !admitAvailable) return null;
    let takeResume;
    if (resumeAvailable && admitAvailable) {
      takeResume = this.#preferResume;
      this.#preferResume = !this.#preferResume;
    } else {
      takeResume = resumeAvailable;
    }
    if (takeResume) {
      return { kind: 'resume', item: this.#resumeQueue.shift() };
    }
    return { kind: 'admit', item: this.#admitQueue.shift() };
  }

  #grant({ kind, item }) {
    if (kind === 'admit') {
      const record = { entry: item, ticket: this.#nextTicket++ };
      item.suspended = false;
      item.record = record;      this.#running.add(record);
      this.#stats.started += 1;
      this.#stats.maxActive = Math.max(this.#stats.maxActive, this.#running.size);
      this.#run(record);
      return;
    }

    const { entry, ticket, payload } = item;
    const record = { entry, ticket: this.#nextTicket++ };
    entry.suspended = false;
    entry.record = record;
    this.#running.add(record);
    this.#stats.resumed += 1;
    this.#stats.maxActive = Math.max(this.#stats.maxActive, this.#running.size);
    ticket.timer = null;
    // The reply no longer occupies a pending slot: it has been promoted to an
    // occupied worker slot, which is bounded by `workers` instead. Releasing
    // here (rather than on final completion) means sequential ctx.call()s in
    // one handler cannot accumulate stale pending slots.
    this.#pending.delete(ticket.id);

    // The handler may have returned while parked (misuse or defensive code):
    // in that case the stored result is authoritative and the gate is moot.
    if (entry.finalResult) {
      const final = entry.finalResult;
      entry.finalResult = null;
      this.#complete(record, final.ok, final.value);
      return;
    }

    if (payload && 'error' in payload) {
      ticket.gateReject(payload.error);
    } else {
      ticket.gateResolve(payload ? payload.value : undefined);
    }
    // The resumed handler continues from the gate under this record and will
    // settle through the original handler promise.
  }

  #run(record) {
    const { entry } = record;
    let result;
    try {
      result = entry.handler(entry.ctx);
    } catch (error) {
      this.#complete(record, false, error);
      return;
    }
    Promise.resolve(result).then(
      (value) => {
        // The handler may have been parked and re-admitted since #run attached
        // these callbacks; settle against whichever record currently owns it.
        const current = entry.record;
        if (!current) {
          // Settled while suspended: the next re-admission is authoritative.
          entry.finalResult = { ok: true, value };
          return;
        }
        this.#complete(current, true, value);
      },
      (error) => {
        const current = entry.record;
        if (!current) {
          entry.finalResult = { ok: false, value: error };
          return;
        }
        this.#complete(current, false, error);
      },
    );
  }

  #complete(record, ok, value) {
    const { entry } = record;
    if (entry.settled) return;
    if (entry.record !== record) {
      // A newer record owns the job; ignore the stale completion path.
      return;
    }
    entry.settled = true;
    entry.record = null;
    this.#running.delete(record);
    if (ok) {
      this.#stats.completed += 1;
      entry.resolve(value);
    } else {
      this.#stats.failed += 1;
      entry.reject(value);
    }
    this.#scheduleDrain();
  }

  /**
   * Stop accepting submissions. Queued jobs are rejected; outstanding external
   * waits are failed with a close error so their handlers can unwind. Resolves
   * once no worker is occupied and no reply is pending.
   */
  close() {
    if (this.#closedPromise) return this.#closedPromise;
    this.#closed = true;
    this.#closedPromise = (async () => {
      const abandoned = this.#admitQueue.splice(0);
      for (const entry of abandoned) {
        if (entry.settled) continue;
        entry.settled = true;
        this.#stats.rejected += 1;
        entry.reject(new CapacityError('executor is closed'));
      }
      for (const [id, ticket] of [...this.#pending]) {
        if (ticket.done) continue;
        ticket.done = true;
        if (ticket.timer) clearTimeout(ticket.timer);
        ticket.timer = null;
        this.#pending.delete(id);
        this.#resumeQueue.push({
          entry: ticket.entry,
          ticket,
          payload: { error: new Error('executor closed') },
        });
      }
      this.#scheduleDrain();
      await new Promise((resolve) => {
        const check = () => {
          if (this.#running.size === 0 && this.#resumeQueue.length === 0) {
            resolve();
          } else {
            setTimeout(check, 2);
          }
        };
        check();
      });
    })();
    return this.#closedPromise;
  }
}
