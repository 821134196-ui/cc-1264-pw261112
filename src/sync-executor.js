/**
 * Baseline executor: a fixed worker pool where a handler keeps its worker for
 * the entire external round-trip. Used only for comparison in the demo.
 *
 * This is the straightforward implementation and is correct; its weakness is
 * that `await external()` occupies a worker even though the worker is idle.
 */
export class SyncExecutor {
  #workers;
  #maxQueued;
  #queue = [];
  #running = 0;
  #closed = false;
  #stats = { submitted: 0, started: 0, completed: 0, failed: 0, rejected: 0, maxQueued: 0, maxActive: 0 };

  constructor({ workers, maxQueued = 64 } = {}) {
    if (!Number.isInteger(workers) || workers < 1) {
      throw new RangeError('workers must be a positive integer');
    }
    this.#workers = workers;
    this.#maxQueued = maxQueued;
  }

  get stats() {
    return { ...this.#stats, activeWorkers: this.#running, waiting: this.#queue.length };
  }

  submit(job, handler) {
    if (this.#closed) {
      return Promise.reject(new Error('executor is closed'));
    }
    if (this.#queue.length >= this.#maxQueued) {
      this.#stats.rejected += 1;
      return Promise.reject(new Error('queue full'));
    }
    this.#stats.submitted += 1;
    const promise = new Promise((resolve, reject) => {
      this.#queue.push({ job, handler, resolve, reject });
    });
    this.#stats.maxQueued = Math.max(this.#stats.maxQueued, this.#queue.length);
    this.#pump();
    return promise;
  }

  #pump() {
    while (this.#running < this.#workers && this.#queue.length > 0) {
      const item = this.#queue.shift();
      this.#running += 1;
      this.#stats.started += 1;
      this.#stats.maxActive = Math.max(this.#stats.maxActive, this.#running);
      Promise.resolve()
        .then(() => item.handler({ job: item.job }))
        .then(
          (value) => {
            this.#stats.completed += 1;
            item.resolve(value);
          },
          (error) => {
            this.#stats.failed += 1;
            item.reject(error);
          },
        )
        .finally(() => {
          this.#running -= 1;
          this.#pump();
        });
    }
  }
}
