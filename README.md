# Pausable middleware executor

把一个慢速外部调用从 worker 上摘下来，变成**可暂停的队列任务**：等待外部响应时把借到的并发额度还回池子，响应回来后再重新排队、重新占用一个 worker。

## 为什么

常见的同步 worker 池里，一个中间件 handler 会一直占着 worker 等 `await external()`：

```
worker ── run handler ──[ await remote, 200ms, 完全不占 CPU ]── run rest ── done
                          ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                          这段时间 worker 被“借走”却没有产出
```

如果 8 个 worker 都卡在等回调，那么哪怕队列里全是 1ms 的快任务，也没有 worker 能消费它们。这就是“所有 worker 都等回调却没人消费”的局面。

本执行器把 `await` 拆成暂停 + 重新取号：

```
worker ── run handler ── park() ──> 归还 worker
                              │  remote in-flight
                              ▼
                        reply 到达 -> 进 resume 队列 -> 等新的 worker 名额
                              ▼
worker ── resume handler ── done
```

**并发额度在请求阶段借出、响应阶段重新借入**，等待期间不占额度。

## 关键约束（全部由结构保证，不靠轮询）

| 约束 | 实现 |
| --- | --- |
| 固定 worker 上限 | 单一 dispatcher 是唯一发放 worker 名额的地方；`#running.size < workers` 是硬门 |
| 内存上限 | `maxQueued` 限制等待准入的任务；`maxPending` 限制挂起中的外部调用；两者溢出都显式 reject |
| 迟到回调不堆积 | 超时/关闭后的回调用 `lateDropped` 计数并丢弃，永不入队 |
| 不会全员等回调 | 等待响应的任务**不是 worker**，因此该状态无法表示 |
| 快慢互不饿死 | resume 队列与 admit 队列轮转调度，迟到回调洪峰不会饿死新任务，反过来也不会 |

另外 `waitTimeoutMs` 默认 30s：一个永远不来的响应会超时、以 `TimeoutError` 结算 handler，并释放 pending 槽位，不会把名额钉死。

## 用法

```js
import { Executor } from './src/executor.js';

const ex = new Executor({
  workers: 4,          // 同时执行 handler 的上限
  maxQueued: 64,       // 等待准入的任务上限
  maxPending: 256,     // 挂起中的外部调用上限
  waitTimeoutMs: 30_000,
  onLateDrop: ({ id, payload }) => log.warn('late reply dropped', id),
});

const result = await ex.submit(job, async (ctx) => {
  const user = await ctx.call(() => fetchUser(job.userId)); // 等待期间归还 worker
  return decorate(user);
});
```

`ctx.call(initiator)` 的语义：

1. 立即调用 `initiator()` 启动外部操作；
2. 立刻释放当前 worker；
3. handler 在 gate 上挂起；
4. 外部响应只把任务推进 resume 队列，**拿到新的 worker 名额后 gate 才打开**。失败/超时会以 reject 打开 gate，交给 handler 自行处理。

`ctx.call` 在同一个 handler 内可多次顺序调用（每次重新取号）。

`await ex.close()`：拒绝排队任务，给挂起任务注入关闭错误让 handler 收尾，等到没有 worker 占用、没有未结算的 resume。

## 跑起来

```bash
npm test        # 10 项测试，含边界与对照
npm run demo    # 同步 vs 可暂停的对照实验
```

demo 输出示例（2 worker、6 个 120ms 慢任务、中途插入 4 个快任务）：

```
Fast-batch completion (lower is better)
sync (worker held during wait)     363.6ms
pausable (worker re-borrowed)      0.3ms
speedup                            1443.8x

Whole-batch completion
sync total                         369.3ms
pausable total                     126.2ms
```

快任务在可暂停版本中立刻完成，在同步版本里必须等慢任务的整轮外部往返结束才轮得到 worker。

## 文件

- `src/executor.js` — 可暂停执行器（核心）
- `src/sync-executor.js` — 同步对照基线
- `src/middleware.js` — 中间件样例与可控假外部服务
- `demo/compare.js` — 对照实验
- `test/executor.test.js` — 测试

## 边界与取舍

- `ctx.call` 假设外部操作用回调/Promise 表达；占用真实 CPU 的工作仍应留在 handler 内，那本来就该消耗 worker。
- `maxPending` 统计的是“已挂起 + 已回复但尚未重新取号”的任务，因此它同时限制迟到回调队列的长度。
- 执行器保证**顺序公平**足够用；若需要严格优先级，可在 `#pickNext` 上扩展，但需保证 resume 侧始终有机会被取到。
- handler 若在挂起期间意外返回，结果会被暂存，直到重新取号时才结算（防御性路径）。
