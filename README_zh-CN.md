# agilePool

<p align="center">
  <img src="assets/logo.jpg" alt="agilePool logo" width="260">
</p>

<p align="center">
  <a href="https://github.com/Yiming1997/agilePool/actions/workflows/ci.yml"><img src="https://github.com/Yiming1997/agilePool/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://codecov.io/gh/Yiming1997/agilePool"><img src="https://codecov.io/gh/Yiming1997/agilePool/branch/main/graph/badge.svg" alt="Codecov"></a>
  <a href="https://go.dev/"><img src="https://img.shields.io/badge/go-%3E%3D1.23.4-00ADD8" alt="Go Version"></a>
  <a href="https://github.com/Yiming1997/agilePool/tags"><img src="https://img.shields.io/github/v/tag/Yiming1997/agilePool?label=tag" alt="Tag"></a>
  <a href="https://pkg.go.dev/github.com/Yiming1997/agilePool/v2"><img src="https://pkg.go.dev/badge/github.com/Yiming1997/agilePool/v2.svg" alt="Go Reference"></a>
  <a href="https://goreportcard.com/report/github.com/Yiming1997/agilePool/v2"><img src="https://goreportcard.com/badge/github.com/Yiming1997/agilePool/v2" alt="Go Report Card"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/Yiming1997/agilePool" alt="License"></a>
  <a href="https://agilepool.stardreamer.cloud"><img src="https://img.shields.io/badge/%E5%AE%98%E7%BD%91-agilepool.stardreamer.cloud-2F6FED?logo=googlechrome&logoColor=white" alt="官网"></a>
  <a href="https://hub.xerj.org/contributors/Yiming1997"><img src="https://hub.xerj.org/contributors/Yiming1997/badge.svg" alt="XERJ Corpus Hub contributor"></a>
  <a href="https://awesome-go.com/#goroutines"><img src="https://awesome.re/mentioned-badge.svg" alt="收录于 Awesome Go"></a>
</p>

[English](README.md)

`agilePool` 是一个高性能 Go goroutine 池。核心亮点是**基于滑动窗口速率统计的自适应扩缩容**（adaptive scaler），配合有界并发、空闲 worker 复用、带严格背压的分片交接队列（以及可选的溢出缓冲区）、可重试任务和优雅关闭——适合需要提交海量小型异步任务、同时又不希望无限制创建 goroutine 的应用。

## 特性

- **自适应扩缩容** — 根据滑动窗口中位数和实测的单任务耗时决定 worker 数量。**默认使用 Little 定律**（`到达率 × 服务时长 / 目标利用率`）；`WithBacklogScaling()` 可切回「在 `drainHorizon` 内清空队列」的积压启发式。
- **有界 worker** — 通过 `WithWorkerNumCapacity` 限制最大并发数。
- **分片交接队列** — 提交 channel 按 2 的幂拆成多个分片，避免生产者和 worker 串行争抢同一把 channel 锁。
- **默认严格背压** — 队列满时提交方等待空位；`WithOverflowBuffer` 则改为把任务放进分块链表缓冲区（硬上限 `maxChunkLen`）。
- **阻塞 / 非阻塞提交模式** — `BLOCK` 模式下任务入队等待；`NONBLOCK` 模式下分片满时直接拒绝。
- **提交驱动的突发扩容** — 冷启动时提交路径可直接拉起 worker（上限 `burstSpawnLimit`），不必等下一个 scaler tick。
- **热备 worker** — 最多 `warmIdleWorkers` 个 goroutine 停在唤醒 channel 上，下一个任务无需再付一次 goroutine 启动成本。
- **空闲 worker 自动清理** — 后台清理器定期移除空闲超过固定 1s 的 worker。
- **可插拔空闲容器** — LinkedList（FIFO 链表）、MinHeap（LRU 最小堆）、Treap（LRU 树堆）、Slice（FIFO 动态数组）、RingQueue（环形缓冲区，O(1) Pop）。
- **可重试任务** — 默认指数退避，支持自定义退避策略。
- **Context 感知提交** — `SubmitCtx` 支持入队前和入队后的协作取消。
- **带超时的提交** — `SubmitBefore` 设定执行截止时间。
- **优雅关闭** — `Wait` 等待所有运行中任务完成；`Close` 停止接收新任务。
- **自定义 Logger** — 可接入任何实现了 `Printf`/`Println` 的日志库（如 `zap.SugaredLogger`）。
- **生命周期钩子** — `hook.NewHooks()` 分发 Submitted / Enqueued / Started / Completed / PoolClosed 回调，并支持可选的 Rejected 扩展；回调 panic 会被隔离并记录日志。
- **Prometheus 指标** — 可选的 `metrics` 包以文本格式 0.0.4 暴露十七个池指标，包含 scaler 内部 target、供外部扩缩容使用的原始 Little 定律 demand，以及基于实时占用率的 instant demand。

## 安装

```bash
go get github.com/Yiming1997/agilePool/v2
```

## 快速开始

```go
package main

import (
	"time"

	agilepool "github.com/Yiming1997/agilePool/v2"
)

func main() {
	pool := agilepool.NewPool(agilepool.NewConfig())
	defer pool.Close()

	for i := 0; i < 1000; i++ {
		pool.Submit(agilepool.TaskFunc(func() error {
			time.Sleep(10 * time.Millisecond)
			return nil
		}))
	}

	pool.Wait()
}
```

## 配置

通过 `NewConfig` 创建配置，使用函数式 Option 调整行为：

```go
pool := agilepool.NewPool(agilepool.NewConfig(
	agilepool.WithWorkerNumCapacity(20000),
	agilepool.WithCleanPeriod(500*time.Millisecond),
	agilepool.WithBlockMode(agilepool.BLOCK),
	agilepool.WithIdleContainerType(agilepool.LinkedListType),
	agilepool.WithScalerPeriod(10*time.Millisecond),
	agilepool.WithBacklogDecayFactor(0.3),
))
defer pool.Close()
```

### 可用配置项

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `WithWorkerNumCapacity` | `math.MaxInt64` | 最大运行 worker 数量，生产环境建议显式设置。 |
| `WithTaskQueueSize` | `20000` | 内部交接队列的总容量，按 `ceil(size / 分片数)` 分给每个分片。 |
| `WithTaskQueueShards` | 自动 | 交接队列分片数，向上取整到 2 的幂。`<= 0` 时：容量小于 1024 用 1 个分片，否则 `min(GOMAXPROCS, 32)`。 |
| `WithBlockMode` | `BLOCK` | `BLOCK` 队列满时阻塞等待；`NONBLOCK` 分片满时直接拒绝。 |
| `WithOverflowBuffer` | 关闭 | 队列满时把任务放进分块缓冲区，而不是让提交方等待。 |
| `WithIdleContainerType` | `LinkedListType` | 空闲 worker 存储结构（详见[空闲 Worker 容器](#空闲-worker-容器)）。 |
| `WithLockType` | `MutexLock` | 保护空闲容器的锁：`MutexLock`（`sync.Mutex`）或 `SpinLock`。 |
| `WithCleanPeriod` | `500ms` | 后台清理器扫描过期空闲 worker 的频率；1s 的过期时长本身是固定的。 |
| `WithWarmIdleWorkers` | `256` | 停在唤醒 channel 上的热备 worker 数；`<= 0` 关闭热备。 |
| `WithWarmIdleTimeout` | `1s` | 热备 worker 等待任务多久后退出。 |
| `WithSubmitDrivenGrowth` | `true` | 未完成任务数超过 worker 数时，是否允许提交路径直接拉起 worker。 |
| `WithBurstSpawnLimit` | `256` | scaler 接手前提交路径最多可拉起的 worker 数；池子空闲后重新补满。 |
| `WithStatsSamplePeriod` | `100ms` | 速率统计采样间隔。 |
| `WithStatsWindowSize` | `10` | 用于中位数计算的滑动窗口数量，同时也是服务时长环形缓冲的大小。 |
| `WithScalerPeriod` | `10ms` | 扩缩容器的检查周期。 |
| `WithTargetUtilization` | `0.8` | Little 定律的目标利用率，取值 (0, 1]；作用于 Little 定律模式和对外原始 Little 定律 gauge，与内部扩缩模式无关。 |
| `WithBacklogScaling` / `WithLittleLawScaling` | Little 定律 | 选择扩缩公式；默认是 Little 定律，`WithBacklogScaling()` 切回积压启发式。 |
| `WithBacklogDecayFactor` | `0.3` | 积压在扩缩公式中的权重（0–1）。值越大，扩容越激进。仅积压模式生效。 |
| `WithDrainHorizon` | `15ms` | 清空当前积压的目标时间。积压驱动的爬坡目标为 `ceil(queuedTasks × serviceTime / drainHorizon)`，即能在该时间内干完排队任务所需的 worker 数。值越小爬坡越猛、峰值越高。仅积压模式生效。 |
| `WithZeroConsumeScaleInterval` | `100ms` | 零消费兜底扩容的最小间隔：池子有排队但实测消费速率为 0 时（如空闲后突发长任务），按排队量扩容的频率上限。 |
| `WithMaxZeroConsumeScaleStep` | `64` | 单次零消费扩容最多新增的 worker 数。 |
| `WithPanicHandler` | `nil` | 任务 panic 时调用的 `func(task Task, recovered any, stack []byte)`，替代默认日志行；不设置则使用 `SetLogger` 记录。 |

非法取值会被静默忽略并保留默认值，因此「某个配置看起来没生效」通常是因为取值超出范围。

> **注意**：默认背压下，交接队列容量就是池子的突发窗口——队列满时提交会等待空位，队列延迟因此被容量限制住。`WithOverflowBuffer` 让提交立即返回，把这些任务放进分块缓冲区，代价是每次提交多做一些工作、队列更深；对延迟敏感的生产者通常更适合用 `WithBlockMode(NONBLOCK)` 直接拒绝。

## 提交任务

### 基础提交

```go
pool.Submit(agilepool.NewTask(func() error {
	// 在这里执行任务逻辑。
	return nil
}))
```

`NewTask` 可将普通的 `func() error` 便捷地包装为任务。`Task` 的执行方法为包内私有方法，业务代码不需要实现任务接口；需要使用重试时，可继续使用 `TaskWithRetry`。

`TaskFunc` 返回 `error` 是为了兼容可重试任务模式；普通 `Submit` 不会检查返回值。

### 观察任务是否被接受

`Submit` 不返回任何结果：因池已关闭或已饱和而被拒绝的任务会被静默丢弃。需要知道结果时请用 `TrySubmit`：

```go
if !pool.TrySubmit(task) {
	http.Error(w, "system busy", http.StatusTooManyRequests)
}
```

`TrySubmit` 在任何模式下都不会等待：无法立即入队的任务直接被拒绝，因此它天然适合作为 `NONBLOCK` 池的准入闸门。若不想改调用方又想统计拒绝数，可以注册可选的 `Rejected` 钩子（见[生命周期钩子](#生命周期钩子)）或使用 `metrics` 采集器。

### 带 Context 提交

`SubmitCtx` 支持协作取消：

```go
ctx, cancel := context.WithCancel(context.Background())
defer cancel()

pool.SubmitCtx(ctx, agilepool.TaskFunc(func() error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		// 执行任务逻辑。
		return nil
	}
}))
```

取消语义：
- 提交前 `ctx` 已取消 → 任务**直接丢弃**。
- `BLOCK` 模式下等待队列空间 → `ctx` 取消时**中断等待**并丢弃。
- 已入队但尚未开始 → worker 取到任务后检查 `ctx`，已取消则**跳过执行**。
- 已开始执行 → 池**不会**强制停止 goroutine；任务需主动检查 `ctx.Done()` 或将 `ctx` 传递给下游调用。

### 带超时提交

`SubmitBefore` 给任务设置执行截止时间。若 worker 取到任务时已超时，则跳过。`BLOCK` 模式下若已达到背压上限，等待提交的调用也会在截止时间到达时返回，不再入队该任务。

```go
pool.SubmitBefore(
	agilepool.TaskFunc(func() error {
		time.Sleep(10 * time.Millisecond)
		return nil
	}),
	10*time.Second,
)
```

## 可重试任务

`TaskWithRetry` 在任务返回错误时自动重试。默认使用 `MinBackOff` 到 `MaxBackOff` 之间的指数退避；可通过 `BackOffStrategy` 自定义策略。

```go
pool.Submit(&agilepool.TaskWithRetry{
	MinBackOff: 1 * time.Second,
	MaxBackOff: 30 * time.Second,
	RetryNum:   3,
	Task: func() error {
		return errors.New("临时故障")
	},
})
```

`RetryNum` 指的是**额外**重试次数，因此任务最多执行 `RetryNum + 1` 次；默认退避在第 n 次重试前睡眠 `MinBackOff × 2^n`（上限 `MaxBackOff`）。重试是在 worker goroutine 内睡眠的：整个重试序列期间该 worker 都被占用，实测服务时长也包含退避时间，并且这个循环无法被取消。`MinBackOff` 为 0 时会立即重试。

## 空闲 Worker 容器

池会复用空闲 worker。根据场景选择合适的存储结构：

| 容器 | 排序方式 | Pop | 过期清理 | 适用场景 |
| --- | --- | --- | --- | --- |
| `LinkedListType` | 插入顺序（FIFO） | O(1) | O(n) 全量扫描 | 通用场景，简单 FIFO 复用。 |
| `MinHeapType` | `lastActiveAt`（LRU） | O(log n) | O(k log n) 提前停止 | 大量 worker，高效过期扫描。 |
| `TreapType` | `lastActiveAt`（LRU） | 期望 O(log n) | 期望 O(log n + k) | 适合批量清理大量过期 worker。 |
| `SliceType` | 插入顺序（FIFO） | O(1) | O(log n + k) 二分查找 | 中等空闲数，缓存友好。 |
| `RingQueueType` | 插入顺序（FIFO） | O(1) | O(n) 环形扫描 | 固定空闲容量，O(1) Pop。 |

```go
pool := agilepool.NewPool(agilepool.NewConfig(
	agilepool.WithIdleContainerType(agilepool.RingQueueType),
	agilepool.WithWorkerNumCapacity(20000),
))
```

## 自适应扩缩容

Scaler 是整个池的核心调度机制，每 **`scalerPeriod`**（默认 10ms）运行一次，通过三步流水线决策是否需要扩容：

**1. 速率采样** — `statsSampler` 每隔 `statsSamplePeriod`（100ms）swap 并清零 `submitCount`、`exitCount` 两个计数器，把采样值连同 `consumeCount` 的增量和当前 running worker 数一起写入滑动窗口。

**2. 中位数提取** — 每个窗口**精确保留**最近 `statsWindowSize`（10）个采样。`getMedianRates()` 返回 submit / consume / exit 速率的**中位数**——相比平均值，中位数对短暂毛刺的抵抗力强得多；`getRunningAverage()` 返回同一窗口内 running worker 数的均值。

> 速率刻意用精确值统计。scaler 的目标值来自精确采样——积压模式下是两个速率的**比值**，Little 定律模式下就是到达率本身——而分桶直方图会把它毁掉：submit 速率 10000 和 consume 速率 3571 落进同一个桶，都被报成 6000，scaler 于是认为自己在跟上，压根不扩容。精确采样保住了这个信号。

**3. 扩缩决策** — `scaleIfNeeded()` 先算出目标 worker 数，套用下文的几个下限，再按未完成任务数（`pendingTasks`）和 `capacity` 截断。具体公式取决于扩缩模式。

### 默认：Little 定律

```
target = ceil(到达率 × 服务时长 / 目标利用率)
```

到达率是最近一个统计窗口 submit 中位数换算成的每秒值；服务时长是最近完成任务的耗时中位数——每个任务都写入无锁环形缓冲，最新样本超过一个统计窗口则视为未测到。目标利用率（默认 0.8）留出 20% 余量，因为正好在 λW 时，任何到达或服务时长波动都会变成常驻队列。

这个原始 Little 定律值**既不含队列深度，也不含 worker 数**，通过 `GetScalerLittleLawDemand()` 和 `agilepool_workers_demand_littlelaw` 对外发布。它不取整，也不带 running-worker、饱和、队列/积压或容量下限。内部 worker 目标仍会套用这些下限：`GetScalerTarget()` 返回截断后的值，`GetScalerDemand()` 返回内部目标在容量截断之前的值（见[用 KEDA 做自动扩缩容](#用-keda-做自动扩缩容)）。

内部目标在原始公式之上还有两个修正（不影响对外原始 gauge）：

- **饱和上浮** — 只要有任务在排队等 worker，目标至少抬到 `running + max(running/2, 1)`。Little 定律只能测到池子**接受**的到达率，否则饱和的 Pod 和大小正好的 Pod 会报出同样的 demand。
- **阻塞提交者下限** — 有提交方在等队列空位，说明任务来得比池子收得快，即使队列太短、看不出积压。此时目标至少为 `running + max(running/2, 阻塞提交者数)`。

尚未测到任何任务耗时（新建或刚空闲的池子）时，Little 定律没有 `W` 可乘，目标会退回未完成任务数（没有积压时保持当前 worker 数），直到第一次测量出现。

### 可选：积压启发式

`WithBacklogScaling()` 切回旧流水线，取两个目标中较大的那个：

```
rateTarget  = submitMed × runningAvg / consumeMed             (稳态)
drainTarget = ceil(queuedTasks × serviceTime / drainHorizon)   (突发爬坡)
target      = max(rateTarget, drainTarget)
```

这里用的是**窗口均值** `runningAvg`，不是实时的 running 值。这个区别很关键：反推出的服务时间（`runningAvg / consumeMed`）是观察窗口的属性，所以扩容不会抬高池子自己的目标值。用实时值时，target 与当前 worker 数成正比，一次突发会在每个 scaler tick 上把池子乘一遍，直到被积压刹车拦住。

| | 实时 `running` | 窗口 `runningAvg` |
| --- | --- | --- |
| 扩容后的 target | 下一跳又升高 | 窗口内不变 |
| 稳态峰值 goroutine（2 万任务/秒，任务 1ms） | 439 | 47 |

`drainTarget` 补的是窗口留下的缺口。速率目标每个统计窗口才能动一次，冷池接到突发后先用一个 worker 扛满整个窗口，之后每个窗口再涨一步有上限的一点点——IO 场景里突发往往在目标反应过来之前就结束了，吞吐就丢了。

`drainTarget` 是「能在 `drainHorizon`（默认 15ms）内干完排队任务所需的 worker 数」。其中的服务时长是按任务逐个实测的，只要有一个任务返回就有了，不用等整窗口；它描述的是任务本身而不是队列深度——同样深的队列，慢任务让池子开大，快任务让池子保持精简。这个目标里没有 worker 数，所以不会反过来影响池子的扩缩决策；它又随队列一起回落，所以不会失控。

当存在任务积压时，积压加权目标通过**动态衰减因子**把等待中的任务当作额外到达：

```
pressure      = 有提交者阻塞时为 1.0，否则 min(1.0, staging / consumeMed × 0.15)
dynamicDecay  = backlogDecayFactor + (1 - backlogDecayFactor) × pressure
waiting       = queuedTasks + 阻塞提交者数
backlogTarget = (submitMed + waiting × dynamicDecay) × runningAvg / consumeMed
```

`staging` 是真正承载积压的区域：默认背压下是交接分片，启用 `WithOverflowBuffer` 时是分块缓冲区。只有等待中的任务算额外到达——正在执行的任务已经由 worker 数体现。

这意味着：
- **积压较浅** → decay 接近 `backlogDecayFactor`（0.3）→ 保守扩容，避免过度反应。
- **积压较深** → pressure 将 decay 推向 1.0 → 激进扩容，快速消化积压。

### 两种模式都会做的收尾

- **积压截断** — 目标不超过 `pendingTasks`：一个 worker 同时只跑一个任务，worker 多于未完成任务数没有意义。
- **容量截断** — 内部目标不超过 `capacity`；`GetScalerDemand()` 发布的是内部目标在这一步之前的值。对外的原始 gauge 完全不含容量、队列和 running-worker 下限。
- **队列压力下限** — 当池子已测到服务时长、且已经跑到容量的一半以上时，只要还有积压，就按有上限的一步抬高目标，让它顶到上限而不是停在当前吞吐上。默认无上限容量下这个下限不会生效。
- **退出补偿** — 实际拉起数量会加上下一跳预期退出的 worker 数（`exitMed`），并在持锁状态下二次确认防止超容。

### 调优建议

| 场景 | 建议调整 |
| --- | --- |
| Pod 饱和后需要扩容 | 保持默认的 Little 定律模式，调整 `WithTargetUtilization`（越小每 Pod 余量越大）。 |
| 突发短流量 | `WithBacklogScaling()` + 增大 `backlogDecayFactor`（如 0.6），加快扩容响应。 |
| 突发 IO 流量 | `WithBacklogScaling()` + 调小 `WithDrainHorizon`（如 8ms），让池子更快爬坡到能消化积压的规模。 |
| 平稳可预测负载 | 减小 `scalerPeriod` 至 5ms，更紧密跟踪。 |
| 内存受限 | 降低 `WithWorkerNumCapacity` 限制峰值 worker 数。 |

## 生命周期

**Wait** — 阻塞等待所有已提交任务执行完成：

```go
pool.Wait()
```

**WaitContext** — 与 `Wait` 类似，但受 context 限制：所有已接受任务完成时返回 `nil`，context 先结束则返回 `ctx.Err()`。与关闭池子的 API 不同，`WaitContext` **不会调用 `Close`**：等待期间仍可提交新任务，超时后池子依然可用。`nil` ctx 等同于 `context.Background()`：

```go
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
if err := pool.WaitContext(ctx); err != nil {
	// 上下文超时时仍有已接受任务在运行；池子仍处于打开状态。
}
```

**Close** — 停止接收新任务，之后的提交会被拒绝。已提交的任务继续执行完毕；采样器和 scaler 会继续运行直到池子排空，保证已接受的任务还能拿到 worker，空闲清理器则立即退出。幂等操作，可从任意 goroutine 安全调用（包括任务内部）；但不要在任务内部调用 `Wait`——调用方自己的任务也在未完成计数里，计数永远到不了零。

```go
pool.Close()
```

典型关闭模式（两种顺序都可以）：

```go
pool.Close()
pool.Wait()
```

## 自定义 Logger

替换默认的 `log.Default()` 为任何实现了 `Printf`/`Println` 的日志实例：

```go
pool.SetLogger(log.Default())       // 标准库
pool.SetLogger(zapLogger.Sugar())   // zap
```

## 生命周期钩子

`hook` 包提供五类基础生命周期事件及可选拒绝事件的默认分发器。请在提交任务前注册回调，然后通过 `SetHook` 安装：

```go
import (
	"context"

	agilepool "github.com/Yiming1997/agilePool/v2"
	"github.com/Yiming1997/agilePool/v2/hook"
)

h := hook.NewHooks()
h.AddTaskSubmitted(func(ctx context.Context) { /* 已提交 */ })
h.AddTaskEnqueued(func(ctx context.Context)  { /* 已入队 */ })
h.AddTaskRejected(func(ctx context.Context)  { /* 接受前被拒绝，可选事件 */ })
h.AddTaskStarted(func(ctx context.Context)   { /* 已开始 */ })
h.AddTaskCompleted(func(ctx context.Context, recovered any) {
	// 正常结束为 nil，否则为 panic 传入的值。
})
h.AddPoolClosed(func(p *agilepool.Pool) { /* 池已关闭 */ })
pool.SetHook(h)
```

- 回调在触发事件的 goroutine 中执行：`Submitted`/`Enqueued`/`Rejected` 在提交方，`Started`/`Completed` 在 worker，`PoolClosed` 在 `Close` 调用方。
- 回调 panic 会被 recover 并记录日志，同一事件的其余回调不受影响。
- `Enqueued` 对每个被接受的任务恰好触发一次。溢出缓冲路径下它在缓冲锁释放后派发，因此可能晚于 `Started`（甚至 `Completed`）被观察到；生命周期事件之间的顺序不做保证。
- 回调不再接收 Task 本身，按任务携带数据请用 `SubmitCtx` 写入 ctx。
- 必须在池开始处理任务前注册：每次分发都会无同步地读取钩子集合。自定义实现只需满足 `agilepool.Hooks` 的五个方法。

## Prometheus 指标

可选的 `metrics` 包使用 Prometheus 文本格式 0.0.4 暴露十七个指标，
不新增第三方依赖。任务计数保存在按需启用的 `Collector` 中，
请在首次提交任务前，将其回调与用户回调注册到同一个 dispatcher：

```go
import (
    "github.com/Yiming1997/agilePool/v2/hook"
    "github.com/Yiming1997/agilePool/v2/metrics"
)

collector := metrics.NewCollector(pool)
hooks := hook.NewHooks() // 也支持 hook/dynamic.NewHooks()。
collector.Register(hooks)
// 将用户自己的回调也注册到 hooks。
pool.SetHook(hooks) // 在首次提交任务前安装，运行中不要替换。

mux := http.NewServeMux()
mux.Handle("/metrics", metrics.Handler(collector))
// 也可以写入任意 io.Writer：
// err := metrics.WriteText(w, collector)
```

运行 `go run ./example/prometheus_example`，请求
`http://127.0.0.1:8080/submit` 后访问 `http://127.0.0.1:8080/metrics`。
示例使用 NONBLOCK：接受任务返回 202，拒绝任务返回 503。

| 指标名（默认） | 类型 | 含义 |
| --- | --- | --- |
| `agilepool_workers_running` | gauge | 计入运行中的 worker，包含取任务阶段和停在唤醒 channel 上的热备 worker；不含空闲容器中的 worker。 |
| `agilepool_workers_target` | gauge | 自适应 scaler 认为这个池应该拥有的 worker 数，已按积压任务数和 worker 上限截断。 |
| `agilepool_workers_demand` | gauge | 容量截断之前的内部 worker 目标；包含 running、饱和和队列压力下限。 |
| `agilepool_workers_demand_littlelaw` | gauge | 未取整的单 Pod `到达率 × 服务时长 / 目标利用率`；不含 running、饱和、队列/积压和容量下限。尚未测到服务时长时为 0。 |
| `agilepool_workers_demand_instant` | gauge | 基于实时占用率的单 Pod 需求：`执行中任务数 / 目标利用率 + 排队任务数 × 服务时长 / 需求时间窗`。由实时计数器算出，分辨率是一个并发任务，不受采样窗口对到达率的量化影响。 |
| `agilepool_service_time_seconds` | gauge | 最近完成任务的服务时长中位数，单位秒。尚未完成任务时为 0。 |
| `agilepool_workers_saturated` | gauge | scaler 的需求超过 worker 上限时为 1，否则为 0。 |
| `agilepool_workers_idle` | gauge | 等待复用的 worker：空闲容器 + 唤醒 channel 上的热备 worker。热备 worker 同时计入本指标和 `workers_running`。 |
| `agilepool_workers_created_total` | counter | 累计分配的 worker 对象数，不是 goroutine 启动次数。 |
| `agilepool_tasks_submitted_total` | counter | 从注册回调开始观察到的接受任务数；任务内部重试不重复计数。 |
| `agilepool_tasks_completed_total` | counter | 观察到的已结束 worker 处理的任务数，包含恢复的 panic 和取消后跳过的任务，不代表业务成功。 |
| `agilepool_tasks_rejected_total` | counter | 观察到的在接受前因池关闭、NONBLOCK 队列满或取消而拒绝的非 nil 任务，包含提交前已取消的 `SubmitCtx`。 |
| `agilepool_tasks_queued` | gauge | channel 分片与溢出缓冲区的任务数，不含阻塞提交者和 worker 已批量取出的任务。 |
| `agilepool_tasks_executing` | gauge | 正在 worker 中执行的任务数；不含取任务阶段和停在唤醒 channel 上的热备 worker。 |
| `agilepool_task_queue_capacity` | gauge | 配置的 channel 总容量，不含溢出缓冲区和分片向上取整增加的槽位。 |
| `agilepool_worker_capacity` | gauge | 配置的运行 worker 数量上限。 |
| `agilepool_tasks_pending` | gauge | 尚未结束的任务数，包含排队、执行、预取和等待入队的任务。 |

nil 任务不计数。接受后再取消的任务计入 completed，不计入 rejected。
计数由 Collector 持有，与 scaler 周期性清零的速率统计独立，新建 Collector 时从零开始。
请在首次提交任务前注册一次，以覆盖池的完整生命周期；未注册的 Collector 不会观察到任务事件。
不要将同一个 Collector 用于多个池。`Register` 支持静态和 dynamic dispatcher；
自定义 dispatcher 可调用 `OnTaskEnqueued`、`OnTaskCompleted` 和 `OnTaskRejected`，
并实现可选的 `agilepool.RejectedHooks` 接口以提供准确拒绝计数。
原有五方法 `Hooks` 接口保持兼容。

completed 回调会在 `Wait` 返回前更新；拒绝回调在 pending 记账平衡之后、提交方法返回之前执行，
核对最终拒绝数前应等待提交者返回。各指标分别采样，不构成一致性快照：
极快的 worker 可能先完成，提交者才记录接受数，因此只应在提交者全部返回、
任务全部排空后核对计数之间的等式。

采集缓冲区长度会使用现有互斥锁，采集本身不安装或替换 hook，也不改变调度逻辑。
queued 是并发环境下的队列占用快照，不能当作全部“尚未开始执行”的任务数。

`metrics.WithNamespace("myapp")` 添加前缀，生成
`myapp_agilepool_workers_running`；`metrics.WithSubsystem("pool")` 生成
`agilepool_pool_workers_running`，两者可以组合，空字符串使用默认命名。
拼接后的指标名必须由 ASCII 字母、下划线和数字组成，且不能以数字开头。
名称不合法、Collector 或池为 nil 时，`WriteText` 返回错误，`Handler` 返回 HTTP 500；
底层 writer 写入错误由 `WriteText` 返回。Handler 支持 GET 和 HEAD，
其他方法返回 405，并携带 `Allow: GET, HEAD`。

这些是供 Prometheus 抓取的应用指标。单独暴露 `/metrics` 不会自动启用扩缩容。
接入 Kubernetes Horizontal Pod Autoscaler 可以用 [KEDA](example/keda_example/README_zh-CN.md)
的 `metrics-api` scaler：它直接读取每个就绪 Pod 的同一个端点，既不需要 Prometheus，
也不需要自定义指标适配器。CPU 型 HPA 同样不需要这两样，但它看不见正在等 IO 的池。

运行 `go test ./metrics` 验证文本与 HTTP 行为。将官方 `promtool` 加入 PATH 后，
`go test ./metrics -run TestPromtool -v` 会额外解析并检查输出；工具缺失时仅跳过
这项可选检查。运行 `go test ./metrics -run '^$' -bench BenchmarkWriteText -benchmem`
可测量空闲状态和并发提交负载下的采集开销。

未注册计数回调时，接受和执行任务的路径不增加指标递增操作；拒绝路径会检查可选的拒绝 hook。
启用 Collector 后，即使没有抓取指标，也会产生回调分发和原子计数开销。
上游原版、关闭采集和开启采集的对比见[三组吞吐量报告](docs/benchmarks/prometheus-metrics-optin/README.md)。

## 用 KEDA 做自动扩缩容

### 两种对外 demand 信号

池对外发布两个 demand gauge，回答的是不同的问题。

**默认推荐用 `agilepool_workers_demand_instant`**：它由实时计数器算出，任何请求
速率下都可用，突发流量也能立刻反映。`agilepool_workers_demand_littlelaw` 保留
给看板和向后兼容。

| 指标 | 公式 | 什么时候用 |
| --- | --- | --- |
| `agilepool_workers_demand_instant` | `执行中任务数 / 目标利用率 + 排队任务数 × 服务时长 / 需求时间窗` | **推荐**。任何请求速率都适用，尤其是单 Pod 每秒请求数低于十个、或者不希望到达率被量化时。 |
| `agilepool_workers_demand_littlelaw` | `到达率 × 服务时长 / 目标利用率` | 到达率足够高、能被准确测到时（大约每秒十个请求以上），或者你已经在用这个指标。 |

Little 定律 gauge 的到达率来自「每 `statsSamplePeriod`（默认 100ms）采样一次
的任务计数，再取最近 `statsWindowSize` 个窗口的中位数」。用默认配置时，到达率
被量化到每秒十个请求：单 Pod 实际每秒 12 个请求会报成 10，每秒 4 个直接报 0
——完全没有需求，外部扩缩容永远不会把它扩出去。instant gauge 不估计到达率，
它直接读「正在执行的任务数」和「排队任务数」，分辨率是一个并发任务，突发流量
在提交进队列的瞬间就能反映出来。

池被压满时更要看 instant gauge：Little 定律 gauge 只看得到池**接受**到的到达率，
而 instant gauge 的排队项会随积压一起涨。代价是它是瞬时值，外部扩缩容仍需配
好稳定窗口。

`WithDemandHorizon(d)` 设置 instant demand 清理排队任务的目标时间，默认 1 秒。
它是策略参数而不是采样窗口，也不影响池自己的 worker 目标。

池通过 `GetScalerLittleLawDemand()` 和 `/metrics` 发布原始 Little 定律
demand。KEDA 内置的 `metrics-api` scaler 可以直接从各个 Pod 的端点读它——
既不需要 Prometheus，也不需要自定义指标适配器。

> **默认就是 Little 定律定容。** 对外值是
> `到达率 × 服务时长 / 目标利用率`，未取整，且不含内部 running-worker、饱和、
> 队列/积压和容量下限。因此「因为人不够而形成的积压」无法反过来抬高它，KEDA
> 可以直接把它除以每 Pod 的并发预算。
>
> 需要"尽快清空队列"而不是"稳态按到达率运转"的池子，可以用
> `WithBacklogScaling()` 切回 backlog 启发式；它只影响内部 worker 目标，对外的
> 原始 Little 定律 gauge 保持不变。
>
> ```go
> pool := agilepool.NewPool(agilepool.NewConfig(
>     agilepool.WithWorkerNumCapacity(1000), // 默认即 Little 定律
> ))
>
> // 切回 backlog 启发式：
> pool = agilepool.NewPool(agilepool.NewConfig(
>     agilepool.WithBacklogScaling(),
> ))
> ```

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: my-service
spec:
  scaleTargetRef:
    name: my-service
  minReplicaCount: 1
  maxReplicaCount: 10
  triggers:
    - type: metrics-api
      metricType: AverageValue
      metadata:
        url: http://my-service.default.svc.cluster.local:8080/metrics
        format: prometheus
        valueLocation: agilepool_workers_demand_littlelaw
        aggregateFromKubeServiceEndpoints: "true"
        aggregationType: sum
        targetValue: "4"
```

用推荐的信号时，只需要把 `valueLocation` 换成基于占用率的 gauge，其他配置不变：

```yaml
        valueLocation: agilepool_workers_demand_instant
```

可直接应用的 ScaledObject 示例在
[example/keda_example/scaledobject-workers-instant.yaml](example/keda_example/scaledobject-workers-instant.yaml)。

`targetValue` 是单个 Pod 的并发预算：一个 Pod 扛多少并发之后再加一个 Pod。
使用原始 Little 定律 gauge 后，它是策略选择而不是规避截断的手段：
`targetValue = POOL_WORKERS` 会让每个 Pod 对齐默认的 0.8 目标利用率（余量已经
包含在 gauge 里）；更小的值会有意留出更多突发余量并扩出更多副本。

旧的 `workers_demand` / `workers_target` 仍带有内部 running、饱和和队列压力
下限，因此不适合直接作为外部每 Pod 预算的输入。如果通道队列有界、提交会被
阻塞，请把原始 gauge 与饱和或队列深度 trigger 配合使用：此时仅靠 accepted
arrival rate 会低估 offered load。

这个方案针对的是**短时 IO 密集任务**。这类任务等待期间几乎不消耗 CPU，所以
即便队列在堆积，CPU 型 HPA 也不会扩容：在 kind 集群上实测，两个 Pod 把队列从
0 堆到 17309 个任务，CPU 却只用掉 2000m 限额里的 131m。而池自己的信号会扩容，
并把积压消化掉。

完整的操作步骤、Pod 侧要求和要避开的坑见
[example/keda_example](example/keda_example/README_zh-CN.md)。

## 基准测试

完整的基准测试套件对比了 agilePool 与其他主流 Go goroutine 池的性能表现，详见 [agilePool-benchmark](https://github.com/Yiming1997/agilePool-benchmark)。

## 致谢

自适应扩缩容算法的设计灵感来源于 [Little's Law](https://en.wikipedia.org/wiki/Little%27s_law) 排队论——特别感谢 [@knowledge404](https://github.com/a3141294854) 提出的将排队论应用于 worker pool 自动扩缩容的宝贵建议。

## 许可证

[MIT](LICENSE)
