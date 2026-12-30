# 用 KEDA 做自动扩缩容

这个示例让 Deployment 根据 agilePool 自己的并发需求扩缩容。

KEDA 内置的 `metrics-api` scaler 会读取 Service 每个就绪 endpoint 的
`/metrics` 并把数值求和。整个过程**不需要 Prometheus，也不需要 metrics
adapter**：scaler 通过 EndpointSlice 找到 Service，逐个 Pod 直接拉取并解析
Prometheus 文本格式。

副本数跟着池的原始 Little 定律需求走，而不是跟着 CPU 这个代理指标走：

```
replicas = ceil( 所有 Pod 的 agilepool_workers_demand_littlelaw 之和 / budget )
```

`budget` 是单个 Pod 在扩容前应当承担的并发数。

## 目标场景：短时 IO 密集任务

示例任务默认 `sleep(TASK_MS)`，也就是 5ms。等待期间 Pod 几乎不消耗 CPU。
在单节点 kind 集群上，用 4000 请求/s 的负载打两个 Pod 实测：

| 扩缩容方案 | 副本数 | Pod CPU | 队列峰值 |
| --- | --- | --- | --- |
| 不扩缩 | 2 | 131m / 2000m | 17309 |
| CPU 利用率 50% | 2 | 131m / 2000m | 17309 |
| 本示例 | 2 → 6 | — | 9319，之后消化到 12 |

CPU 型 HPA 永远停在两个副本：Pod 在等 IO 而不是烧 CPU，利用率永远够不到
阈值，队列就这么一路堆到一万多。而池知道自己想要多少并发，这个数字跟任务
是不是 CPU 密集无关。

### 更难的情况：下游变慢

到达率不变、只是服务时间变长的时候，同样成立。往同一个负载里注入一个
500ms 的下游调用：

| | 按 tick 测服务时间 | 按任务测服务时间 |
| --- | --- | --- |
| 风暴期间的旧 `workers_demand` | 0 | 237 → 442 |
| 副本数 | 2 → 2，永不扩 | 2 → 4 → 6 |
| 队列峰值 | 3554 且还在涨 | 426，之后降到 0 |
| Pod CPU | 80m → 60m，**反而降了** | 66m → 137m |

CPU 那一行最值得看。下游变慢时 Pod 都在等，CPU 利用率**下降**，CPU 型 HPA
什么都看不见。它不但不会扩容，配上缩容策略还可能在队列堆积时**反向缩容**。

这也说明为什么服务时间必须按任务测。旧的按 tick 测量只有在任务于一个 scaler
tick 内完成时才采得到样本，于是比 `10 × scalerPeriod`（默认 100ms）更慢的
任务**永远测不到**。这时 demand 读出来是 0，外部扩缩容器什么都看不到，池也
永远不会报告"我想要更多 worker"。

**这是唯一一个"CPU 代理信号失效、而池自身信号有效"的负载形态。** 如果你的
任务是 CPU 密集的，用 CPU 型 HPA 更简单。

## 前置条件

- Kubernetes 1.23 或更新
- KEDA 2.19.0 或更新。`aggregationType` 和
  `aggregateFromKubeServiceEndpoints` 这两个字段在 2.19 之前不存在
- `agilepool_workers_demand_littlelaw` 指标，需要包含该指标的 agilePool
  版本。如果用的是已发布的旧版本，改用 `scaledobject-workers-target.yaml`

## 快速开始

在仓库根目录构建镜像，这样模块的 replace 指令才能解析到工作区的库：

```bash
docker build -f example/keda_example/Dockerfile -t agilepool-keda-example:1 .
```

在 kind 上把镜像装进节点，避免集群去拉取：

```bash
kind load docker-image --name <cluster> agilepool-keda-example:1
```

部署负载和扩缩容配置：

```bash
kubectl apply -f example/keda_example/deployment.yaml
kubectl apply -f example/keda_example/scaledobject-workers-demand.yaml
```

观察副本数变化：

```bash
kubectl -n default get scaledobject keda-example -w
kubectl -n default get pods -l app=keda-example
```

打点负载，看数字变化：

```bash
kubectl -n default run load --rm -it --image=curlimages/curl --restart=Never -- \
  sh -c 'while true; do curl -s -o /dev/null http://keda-example.default.svc.cluster.local:8080/work; done'
```

停掉负载后，经过 cooldown 和缩容稳定窗口，副本数会缩回去。

## 用哪个指标

| 指标 | 单位 | 什么时候用 |
| --- | --- | --- |
| `agilepool_workers_demand_littlelaw` | 并发度（浮点） | **推荐（高流量 Pod）**。原始 `到达率 × 服务时长 / 目标利用率`，不取整，不含 running、饱和、队列/积压或容量下限 |
| `agilepool_workers_demand_instant` | 并发度（浮点） | **推荐（低流量 Pod）**。`执行中任务数 / 目标利用率 + 排队任务数 × 服务时长 / 需求时间窗`，由实时计数器算出，不受采样窗口对到达率的量化影响 |
| `agilepool_workers_target` | 并发度 | 任何 agilePool v2 版本都能用。受上限截断，扩容步长被量化成 `capacity / budget` |
| `agilepool_workers_demand` | 并发度 | 旧的内部目标。包含池自己的饱和、running-worker 和队列压力下限，适合兼容/调试，不适合作为外部每 Pod 预算的输入 |
| `agilepool_tasks_queued` | 任务数 | 粗粒度兜底。单位是任务数，同样的 budget 在 1ms 和 100ms 的任务下含义完全不同 |

`workers_demand_littlelaw` 是对外扩缩容信号，直接由测得的到达率和服务时长
计算，刻意不包含任何内部 worker 定容下限。整数版本的 `workers_target` 仍被
截断到 `POOL_WORKERS`；旧 `workers_demand` 虽然在容量截断之前发布，但仍包含
running、饱和和队列压力下限以及整数取整。这些下限对单个池内部定容有用，但
跨 Pod 求和后，可能让 KEDA 把积压除以每 Pod 预算。原始 gauge 不受内部扩缩模式
影响；`WithLittleLawScaling()` 仍是默认值，用于保持内部 worker 定容一致。

Little 定律 gauge 的到达率来自「每 `statsSamplePeriod`（默认 100ms）采样一次
的任务计数，再取最近 `statsWindowSize` 个窗口的中位数」，因此到达率被量化到
每秒十个请求：单 Pod 实际每秒 12 个请求会报成 10，每秒 4 个直接报 0——完全
没有需求，外部扩缩容永远不会把它扩出去。instant gauge 不估计到达率，直接读
「执行中的任务数」和「排队任务数」，分辨率是一个并发任务，突发流量在提交进
队列的瞬间就能反映出来。`scaledobject-workers-instant.yaml` 是对应的接线示例。

instant 值是瞬时值，所以缩容稳定窗口仍然要保留——它是防止突发变成抖动循环的
关键。

旧版本示例使用 `workers_demand`。保留它用于兼容和看板，但外部自动扩缩容应
指向 `workers_demand_littlelaw`。

## 已验证的行为

下面的 KEDA 接线在单节点 kind 集群 + KEDA 2.21 上验证过。当时的测量使用旧的
`workers_demand` gauge；当前仓库的 ScaledObject 已改为读取
`workers_demand_littlelaw`，新 gauge 的公式和未取整值由仓库内
单测覆盖。旧的观测结果是：

- HPA 的 condition 是 `ScalingActive: True — the HPA was able to successfully
  calculate a replica count from external metric
  s0-metric-api-agilepool_workers_demand`，说明 scaler 成功解析了这个指标并
  对各就绪 Pod 求和。
- 没有被上限截断的 Pod 上，`workers_demand` 与 `workers_target` 完全相等，
  `workers_saturated` 为 0。被截断的 Pod 上，`workers_demand` 更大，
  `workers_saturated` 变成 1。总需求 29 而总 target 25，意味着有一个 Pod
  想要 12 个 worker，但它只被允许 8 个。
- 总需求 29、budget 为 4 时，需要 `ceil(29/4) = 8` 个 Pod。如果
  `maxReplicaCount` 是 6，HPA 会报 `ScalingLimited: True — the desired
  replica count is more than the maximum replica count`。
- 负载停止后总需求回落到 0，副本数缩回去。

## budget 怎么定

budget 就是 ScaledObject 里的 `targetValue`，含义是"一个 Pod 扛多少并发
之后再加一个 Pod"。

使用原始 `workers_demand_littlelaw` 后，它是策略选择，而不是规避截断的手段：

- `targetValue = POOL_WORKERS` 让每个 Pod 对齐默认的 0.8 目标利用率，因为
  余量已经包含在原始值里。
- 更小的 `targetValue` 会有意留出更多突发余量，并扩出更多副本。
- 示例对 8 worker 的 Pod 保留 `targetValue: "4"` 以留出额外余量；公式本身两种
  取值都成立。

旧的 `workers_target` 仍被截断，仍需要旧的 budget 小于容量规则。

## Pod 侧要满足三件事

1. **提供 `/metrics`**。挂上 `metrics.Handler(collector)` 就行。
2. **readinessProbe 反映真实就绪状态**。KEDA 只读 EndpointSlice 里就绪的
   endpoint，所以没就绪的 Pod 不会计入总和。这相当于白送了一层冷启动保护。
3. **收到 SIGTERM 后优雅退出**。Kubernetes 会先发 SIGTERM，再把 Pod 从
   endpoint 里摘掉。正确的顺序是：停止接收新请求 → 让在途任务跑完 → 退出。
   `pool.Close()` 会拒绝新的提交，`pool.Wait()` 会等到所有已接受的任务完成。

## 三个坑

**不要写 `metricType: Value`。** `AverageValue` 是 KEDA 的默认值，对应 HPA 的
"每 Pod" 算式：`ceil(usage / target)`，**不乘副本数**。`Value` 走的是另一条
`ceil(usage / target * replicas)`，会严重过度扩容。

**不要用 `aggregationType: average`。** 求平均会把总和除以 endpoint 数量，
N 个各报 8 的 Pod 平均后还是 8，而不是 8N，副本数于是永远长不上去。逐 Pod
的数值要用 `sum`。

**KEDA 的 ScaledJob CRD 不能用普通 `kubectl apply` 安装。** CRD 超过了
last-applied 注解 256KB 的上限，apply 会失败。要用
`kubectl apply --server-side`。CRD 缺失时 KEDA operator 会卡在等待缓存同步
而 crash-loop，metrics API server 连不上它，HPA 拿不到任何指标——**不扩容，
也不报错**。

## 适用范围

这个方案适合"瓶颈在单进程内部的 goroutine 池"的服务。代价是应用要自己把池
指标暴露出来：CPU 型和队列深度型扩缩容不需要改任何代码。

它还假设各 Pod 处理的工作是可比的。demand 是每个 Pod 单独测量再求和的，
处理慢任务的 Pod 会比处理快任务的 Pod 报出更高的 demand。

## 相关链接

- 主 README 里的[指标说明](../../README_zh-CN.md#prometheus-指标)
- 池 API 的 `GetScalerDemand()` 与 `GetScalerTarget()`
