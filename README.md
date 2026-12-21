# Qiqi Scheduler —— 基于 Redis 的轻量负载调度器

自研软负载均衡器：各业务 Pod 实时上报自身资源负载，调度器从 Redis 中选取负载最低的 Pod，通过 YARP 反向代理完成请求转发。相比 K8s 默认的轮询/随机调度，本方案能够感知真实负载（CPU / 内存 / 线程池 / 在途请求），将流量精准导向最空闲的实例。

> 控制台实时看板与控制（Pod 明细、统计图表、负载占比、状态告警）：

![控制台看板](docs/images/console.png)

---

## 目录

- [功能介绍](#功能介绍)
- [工作原理](#工作原理)
- [项目结构](#项目结构)
- [快速开始](#快速开始)
- [部署指南](#部署指南)
- [控制台看板与控制](#控制台看板与控制)
- [接入清单](#接入清单)
- [二次开发](#二次开发)

---

## 功能介绍

**实时负载采集。** 每个业务 Pod 内嵌 Reporter（NuGet 引用），以 `BackgroundService` 每 5 秒采集一次自身资源：CPU 使用率、内存使用率、线程池排队数、以及进程级在途请求数（InFlight）。采集结果写入 Redis，作为调度决策的数据基础。

**多维度加权评分。** 评分器将四个维度按权重加权求和，输出 0~100 的综合得分，**得分越低代表 Pod 越空闲**：CPU 10% + 内存 20% + 线程池排队 20% + 在途请求 50%。权重与归一化基准值均可通过环境变量调整（如 `SCHEDULER_CPU_WEIGHT`、`SCHEDULER_INFLIGHT_WEIGHT`），无需改代码重新发布。默认权重面向慢连接型业务——异步等待型请求 CPU 使用率低、线程池不排队，但在途请求数会持续占坑，因此给予最高权重。

**最低负载调度。** 调度器每次收到请求，从 Redis Sorted Set 中按 score 升序取第一个心跳存活的 Pod 转发，保证流量精准导向当前最空闲的实例。选路探测用单次 pipeline 批量取回各 Pod 的屏蔽/降级/心跳/过载标志（而非逐 Pod 串行往返），并按服务缓存候选池 `SCHEDULER_RESOLVE_CACHE_MS`（默认 100ms，设 0 关闭）——缓存的是候选池而非命中 Pod，每请求仍在池内随机选，负载均衡不受影响。

**容差带随机分摊。** 分数差距在容差（`SCHEDULER_SCORE_TOLERANCE`，默认 2.0 分）内的存活 Pod 视为等价，调度器在等价池内等概率随机选取——分数相同或相近的 Pod 流量自然摊开，不会永远钉在排第一的那个；分数差距超过容差时仍严格选最低分。随机扰动仅在调度器选路时生效，Redis 中的真实分与控制台展示不受影响，设 0 可关闭。

**过载保护与扩容提示。** Reporter 侧做纯背压检测（与请求成本无关）：在途请求数达到水位基准且连续多个采样（默认 3 次，约 15s）未回落（在途未降或线程池排队上涨）→ 判定该 Pod 过载，写入 `scheduler:{svc}:overloaded:{ip:port}` 标志（TTL 30s，采样续期）。调度器选路时**过载 Pod 降优先级**（有健康 Pod 时不选它，自然减压，回落即自动恢复接单）；当无任何健康 Pod 时，用最低分的过载 Pod **兜底放行**，**永不因过载返回 503**——过载只是背压、Pod 仍能处理请求，直接拒绝对部分业务过于激进。扩容信号由调度器 Warning 告警日志（每服务 30s 限流一条）与控制台橙色"过载"标记承担。

**手动屏蔽。** 控制台可一键屏蔽/恢复某个 Pod：屏蔽时写 `scheduler:{svc}:blocked:{ip:port}` 标志（无 TTL，需手动恢复），调度器**任何选路轮次都跳过**被屏蔽的 Pod（暂停派发新流量，不参与降级/过载兜底——人为操作必须尊重）；恢复即删标志、立即接单。与自动降级/过载机制完全隔离、互不覆盖。

**多服务隔离。** 通过 `serviceName` 前缀隔离不同服务的全部 Redis 数据（`scheduler:{svc}:pods`、`scheduler:{svc}:snapshots` 等），一套调度器可同时代理多个业务服务，互不干扰。

**死 Pod 自愈。** 每个 Pod 维持 15s 的心跳 TTL；心跳过期的 Pod 由定时清扫器（每 60s）从 Sorted Set 与 Hash 双端剔除，调度器侧也会在选路时顺手清理无效条目，无需人工介入。

**零侵入流式转发。** 基于 YARP 反向代理流式转发，请求体不落内存缓冲；集群 Pod 数可随时扩缩容，调度器无感知。

**可插拔评分策略。** 评分器采用策略模式（`IPodResourceScoreCalculator` 接口），默认实现为加权求和；业务方也可实现自定义评分算法，通过 `AddPodResourceReporter<TCalculator>()` 一行注入。

**结构化代理日志。** 每次转发记录全链路总耗时、目标处理耗时、网络延迟及目标端自定义附加字段，通过 Serilog 输出为一行一条的 JSON（CompactJsonFormatter），可直接对接各类日志采集平台。

**处理耗时回传。** 目标服务通过一行 `app.UseScheduler()` 同时在响应头写入 `X-Processing-Time`（处理耗时）并统计在途请求，调度端据此拆分出 Pod 处理时间与转发延迟，为性能定位提供依据。

**自动降分。** 同一 Pod 连续 3 次转发失败（连接超时 / 5xx / 业务 unhealthy）进入 30s 降级窗口，期间不再被选中；降级到期自动放行试探一次，成功即复位。失败计数存于 Redis（`failcount` 计数 + TTL），多调度器副本共享同一份判定；全部存活 Pod 同时降级时忽略降级标记放行，避免全量 503 空窗。

**健康检查 Filter。** 业务服务在 `AddControllers` 中注册 `SchedulerHealthCheckFilter`，HTTP 200 但业务失败（如 `Success=false`）时自动写入 `X-Scheduler-Status: unhealthy` 响应头，调度器据此把"业务失败"也计入连败降分。采用 Resource Filter 实现，即使异常被全局异常过滤器短路也能写入。

**停机主动注销。** Reporter 收到 SIGTERM 后立即从 Redis 移除自身（Sorted Set / Hash / 心跳三端），发布切换窗口从 15s（心跳 TTL）缩短至毫秒级，配合 `preStop: sleep 3` 实现零停机发布。

**Web 控制台。** 独立项目 `Qiqi.Scheduler.Console`，实时展示并**控制**调度：服务列表、Pod 明细（含心跳倒计时 / 在途 / 降级 / 过载 / 屏蔽状态）、统计图表（吞吐 / 慢请求 / Pod 处理耗时 / 转发延迟 / 成功率 / 降级过载事件）、Pod 负载占比面板、Pod 手动屏蔽（暂停/恢复派发新流量）、在线压测（独立页面 + 压测报告）、夜间模式，并内嵌本 README 文档。与调度器通过 Redis 契约解耦。

## 工作原理

```
  外部请求
     │
     ▼
  Scheduler（YARP 反向代理）
     │
     │ ① 从 Redis 读取 score，选取最低分且存活的 Pod
     ▼
     Redis
     │
     │ ② 将请求转发给选中的 Pod
     ▼
  Pod A / Pod B / Pod C（各内嵌 Reporter）
     │
     │ ③ 每 5 秒上报自身负载评分，写回 Redis
     └────────────────► 回到 Redis，完成调度循环

  Console 控制台（独立进程）────读写────► Redis（看板 + 手动屏蔽/恢复）
```

- **请求链路**：客户端 → `Scheduler` → Redis 取最低负载存活 Pod → `YARP` 转发 → 目标 Pod 处理并返回
- **上报链路**：各业务 Pod 内嵌 Reporter，每 5 秒采集 CPU/内存/线程池/在途请求 → 评分 → 写入 Redis（pods/snapshots/heartbeat）
- **统计链路**：Scheduler 内置采集器（`ProxyStatsCollector`）聚合每次转发 → 每 5 秒批量写 Redis 分钟桶（TTL 48h）
- **降级链路**：同一 Pod 连续 3 次转发失败 → 该 Pod 降级 30s；失败计数与降级快照均在 Redis（`failcount` / `degraded` key），多调度器实例共享同一份判定
- **过载链路**：Reporter 连续多采样判定在途未回落 → 写 `overloaded` 标志（TTL 30s）；调度器将过载 Pod 降优先级，无健康 Pod 时以过载 Pod 兜底（**永不 503**），扩容信号走告警日志与控制台标记
- **控制台链路**：Console 为独立进程，读写 Redis——展示看板 + 手动屏蔽/恢复 Pod（写 `blocked` 标志）

**Redis 数据结构**（以服务 `my-service` 为例）：

| Key | 类型 | 作用 | 写入者 |
|-----|------|------|--------|
| `scheduler:my-service:pods` | Sorted Set | member = `ip:port`，score = 综合得分（越低越空闲） | Reporter |
| `scheduler:my-service:snapshots` | Hash | field = `ip:port`，value = 完整资源快照 JSON | Reporter |
| `scheduler:my-service:heartbeat:{ip:port}` | String | 带 15s TTL，检测死 Pod | Reporter |
| `scheduler:my-service:firstseen:{ip:port}` | String | Pod 首次上报时间（SETNX），计算存活时长 | Reporter |
| `scheduler:my-service:degraded:{ip:port}` | String | 降级快照 JSON（failCount + degradedUntil），TTL 35s | Scheduler |
| `scheduler:my-service:failcount:{ip:port}` | String | 单 Pod 连续失败计数（INCR + TTL=降级时长），多实例共享 | Scheduler |
| `scheduler:my-service:overloaded:{ip:port}` | String | 过载标志（存在即过载中），TTL 30s | Reporter |
| `scheduler:my-service:blocked:{ip:port}` | String | 手动屏蔽标志（存在即暂停派发新流量），无 TTL，控制台写/删 | Console |
| `scheduler:my-service:mock:enabled` | String | 服务级 mock 启用标记（UseScheduler 开 mock 时上报刷新，TTL 15s），控制台压测预检 | Reporter |
| `scheduler:stats:{yyMMddHHmm}:{svc}:{pod}:count` | String | 该分钟转发次数，TTL 48h | Scheduler 采集器 |
| `scheduler:stats:{yyMMddHHmm}:{svc}:{pod}:ms` | String | 该分钟全链路耗时总和(ms)，TTL 48h | Scheduler 采集器 |
| `scheduler:stats:{yyMMddHHmm}:{svc}:{pod}:proc` | String | 该分钟 Pod 处理耗时总和(ms)，TTL 48h | Scheduler 采集器 |
| `scheduler:stats:{yyMMddHHmm}:{svc}:{pod}:err` | String | 该分钟失败次数（连接失败/超时/5xx/unhealthy），TTL 48h | Scheduler 采集器 |
| `scheduler:stats:{yyMMddHHmm}:{svc}:{pod}:slow` | String | 该分钟慢请求次数（全链路耗时超阈值），TTL 48h | Scheduler 采集器 |
| `scheduler:health:{yyMMddHHmm}:{svc}:degraded` | String | 该分钟新发生降级事件数（INCR），TTL 48h | Console 采样 |
| `scheduler:health:{yyMMddHHmm}:{svc}:overloaded` | String | 该分钟新发生过载事件数（INCR），TTL 48h | Console 采样 |

## 项目结构

```
qiqi-scheduler/
├── Qiqi.Scheduler/              # 调度器宿主（可执行 Web API）
│   ├── Program.cs                     # 装配：Serilog + Redis + YARP + 中间件 + 内置采集器
│   ├── Dockerfile                     # 容器构建
│   └── Services/Scheduler/
│       ├── IProxyObserver.cs          # 代理转发观测器接口
│       ├── ProxyStatsCollector.cs     # 内置流量统计采集器（写 Redis 分钟桶）
│       ├── RedisPodResolver.cs        # 从 Redis 取最低负载 Pod（pipeline 探测 + 短 TTL 候选缓存），含自动降分
│       └── SchedulerProxyMiddleware.cs# URL 解析 → 调度 → YARP 转发 + 超时 + 降分
│
├── Qiqi.Scheduler.Console/      # Web 控制台（独立部署的可执行程序）
│   ├── Program.cs                     # 独立宿主：Redis + 静态页面 + API
│   ├── Dockerfile                     # 容器构建
│   ├── ApiEndpoints.cs                # Minimal API（services/pods/stats/podshare/healthtrend/benchmark/self）
│   ├── appsettings.json               # Redis 连接串配置
│   ├── Services/
│   │   ├── RedisConsoleService.cs     # 服务列表、Pod 明细、心跳 TTL、降级状态查询
│   │   ├── ConsoleStatsService.cs     # 流量统计只读查询（分钟桶聚合、Pod 占比）
│   │   ├── HealthTrendService.cs      # 降级/过载事件：3s 采样只计"新进入"、写 Redis 分钟事件桶、按范围读
│   │   ├── BenchmarkService.cs        # 在线压测：并发发请求 + 聚合统计
│   │   ├── BenchmarkRunService.cs     # 压测异步任务注册（起任务/轮询/取消，解耦长请求）
│   │   └── BenchmarkReportService.cs  # 压测报告：会话累积 + Markdown 生成
│   └── wwwroot/
│       ├── index.html                 # 看板页（服务列表 / Pod 明细 / 统计图表 / 文档入口）
│       ├── bench.html                 # 在线压测独立页（新标签打开，压测时可同时看看板）
│       ├── css/app.css                # 看板与压测共用样式 + 夜间模式
│       ├── css/bench.css              # 压测页布局样式
│       ├── js/app.js                  # 看板逻辑（图表/表格/服务列表/文档）
│       └── js/bench.js                # 压测逻辑（多用例/轮询/报告/状态码）
│
└── Qiqi.Scheduler.Reporter/     # 资源采集上报类库（供业务服务 NuGet 引入）
    ├── EnvHelper.cs                   # 环境变量读取工具类
    ├── Filters/
    │   └── SchedulerHealthCheckFilter.cs  # 业务失败写 X-Scheduler-Status（Resource Filter，覆盖异常短路路径）
    ├── Models/PodResourceSnapshot.cs  # 资源快照实体（含 InFlightRequestCount）
    ├── Services/
    │   ├── IPodResourceReporter.cs    # 上报接口
    │   ├── PodResourceReporter.cs     # BackgroundService：采集 + 上报 + 停机注销
    │   ├── IPodResourceScoreCalculator.cs  # 评分策略接口
    │   ├── PodResourceScoreCalculator.cs   # 默认评分实现（CPU/内存/线程池/在途加权）
    │   └── PodSnapshotCleaner.cs      # 死 Pod 定时清扫
    ├── Middlewares/
    │   ├── ProcessingTimeMiddleware.cs # 记录请求处理耗时到响应头 X-Processing-Time
    │   ├── InFlightCounter.cs          # 进程级在途请求原子计数器
    │   └── InFlightTrackingMiddleware.cs # 在途请求计数中间件（请求进 +1 / 出 -1）
    └── Extensions/
        ├── PodResourceReporterExtensions.cs        # AddPodResourceReporter() DI 扩展
        └── SchedulerMonitoringExtensions.cs    # UseScheduler() 中间件注册（在途计数 + 耗时回传）
```

## 快速开始

**依赖**：.NET 6 SDK、Redis（可达）。

本地运行调度器：

```bash
dotnet run --project Qiqi.Scheduler
```

启动后访问 `http://localhost:5107/` 返回 `Qiqi.Scheduler` 即表示启动成功。

本地运行控制台（独立看板）：

```bash
dotnet run --project Qiqi.Scheduler.Console
```

启动后访问 `http://localhost:5108/` 即可打开看板（需先用真实 Redis 地址配置 `appsettings.json` 或环境变量）。

## 部署指南

### 镜像构建

两个宿主项目均自带 `Dockerfile`，基于官方 .NET 6 镜像，可直接构建：

```bash
docker build -f Qiqi.Scheduler/Dockerfile -t qiqi-scheduler:latest .
docker build -f Qiqi.Scheduler.Console/Dockerfile -t qiqi-scheduler-console:latest .
```

### Kubernetes Deployment 示例

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: qiqi-scheduler
  labels:
    app: qiqi-scheduler
spec:
  replicas: 2            # 建议 ≥2，调度器是无状态组件，可水平扩展
  selector:
    matchLabels:
      app: qiqi-scheduler
  template:
    metadata:
      labels:
        app: qiqi-scheduler
    spec:
      containers:
        - name: qiqi-scheduler
          image: qiqi-scheduler:latest          # 按实际地址替换
          ports:
            - containerPort: 80
          env:
            - name: ConnectionStrings__RedisCacheConnection
              value: "redis.example.com:6379,password=YOUR_REDIS_PASSWORD,abortConnect=false"
          resources:
            requests: { cpu: 500m, memory: 512Mi }
            limits:   { cpu: 1000m, memory: 1Gi }
```

### Service 接入

调度器本身通过 K8s Service 暴露，TLS 由 Ingress / 负载均衡器终结：

```yaml
apiVersion: v1
kind: Service
metadata:
  name: qiqi-scheduler
spec:
  selector:
    app: qiqi-scheduler
  ports:
    - port: 80
      targetPort: 80
```

### 请求直达目标 Pod（关键）

**调度器转发的目标必须是 Pod IP，而不是 Service 的 ClusterIP**——否则 K8s 会再随机负载均衡一次，调度失去意义。请确保：

1. 业务 Pod 不启用只允许 Service 访问的 NetworkPolicy
2. 业务容器端口与上报的 `port` 一致（见下）

## 控制台看板与控制

`Qiqi.Scheduler.Console`（以下简称"控制台"）是调度监控与控制的独立 Web 服务：通过 Redis 契约读写调度器运行数据，无代码依赖。既展示实时看板，也提供 Pod 手动屏蔽等运维控制操作。

### 数据来源

读写 Redis：服务/Pod 数据、分钟桶、降级/过载快照由 Reporter 与 Scheduler 写入，控制台**只读**这些展示数据；控制台自身写入两类 key——**手动屏蔽/恢复**写 `scheduler:{svc}:blocked:{ip:port}`（调度器选路读取生效），以及**降级/过载事件计数**写 `scheduler:health:{yyMMddHHmm}:{svc}:{degraded|overloaded}` 分钟桶（供事件图回溯）。控制台可独立部署/重启。

### 页面功能

| 功能 | 说明 |
|---|---|
| **服务总览** | |
| 服务列表两行布局 | 左侧"业务系统"列表：服务名一行，存活 / 已降级 / 已死 / 新上线数量与指示灯单独一行，点击切换服务 |
| 服务健康状态 | 服务行数量统计实时刷新；无降级/无已死/无新上线时对应项自动隐藏 |
| **Pod 明细** | |
| Pod 明细表 | IP、综合分、CPU/内存进度条、线程池排队、在途请求、心跳倒计时、存活时间、状态标签 |
| 表头排序 + 状态筛选 | 任意列升降序（▲/▼ 指示）；全部 / 存活 / 已死 / 已降级 / 过载 / 已屏蔽 / 新上线 切换（带颜色指示灯 + 数量角标） |
| Pod 行操作 | 行尾"操作"列：📈 查看该 Pod 图表统计（下钻）、📄 查看原始快照弹窗、屏蔽/恢复（见调度控制） |
| 负载失衡提示 | 负载分布失衡（最高占比 ≥ 均值 2 倍或 CV > 0.5）时，告警条与负载占比面板同步黄条提示 |
| 发布模式观测 | 存活 < 2min 的 Pod 标橙色"新上线"，人眼可辨发布进度 |
| 降级状态展示 | 连败降级的 Pod 标红色"已降级" + 失败次数 |
| 过载状态展示 | 过载判定中的 Pod 标橙色"过载"，服务列表同步显示过载计数（容量不足提示扩容） |
| 降级队列面板 | 明细表下方实时列出降级中的 Pod（地址 / 连败次数 / 剩余恢复秒数），无降级自动隐藏 |
| **统计图表**（分钟桶，支持图表全屏 ⛶） | |
| 请求吞吐柱状图 | 每分钟转发次数，看流量趋势 |
| 慢请求柱状图 | 每分钟全链路耗时超阈值（默认 10s, `SCHEDULER_SLOW_THRESHOLD_MS` 可调）的请求数 |
| Pod 处理耗时折线图 | Pod 端处理耗时（`AvgProcMs`）分钟趋势 |
| 转发延迟折线图 | 全链路耗时 - Pod 处理耗时（`AvgMs - AvgProcMs`）分钟趋势 |
| 成功率折线图 | 逐分钟成功率：每点 = 该分钟成功/总数，无请求分钟记 0% |
| 降级/过载事件折线图 | 每分钟**新发生**的降级/过载事件数（控制台每 3s 采样，用 SET NX 去重只计"新进入"状态，持续降级不重复计），写入 Redis 分钟桶（`scheduler:health:{yyMMddHHmm}:{svc}:{degraded\|overloaded}`，INCR 累加、TTL 48h），按时间范围回溯 |
| Pod 负载占比面板 | 右侧边栏：以**当前存活 Pod** 为基准的转发次数占比横向条（死 Pod 不展示、无流量新 Pod 显示 0%），默认展示占比最高的 20 个、其余折叠可展开；顶部均摊度指标（CV / 最高占比 / 失衡比），失衡（最高占比 ≥ 均值 2 倍）时黄条提示 |
| Pod 维度下钻 | 点击📈，全部图表切换为单个 Pod 的分钟桶统计，标题栏 ✕ 返回服务汇总 |
| 时间范围选择 | 顶部导航可切 5 分钟 ~ 24 小时 7 档 |
| 状态告警条 | Pod 明细筛选栏上方一行（默认隐藏，有异常才显示）：聚合当前「全部过载兜底 / N 个降级 / N 个已死 / N 个已屏蔽 / 负载失衡」，点击 chip 直接过滤定位（失衡跳转至负载占比面板） |
| **在线压测** | |
| 独立压测页 | 导航"压测"按钮以**新标签**打开独立页面（`bench.html`），压测期间看板页保持实时刷新，可边压测边观察负载变化；页面顶部可随时切回看板 |
| 多用例压测 | 目标服务（选时校验 mock 启用）+ 调度器入口（默认 `http://127.0.0.1`）；mock 用例列表可增删（预置 9 个场景，含不同延迟/失败/内存组合），**每个用例独立设置并发数与总请求数**，依次压测 |
| 异步执行 | 压测与 HTTP 请求解耦：起任务立即返回 runId，前端轮询进度取结果——长用例（数百秒）不再因前置网关约 60s 超时而 504，失败/长用例也会完整落进报告 |
| 每用例指标 | 完成数 / 成功数 / 吞吐 RPS / 平均总耗时 / P95 / 转发延迟（Total-Proc）/ Pod 处理耗时 / 膨胀倍数 / 成功率 / **错误数 / 状态码标签**；详情弹窗含 P50/P95/P99 与状态码分布 |
| 压测报告 | 整轮跑完自动生成 Markdown 报告，结果区顶部展示**报告简介卡**（服务/时间/用例数/是否严重膨胀 +"查看完整报告"弹窗，可复制原文）：**整体汇总**（请求总数/成功失败/整体成功率/全链路 P95、P99）、用例耗时总览（设计 delay → 实际 Proc → 转发延迟 → 实际 Total → P95 → 膨胀倍数）、转发延迟专项、耗时膨胀核心表（量化"1s 请求因高负载变 3s"） |
| **调度控制** | |
| Pod 手动屏蔽 | Pod 明细表"操作"列：一键屏蔽/恢复某个 Pod——屏蔽后调度器**任何选路轮次都跳过**该 Pod（暂停派发新流量），恢复后立即接单；操作带二次确认，Pod 行显示紫色"已屏蔽"标记 |
| **其他** | |
| 控制台进程信息 | Pod 明细标题栏右侧胶囊：实例 ID / 运行时长 / 内存 / 核心数 |
| 暂停轮询 + 手动刷新 | 顶部导航栏右侧，带图标，排查问题时冻结数据 |
| 内嵌文档 | 顶部"文档"按钮，弹窗内展示本 README 全文，无需跳转仓库 |
| 夜间模式 | 默认跟随浏览器系统偏好（`prefers-color-scheme`），顶部太阳/月亮按钮手动切换并持久化 |

### 统计口径说明

- **分钟桶**：每条请求按 UTC 分钟聚合（`yyMMddHHmm`），调度器每 5 秒批量写入 Redis，TTL 48h
- **吞吐/慢请求/耗时/成功率**均为**逐分钟即时值**，非累计——某分钟无请求时吞吐为 0、成功率为 0%
- **慢请求阈值**默认 10 秒，通过调度器环境变量 `SCHEDULER_SLOW_THRESHOLD_MS` 调整
- **降级/过载事件**由控制台每 3s 采样写入 `scheduler:health:*:{svc}:{degraded|overloaded}` 分钟桶（INCR 累加"新进入"事件，同一 Pod 持续降级/过载只计一次），可回溯 48h、跟随顶部时间范围

### Redis 分钟桶 Key（Scheduler 采集器 / Console 采样写入，TTL 48h）

| Key | 类型 | 内容 |
|---|---|---|
| `scheduler:stats:{yyMMddHHmm}:{svc}:{pod}:count` | String | 该分钟转发次数 |
| `scheduler:stats:{yyMMddHHmm}:{svc}:{pod}:ms` | String | 该分钟全链路耗时总和(ms) |
| `scheduler:stats:{yyMMddHHmm}:{svc}:{pod}:proc` | String | 该分钟 Pod 处理耗时总和(ms) |
| `scheduler:stats:{yyMMddHHmm}:{svc}:{pod}:err` | String | 该分钟失败次数（连接失败/超时/5xx/unhealthy） |
| `scheduler:stats:{yyMMddHHmm}:{svc}:{pod}:slow` | String | 该分钟慢请求次数（全链路耗时超过阈值） |
| `scheduler:health:{yyMMddHHmm}:{svc}:degraded` | String | 该分钟新发生降级事件数（控制台采样、INCR 累加） |
| `scheduler:health:{yyMMddHHmm}:{svc}:overloaded` | String | 该分钟新发生过载事件数（控制台采样、INCR 累加） |
| `scheduler:{svc}:degraded:{ip:port}` | String | 降级快照 JSON（failCount + degradedUntil），TTL 约 35s |
| `scheduler:{svc}:overloaded:{ip:port}` | String | 过载标志（存在即过载中），TTL 约 30s |
| `scheduler:{svc}:blocked:{ip:port}` | String | 手动屏蔽标志（存在即暂停派发新流量），无 TTL，控制台写/删 |

## 接入清单

> 被调度方（业务服务）从零接入本调度器，只需三步：**① 引包 + 注入代码 → ② 改 K8s YAML → ③ 配环境变量**。调度器侧只需配置 Redis 连接串即可。

### A. 被调度方：注入代码

#### A1. 引入包

```bash
dotnet add package Qiqi.Scheduler.Reporter
```

> Reporter 为普通类库项目，可本地 `dotnet pack` 后从私有 NuGet 源引入，也可直接将项目引用加入解决方案。

#### A2. Program.cs 注入（上报必填，耗时/健康检查可选）

```csharp
using Qiqi.Scheduler.Reporter.Filters;

// Program.cs
builder.Services.AddPodResourceReporter(builder.Configuration, "my-service");

builder.Services.AddControllers(options =>
{
    // 【可选】业务健康检查：HTTP 200 但业务失败时写 X-Scheduler-Status: unhealthy，
    // 调度器据此把"业务失败"也计入连败降分。判断委托返回 false 即视为业务失败。
    options.Filters.Add(new SchedulerHealthCheckFilter(val =>
        val is ApiResponseDTO dto && dto.Success));
});

var app = builder.Build();

// 【可选】调度器监控：写入 X-Processing-Time 响应头 + 在途请求计数，供调度器计算延迟与负载评分
app.UseScheduler();

// 【可选进阶】传入委托返回日志附加字段（JSON 序列化写入 X-Proxy-Extra 响应头）
app.UseScheduler(context => new
{
    method  = context.Request.Headers["method"].FirstOrDefault(),
    requestId = context.Request.Headers["requestId"].FirstOrDefault(),
    appKey  = context.Request.Headers["appKey"].FirstOrDefault()
});

// 【可选进阶】options 形式：监控 + 附加字段 + 启用内置 mock 测试端点
// MockEnabled=true 时在 MockRoute 路径（默认 /__mock）挂载 mock，
// 供控制台在线压测制造 延迟/失败/内存占用 负载，并写 scheduler:{svc}:mock:enabled 标记
app.UseScheduler(options =>
{
    options.ExtraProvider = context => new
    {
        method  = context.Request.Headers["method"].FirstOrDefault(),
        requestId = context.Request.Headers["requestId"].FirstOrDefault(),
        appKey  = context.Request.Headers["appKey"].FirstOrDefault()
    };
    options.MockEnabled = true;
    // options.MockRoute = "/__mock";   // 默认 /__mock，与业务路由冲突时覆写
});

app.MapControllers();
app.Run();
```

- `AddPodResourceReporter` 的第一个参数是 `IConfiguration`，读取 `ConnectionStrings:RedisCacheConnection`；第二个参数是服务标识，**必须与调度端请求路径中的服务名一致**
- `UseScheduler()` 不调用则 `X-Processing-Time` 头缺失、在途请求不计入评分，调度器日志的 `Proc`/`Latency` 显示 `-`
- `SchedulerHealthCheckFilter` 不注册则调度器只看 HTTP 状态（连接超时 / 5xx / 转发超时），业务失败不降分
- **mock 默认关闭**：只有 `options.MockEnabled = true` 才挂载 `/__mock`，避免生产暴露测试口；启用后 Pod 上报 `scheduler:{svc}:mock:enabled` 标记，控制台压测工具在服务下拉中校验该标记

#### A3. 自定义评分策略（可选）

```csharp
public class MyScoreCalculator : IPodResourceScoreCalculator
{
    public double Calculate(PodResourceSnapshot snapshot)
    {
        // 自定义逻辑，如侧重 CPU
        return snapshot.CpuUsage * 80 + snapshot.MemoryUsage * 20;
    }
}

// Program.cs
builder.Services.AddPodResourceReporter<MyScoreCalculator>(builder.Configuration, "my-service");
```

### B. 被调度方：K8s YAML 修改

被调度方 Deployment 需做 **3 处修改**：注入 `POD_IP`、容器端口、`preStop` hook。

| 修改点 | 原因 |
|--------|------|
| `POD_IP` 环境变量（Downward API） | Reporter 上报自身 IP 给调度器，**缺失启动即抛异常** |
| 上报纸端口与容器实际监听端口一致 | 端口不一致时调度器转发会打错端口 |
| `preStop: sleep 3` | 停机时先排空在途请求，配合 Reporter 主动注销实现零停机发布 |

**完整 Deployment 示例**：

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: my-service
  labels:
    app: my-service
spec:
  replicas: 3
  selector:
    matchLabels:
      app: my-service
  template:
    metadata:
      labels:
        app: my-service
    spec:
      containers:
        - name: my-service
          image: your-registry/my-service:1.2.3
          ports:
            - containerPort: 80
          env:
            - name: POD_IP
              valueFrom:
                fieldRef:
                  fieldPath: status.podIP   # ① 必填：注入 Pod 真实 IP
            - name: ConnectionStrings__RedisCacheConnection
              value: "redis.example.com:6379,password=YOUR_REDIS_PASSWORD,abortConnect=false"
          lifecycle:
            preStop:                          # ② 建议：排空在途请求
              exec:
                command: ["sleep", "3"]
          resources:
            requests: { cpu: 500m, memory: 512Mi }
            limits:   { cpu: 1000m, memory: 1Gi }
```

> **关键约束**：调度器转发目标是 **Pod IP 而非 Service ClusterIP**——走 ClusterIP 会被 K8s 再随机负载均衡一次，调度失去意义。请确保业务 Pod 不启用只允许 Service 访问的 NetworkPolicy。

### C. 被调度方：环境变量

| 变量 | 默认值 | 必填 | 说明 |
|------|--------|------|------|
| `POD_IP` | 无 | ✅ | K8s Downward API 注入，缺失启动报错 |
| `ASPNETCORE_URLS` | 运行时自动注入 | ✅ | 监听地址，自动解析端口用于上报 |
| `ConnectionStrings__RedisCacheConnection` | 无 | ✅ | Redis 连接串（也可放 appsettings.json） |
| `SCHEDULER_REPORT_INTERVAL_SECONDS` | `5` | 否 | 上报间隔（秒），越短实时性越好但 Redis 压力越大 |
| `SCHEDULER_CPU_WEIGHT` | `0.1` | 否 | CPU 权重 |
| `SCHEDULER_MEMORY_WEIGHT` | `0.2` | 否 | 内存权重 |
| `SCHEDULER_THREADPOOL_WEIGHT` | `0.2` | 否 | 线程池排队压力权重 |
| `SCHEDULER_INFLIGHT_WEIGHT` | `0.5` | 否 | 在途请求数权重（慢连接型业务核心指标） |
| `SCHEDULER_BASE_PENDING_WORKITEM_COUNT` | `128` | 否 | 线程池排队数归一化基准值 |
| `SCHEDULER_BASE_INFLIGHT_COUNT` | `200` | 否 | 在途请求数归一化基准值（200 在途算满载） |
| `SCHEDULER_OVERLOAD_INFLIGHT` | `200` | 否 | 过载判定水位：在途请求数达到该值视为坑位占满 |
| `SCHEDULER_OVERLOAD_SAMPLES` | `3` | 否 | 过载判定连续采样数（每个采样=一次上报，约 15s 窗口），免疫瞬时脉冲 |
| `SCHEDULER_OVERLOAD_TTL` | `30` | 否 | 过载标志 TTL（秒），判定持续成立时采样续期，回落后立即删除 |

### D. 调度方（Qiqi.Scheduler）：环境变量

| 变量 | 默认值 | 必填 | 说明 |
|------|--------|------|------|
| `ConnectionStrings__RedisCacheConnection` | 无 | ✅ | Redis 连接串，缺失启动报错 |
| `ASPNETCORE_ENVIRONMENT` | 无（默认生产） | 否 | 未配置时按生产运行；设为 `Development`/`Staging` 会叠加对应 `appsettings.{Env}.json` |
| `ASPNETCORE_URLS` | 运行时自动注入 | 否 | 监听地址，默认 80 端口 |
| `SCHEDULER_DEGRADE_THRESHOLD` | `3` | 否 | 触发降级的连续失败次数 |
| `SCHEDULER_DEGRADE_DURATION_SECONDS` | `30` | 否 | 降级时长（秒），期间该 Pod 不被选中 |
| `SCHEDULER_SCORE_TOLERANCE` | `2.0` | 否 | 选路容差（分）：最低分 + 容差内的 Pod 视为等价并随机选取，流量在等价 Pod 间摊开；设 0 关闭回到严格最低分 |
| `SCHEDULER_RESOLVE_CACHE_MS` | `100` | 否 | 选路探测结果缓存（毫秒）：TTL 内复用一次 Redis 探测（候选池），高并发下摊薄选路开销；缓存候选池而非命中 Pod，负载均衡不受影响；设 0 关闭 |
| `SCHEDULER_ACTIVITY_TIMEOUT_SECONDS` | `70` | 否 | 单次转发整体超时（秒），Pod 端处理超时即判失败降分；mock 用例 delay 不得超过该值 |
| `SCHEDULER_SLOW_THRESHOLD_MS` | `10000` | 否 | 慢请求判定阈值（毫秒），全链路耗时超过即计入慢请求桶 |

### E. 控制台（Qiqi.Scheduler.Console）：环境变量

| 变量 | 默认值 | 必填 | 说明 |
|------|--------|------|------|
| `ConnectionStrings__RedisCacheConnection` | 无 | ✅ | Redis 连接串，缺失启动报错，与调度器共用同一 Redis 实例 |
| `ASPNETCORE_URLS` | 镜像内固定 `http://+:8080` | 否 | 与调度器同 Pod 部署时为避免端口冲突固定监听 8080（见 Dockerfile） |

### F. Redis 连接串建议

生产建议追加 `abortConnect=false`，Redis 短暂不可用时自动重试而非直接抛异常：

```
redis.example.com:6379,password=YOUR_REDIS_PASSWORD,abortConnect=false
```

### G. 请求路径约定

调度端通过 URL 第一段识别服务名并裁掉后转发：

```
客户端请求                   调度器解析                         转发目标
/my-service/Gateway/xxx   svc=my-service, path=Gateway/xxx  → http://{podIp}:80/Gateway/xxx
/ep/api/order/xxx             svc=ep,         path=api/order/xxx → http://{podIp}:80/api/order/xxx
```

### H. 代理日志与延迟计算

调度器每次转发结束会写入一条结构化日志（JSON 格式，输出到控制台 stdout）：

```json
{"@t":"...","@mt":"Proxy ...","ServiceName":"my-service","TargetPath":"/Gateway","Destination":"http://192.0.2.10:80","StatusCode":200,"Total":"122.71","Proc":"116.84","Latency":"5.87","Extra":"{\"method\":\"POST\",\"requestId\":\"xxx\",\"appKey\":\"OpenApi\"}"}
```

| 字段 | 说明 |
|------|------|
| `Total` | 调度器收到请求到转发完成的总耗时（ms） |
| `Proc` | 目标服务器处理耗时，从响应头 `X-Processing-Time` 读取 |
| `Latency` | `Total - Proc`，近似网络延迟 |
| `Extra` | 目标端通过 `UseScheduler` 委托返回的 JSON 原文，未配置时显示 `-` |

目标服务必须调用 `app.UseScheduler()`（见 A2）才会返回 `X-Processing-Time` 响应头，否则 `Proc` / `Latency` 字段显示 `-`。

日志由 [Serilog](https://serilog.net/) 驱动，配置见 `appsettings.json` 的 `Serilog` 节点。控制台输出 CompactJsonFormatter 格式，一行一条 JSON，可直接对接任意日志采集平台。

### I. 控制台部署

`Qiqi.Scheduler.Console` 提供实时 Web 看板与运维控制，与调度器通过 Redis 契约通信（读服务/Pod/心跳/降级/过载/分钟桶数据，写屏蔽标志）。功能说明见 [控制台看板与控制](#控制台看板与控制)。

**两种部署形态**：

| 形态 | 说明 | 访问 |
|---|---|---|
| **与调度器同 Pod**（推荐，省一个 Deployment） | 控制台作为调度器 Pod 的第二个容器，固定监听 8080（避免与调度器 80 冲突）；Ingress 用路径分流，控制台挂在 `/console` | `https://<域名>/console/` + `/console/api/scheduler/*` |
| **独立 Deployment** | 控制台单独 Pod，请求路径无 `/console` 前缀 | `https://<域名>/` + `/api/scheduler/*` |

**前缀自适应**：控制台在中间件里自动识别 `/console` 前缀——请求带 `/console` 时先剥掉再路由，不带时原样放行。因此两种形态都无需配置任何前缀环境变量，部署零额外配置。

**同 Pod 部署时**，调度器和控制台共用一个 Service（`targetPort` 区分）：Service 加 8080 端口指向控制台容器，Ingress 加 `/console` 路径规则指向 8080。

**方式一：与调度器同 Pod（Deployment 片段）**

```yaml
spec:
  selector:
    matchLabels:
      app: qiqi-scheduler        # 与调度器共用同一套 Pod label
  template:
    metadata:
      labels:
        app: qiqi-scheduler
    spec:
      containers:
        - name: qiqi-scheduler          # 调度器容器，监听 80
          image: qiqi-scheduler:latest
        - name: qiqi-scheduler-console  # 控制台容器，监听 8080
          image: qiqi-scheduler-console:latest
          env:
            - name: ConnectionStrings__RedisCacheConnection
              value: "redis.example.com:6379,password=YOUR_REDIS_PASSWORD,abortConnect=false"
```

**Service（同一个 Service 暴露两个端口）**：

```yaml
ports:
  - name: scheduler
    port: 80
    targetPort: 80
  - name: console
    port: 8080
    targetPort: 8080
```

**Ingress（同域名路径分流）**：

```yaml
rules:
  - host: scheduler.example.com
    http:
      paths:
        - path: /console          # 控制台页面 + API
          backend: { service, port: 8080 }
        - path: /                 # 业务代理请求
          backend: { service, port: 80 }
```

> ⚠️ 注意：**与调度器同 Pod 部署时，调度器挂了控制台也一起挂**——无法再从控制台查看/屏蔽 Pod。若需要独立存活的监控/控制入口，请改用独立 Deployment。

**访问方式**：同 Pod 部署访问 `/console/`（尾斜杠，页面内相对路径依赖它），独立部署访问 `/`；API 端点前缀与页面一致（`/console/api/scheduler/*` 或 `/api/scheduler/*`）。

### J. 自动降分机制

调度器 `RedisPodResolver` 内置，无需代码改动：

| 参数 | 值 | 可配置项 |
|---|---|---|
| 触发条件 | 连接超时 / 5xx / `X-Scheduler-Status:unhealthy` | 仅错误降分，延迟高不计 |
| 连败阈值 | 3 次（同一 Pod） | `SCHEDULER_DEGRADE_THRESHOLD` |
| 降级时长 | 30 秒 | `SCHEDULER_DEGRADE_DURATION_SECONDS`，期间该 Pod 不被选中 |
| 多副本一致性 | 失败计数存 Redis（INCR + TTL=降级时长），多调度器实例共享 | 任一实例上报失败都累加同一计数，计数过期自动归零 |
| 恢复试探 | 降级时长后自动放行一次 | 成功 → 清零；失败 → 继续跳过 |
| 集体故障兜底 | 存活 Pod 全部降级时，忽略降级按最低分放行 | 避免全量 503 空窗，错误由业务侧兜底 |

### J+. 过载保护机制

检测在 **Reporter** 侧（内嵌于业务 Pod，数据现成），消费在 **Scheduler** 侧，业务方零改动：

| 环节 | 说明 | 可配置项 |
|---|---|---|
| 判定水位 | 在途请求数 ≥ `SCHEDULER_OVERLOAD_INFLIGHT`（默认 200） | 坑位占满信号，与请求成本无关 |
| 趋势判定 | 连续 `SCHEDULER_OVERLOAD_SAMPLES`（默认 3）个采样在途未回落（或线程池排队上涨） | 积压消化不掉的背压症状，免疫瞬时脉冲 |
| 标志写入 | `scheduler:{svc}:overloaded:{ip:port}`，TTL `SCHEDULER_OVERLOAD_TTL`（默认 30s），持续成立采样续期 | 调度器将过载 Pod 降优先级，流量自动避让 |
| 自动恢复 | 在途回落后 Reporter 立即删 key | 过载 Pod 自动恢复接单，无需人工干预 |
| 全部过载 | 无健康 Pod 时用最低分的过载 Pod **兜底放行**，**永不 503** | 过载只是背压、Pod 仍能处理；直接拒绝对部分业务过于激进。扩容信号由 Warning 日志（30s 限流）+ 控制台橙标承担 |
| 控制台展示 | Pod 行橙色"过载"标记 + 服务列表过载计数 | 读 Redis 契约，无代码依赖 |

### K. K8s 发布建议

要求业务 Deployment 加 `preStop` hook（见 B 节）：

```yaml
lifecycle:
  preStop:
    exec:
      command: ["sleep", "3"]
```

配合 Reporter 的停机主动注销（`ExecuteAsync` finally 块），实现发布时毫秒级摘除 + 3s 排空，无需暂停调度。

## 二次开发

### 添加新服务

1. 目标服务引入 Reporter 包并调用 `AddPodResourceReporter(cfg, "new-service")`
2. 无需改调度器——请求路径第一段写 `new-service` 即可自动路由

### 评分权重参考

默认权重 0.1/0.2/0.2/0.5（CPU/内存/线程池/在途）面向**慢连接型业务**（async 等待型请求多，CPU 使用率低但在途请求堆积）。适用性参考：

- **慢连接型**（调外部供应商、长等待接口）：保持默认，在途 0.5 是核心区分维度
- **CPU 密集型**（计算、图像处理）：调高 CPU 权重，如 0.4/0.2/0.2/0.2
- **纯内存缓存型**（内存高但都是预期缓存）：内存权重保持低值 0.1~0.2，避免缓存占用误导调度

权重总和建议保持 1.0。调整方式：K8s Deployment env 或 launchSettings.json 设置环境变量即可，**无需改代码重新发布**；建议以灰度数据为准逐步调整。

## License

[MIT](https://opensource.org/licenses/MIT)
