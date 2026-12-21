using System.Diagnostics;
using System.Text.Json;
using StackExchange.Redis;
using Qiqi.Scheduler.Reporter.Middlewares;
using Qiqi.Scheduler.Reporter.Models;

namespace Qiqi.Scheduler.Reporter.Services;

/// <summary>
/// Pod 资源采集与上报后台服务。
/// 启动后立即采集一次，之后按固定间隔（默认 5 秒）持续采集本机 CPU 使用率、
/// 内存使用率及线程池排队压力，经 <see cref="PodResourceScoreCalculator"/>
/// 加权评分后写入 Redis Sorted Set，供调度端实时查询最低负载 Pod。
/// </summary>
/// <remarks>
/// 依赖的环境变量：
/// <list type="bullet">
/// <item><c>POD_IP</c> — K8s Downward API 注入的 Pod IP，<b>必须存在</b>，缺失时抛出异常</item>
/// <item><c>ASPNETCORE_URLS</c> — ASP.NET Core 运行时自动注入的服务监听地址，<b>必须存在</b>，缺失时抛出异常</item>
/// <item><c>SCHEDULER_REPORT_INTERVAL_SECONDS</c> — 上报间隔（秒），默认 5</item>
/// </list>
/// 
/// Redis 写入结构（所有 key 前缀为 <c>scheduler:{serviceName}</c>）：
/// <list type="bullet">
/// <item><c>scheduler:{serviceName}:pods</c> — Sorted Set，member = "ip:port"，score = 综合得分（越低越空闲）</item>
/// <item><c>scheduler:{serviceName}:snapshots</c> — Hash，field = "ip:port"，value = 完整资源快照 JSON</item>
/// <item><c>scheduler:{serviceName}:heartbeat:{ip:port}</c> — String，带 15s TTL，用于死 Pod 检测</item>
/// </list>
/// </remarks>
public sealed class PodResourceReporter : BackgroundService, IPodResourceReporter
{
    /// <summary>
    /// Redis Sorted Set 键名，格式: scheduler:{serviceName}:pods
    /// </summary>
    private readonly string _sortedSetKey;

    /// <summary>
    /// Redis Hash 键名，格式: scheduler:{serviceName}:snapshots
    /// </summary>
    private readonly string _hashKey;

    /// <summary>
    /// 心跳 key 前缀，格式: scheduler:{serviceName}:heartbeat
    /// </summary>
    private readonly string _heartbeatKeyPrefix;

    /// <summary>
    /// 过载标志 key 前缀，格式: scheduler:{serviceName}:overloaded
    /// </summary>
    private readonly string _overloadedKeyPrefix;

    /// <summary>
    /// 上报间隔（秒），从环境变量 SCHEDULER_REPORT_INTERVAL_SECONDS 读取，默认 5 秒。
    /// 间隔越短实时性越好但 Redis 写入压力越大，需根据集群规模权衡。
    /// </summary>
    private static readonly TimeSpan ReportInterval = TimeSpan.FromSeconds(
        EnvHelper.GetInt("SCHEDULER_REPORT_INTERVAL_SECONDS", 5));

    /// <summary>
    /// 过载判定水位：在途请求数达到该值视为"坑位占满"。
    /// 环境变量 SCHEDULER_OVERLOAD_INFLIGHT 覆盖，默认与评分基准 SCHEDULER_BASE_INFLIGHT_COUNT 一致（200）。
    /// </summary>
    private readonly long _overloadInFlightBase;

    /// <summary>
    /// 过载判定所需连续采样数（每个采样 = 一次上报，默认 5s 一次）。
    /// 连续 N 个采样均满足"水位达标且未回落"才判定过载，免疫瞬时脉冲。
    /// 环境变量 SCHEDULER_OVERLOAD_SAMPLES 覆盖，默认 3（约 15s 窗口）。
    /// </summary>
    private readonly int _overloadSamples;

    /// <summary>
    /// 过载标志 TTL（秒）。判定持续成立时每次采样续期，回落后立即删除。
    /// 环境变量 SCHEDULER_OVERLOAD_TTL 覆盖，默认 30。
    /// </summary>
    private readonly int _overloadTtlSeconds;

    /// <summary>最近 N 次采样的 (在途数, 排队数)，用于趋势判定（环形缓冲）</summary>
    private readonly List<(long InFlight, long Pending)> _recentSamples = new();

    /// <summary>保护 <see cref="_recentSamples"/> 的锁</summary>
    private readonly object _sampleLock = new();

    /// <summary>
    /// Redis 多路复用连接，整个进程共享同一连接
    /// </summary>
    private readonly IConnectionMultiplexer _redis;

    /// <summary>
    /// 资源综合评分计算器，持有 CPU/内存/线程池的权重配置
    /// </summary>
    private readonly IPodResourceScoreCalculator _calculator;

    /// <summary>
    /// 当前 Pod 的 IP 地址，由 K8s Downward API 环境变量 POD_IP 注入
    /// </summary>
    private readonly string _podIp;

    /// <summary>
    /// 当前服务监听端口，从 ASPNETCORE_URLS 环境变量解析
    /// </summary>
    private readonly int _port;

    /// <summary>
    /// 服务标识，注入时由调用方指定，用于区分不同服务在 Redis 中的数据
    /// </summary>
    private readonly string _serviceName;

    /// <summary>
    /// 初始化资源上报器。
    /// </summary>
    /// <param name="redis">Redis 多路复用连接</param>
    /// <param name="calculator">资源评分计算器</param>
    /// <param name="serviceName">服务标识，如 "my-service"，用于构造 Redis key 前缀</param>
    /// <exception cref="InvalidOperationException">环境变量 <c>POD_IP</c> 或 <c>ASPNETCORE_URLS</c> 未配置时抛出</exception>
    public PodResourceReporter(
        IConnectionMultiplexer redis,
        IPodResourceScoreCalculator calculator,
        string serviceName)
    {
        _redis = redis;
        _calculator = calculator;
        _serviceName = serviceName;

        _sortedSetKey = $"scheduler:{serviceName}:pods";
        _hashKey = $"scheduler:{serviceName}:snapshots";
        _heartbeatKeyPrefix = $"scheduler:{serviceName}:heartbeat";
        _overloadedKeyPrefix = $"scheduler:{serviceName}:overloaded";
        _overloadInFlightBase = EnvHelper.GetLong("SCHEDULER_OVERLOAD_INFLIGHT", 200);
        _overloadSamples = EnvHelper.GetInt("SCHEDULER_OVERLOAD_SAMPLES", 3);
        _overloadTtlSeconds = EnvHelper.GetInt("SCHEDULER_OVERLOAD_TTL", 30);

        // 从 K8s Downward API 获取 Pod IP，缺失则直接报错，避免匿名数据污染 Redis
        _podIp = Environment.GetEnvironmentVariable("POD_IP")
                 ?? throw new InvalidOperationException(
                     "未检测到环境变量 POD_IP，请检查 Deployment YAML 是否配置了 Downward API 注入 Pod IP。");

        // ASPNETCORE_URLS 由 ASP.NET Core 运行时自动注入，记录服务监听地址；
        // 不存在说明启动流程异常，直接报错避免用错误的默认端口写入 Redis
        var urls = Environment.GetEnvironmentVariable("ASPNETCORE_URLS")
                   ?? throw new InvalidOperationException(
                       "未检测到环境变量 ASPNETCORE_URLS，请检查 launchSettings.json 或 K8s Deployment 是否配置了监听地址。");
        _port = ParsePortFromUrls(urls);
    }

    /// <summary>
    /// 采集当前资源使用情况并上报至 Redis。
    /// </summary>
    /// <param name="cancellationToken"></param>
    public async Task ReportOnceAsync(CancellationToken cancellationToken = default)
    {
        var snapshot = CollectSnapshot();
        await PublishToRedisAsync(snapshot);
    }

    /// <summary>
    /// BackgroundService 主循环：启动后立即上报一次，之后按 <see cref="ReportInterval"/> 周期持续上报。
    /// 使用 <see cref="PeriodicTimer"/> 避免 Task.Delay 累积误差。
    /// 收到取消信号后主动从 Redis 摘除自身，实现毫秒级注销，避免发布窗口内调度器继续向旧 Pod 转发。
    /// </summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(ReportInterval);

        // 启动后立即上报，避免首个周期内调度端无数据
        await ReportOnceAsync(stoppingToken);

        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                await ReportOnceAsync(stoppingToken);
            }
        }
        catch (OperationCanceledException)
        {
            // 正常停机，见 finally 中的主动注销
        }
        finally
        {
            await DeregisterFromRedisAsync();
        }
    }

    /// <summary>
    /// 主动从 Redis 中移除当前 Pod 的全部数据。
    /// 在进程收到 SIGTERM 时调用，将发布切换窗口从 15s（心跳 TTL）缩短为毫秒级。
    /// </summary>
    private async Task DeregisterFromRedisAsync()
    {
        try
        {
            var db = _redis.GetDatabase();
            var member = $"{_podIp}:{_port}";
            await db.SortedSetRemoveAsync(_sortedSetKey, member);
            await db.HashDeleteAsync(_hashKey, member);
            await db.KeyDeleteAsync($"{_heartbeatKeyPrefix}:{member}");
        }
        catch
        {
            // 注销是尽力而为，Redis 不可达时依靠心跳 TTL 自然过期兜底
        }
    }

    /// <summary>
    /// 采集当前进程的 CPU、内存、线程池排队数，组装为 <see cref="PodResourceSnapshot"/>
    /// 并由 <see cref="PodResourceScoreCalculator"/> 计算综合得分。
    /// </summary>
    /// <returns>包含所有指标及综合得分的资源快照</returns>
    private PodResourceSnapshot CollectSnapshot()
    {
        var process = Process.GetCurrentProcess();

        // CPU 使用率：进程累计 CPU 时间 / 墙上时间 / 逻辑核心数，归一化到 [0, 1]
        // 当前实现为自进程启动以来的均值——对于长期运行的进程这是一个合理近似；
        // 后续可引入上一次采样的差值来反映瞬时 CPU 压力
        var startTime = process.StartTime;
        var totalProcessorTime = process.TotalProcessorTime;
        var elapsed = DateTime.UtcNow - startTime.ToUniversalTime();
        var cpuUsage = elapsed.TotalMilliseconds > 0
            ? Math.Min(1.0, totalProcessorTime.TotalMilliseconds / elapsed.TotalMilliseconds / Environment.ProcessorCount)
            : 0;

        // 内存使用率：优先读取 cgroup 容器限制，读不到则使用宿主机总可用内存
        // WorkingSet64 包含进程的物理内存 + 共享内存，接近容器内实际占用
        var containerMemoryLimit = GetContainerMemoryLimit();
        var memoryUsage = containerMemoryLimit > 0
            ? (double)process.WorkingSet64 / containerMemoryLimit
            : (double)process.WorkingSet64 / GC.GetGCMemoryInfo().TotalAvailableMemoryBytes;
        memoryUsage = Math.Min(1.0, Math.Max(0, memoryUsage));

        // 线程池排队工作项数：值越大表示线程池越繁忙，
        // 比 ThreadPool.ThreadCount 更能反映处理请求时等待线程分配的实际压力
        var pendingCount = ThreadPool.PendingWorkItemCount;

        // 进程级在途请求数：慢连接/异步等待型请求长期占用计数，
        // 能反映 CPU/内存/排队无法捕捉的"占坑"压力
        var inFlightCount = Middlewares.InFlightCounter.Current;

        var snapshot = new PodResourceSnapshot
        {
            PodIp = _podIp,
            Port = _port,
            CollectedAt = DateTime.UtcNow,
            CpuUsage = Math.Round(cpuUsage, 4),
            MemoryUsage = Math.Round(memoryUsage, 4),
            PendingWorkItemCount = pendingCount,
            InFlightRequestCount = inFlightCount,
        };

        // 计算综合得分并回填
        snapshot = snapshot with { CompositeScore = _calculator.Calculate(snapshot) };
        return snapshot;
    }

    /// <summary>
    /// 将资源快照写入 Redis。
    /// <list type="bullet">
    /// <item>更新 <c>scheduler:{serviceName}:pods</c> Sorted Set 的 member 及 score</item>
    /// <item>写入 <c>scheduler:{serviceName}:snapshots</c> Hash，field = "ip:port"，value = 完整指标 JSON</item>
    /// <item>刷新 <c>scheduler:{serviceName}:heartbeat:{ip:port}</c> 的 TTL（Hash 不支持按 field 单独过期）</item>
    /// </list>
    /// </summary>
    private async Task PublishToRedisAsync(PodResourceSnapshot snapshot)
    {
        var db = _redis.GetDatabase();
        var json = JsonSerializer.Serialize(snapshot);

        // Sorted Set：member 为 "ip:port"，score 为综合得分
        await db.SortedSetAddAsync(_sortedSetKey, snapshot.RedisMember, snapshot.CompositeScore);

        // Hash：field = "ip:port"，value = 完整资源快照 JSON
        await db.HashSetAsync(_hashKey, snapshot.RedisMember, json);

        // 心跳 key：Hash 不支持按 field 单独设置 TTL，
        // 因此保留独立的心跳 key 用于死 Pod 检测
        await db.StringSetAsync(
            $"{_heartbeatKeyPrefix}:{snapshot.RedisMember}",
            snapshot.CompositeScore,
            TimeSpan.FromSeconds(15));

        // 首次上报时间：SETNX 只写一次，用于控制台"已存活 XX 分钟"
        await db.StringSetAsync(
            $"scheduler:{_serviceName}:firstseen:{snapshot.RedisMember}",
            snapshot.CollectedAt.ToString("O"),
            when: When.NotExists);

        // 过载判定：水位达标 + 连续 N 个采样未回落 → 写标志位；回落 → 删标志位
        await UpdateOverloadStateAsync(db, snapshot);

        // mock 服务级启用标记：UseScheduler(options.MockEnabled=true) 时写入，控制台压测前预检。
        // 值为空串的 key，存在即启用；TTL 略长于上报间隔，上报持续刷新则持续存在。
        if (SchedulerMockState.MockEnabled)
        {
            await db.StringSetAsync($"scheduler:{_serviceName}:mock:enabled", "", TimeSpan.FromSeconds(15));
        }
    }

    /// <summary>
    /// 过载标志位判定（纯背压检测，与请求成本无关）：
    /// <list type="number">
    /// <item><b>水位</b>：在途请求数 ≥ <see cref="_overloadInFlightBase"/>（坑位占满）</item>
    /// <item><b>趋势</b>：最近 <see cref="_overloadSamples"/> 个采样在途数未回落（≥ 上次），
    /// 或排队数持续上涨——说明积压消化不掉，"淹死"而非"健康高峰"</item>
    /// </list>
    /// 连续成立 → 写 scheduler:{svc}:overloaded:{ip:port}（TTL 续期，调度器据此停发新任务）；
    /// 失效回落 → 立即删 key，自动恢复接单。
    /// </summary>
    private async Task UpdateOverloadStateAsync(IDatabase db, PodResourceSnapshot snapshot)
    {
        var member = snapshot.RedisMember;
        var overloadedKey = $"{_overloadedKeyPrefix}:{member}";

        // 判定在单锁内完成：追加采样 + 趋势判断，避免读写竞态
        var overloaded = false;
        lock (_sampleLock)
        {
            _recentSamples.Add((snapshot.InFlightRequestCount, snapshot.PendingWorkItemCount));
            if (_recentSamples.Count > _overloadSamples)
                _recentSamples.RemoveAt(0);

            if (_recentSamples.Count >= _overloadSamples &&
                snapshot.InFlightRequestCount >= _overloadInFlightBase)
            {
                // 趋势：最近采样的在途数存在未回落（≥ 上一采样），
                // 或排队数存在上涨——积压消化不掉，而非健康高峰
                for (var i = _recentSamples.Count - 1; i > 0 && overloaded == false; i--)
                {
                    if (_recentSamples[i].InFlight >= _recentSamples[i - 1].InFlight ||
                        _recentSamples[i].Pending > _recentSamples[i - 1].Pending)
                    {
                        overloaded = true;
                    }
                }
            }
        }

        try
        {
            if (overloaded)
                await db.StringSetAsync(overloadedKey, "1", TimeSpan.FromSeconds(_overloadTtlSeconds));
            else
                await db.KeyDeleteAsync(overloadedKey);
        }
        catch
        {
            // 过载标志写失败仅丢失过载判定，上报与调度不受影响
        }
    }

    /// <summary>
    /// 读取容器内存限制（字节），兼容 cgroup v1 和 v2。
    /// 返回 0 表示未检测到容器环境或读取失败，调用方应 fallback 到宿主机内存指标。
    /// </summary>
    /// <returns>容器内存限制（字节），读不到返回 0</returns>
    private static long GetContainerMemoryLimit()
    {
        // cgroup v2（常见于较新的 Kubernetes 版本）
        if (File.Exists("/sys/fs/cgroup/memory.max"))
        {
            var content = File.ReadAllText("/sys/fs/cgroup/memory.max").Trim();
            if (long.TryParse(content, out var max) && max > 0)
                return max;
        }

        // cgroup v1（常见于较旧的 Kubernetes 版本或 Docker 默认配置）
        // max 值在无限制时为接近 long.MaxValue 的哨兵值，需过滤
        if (File.Exists("/sys/fs/cgroup/memory/memory.limit_in_bytes"))
        {
            var content = File.ReadAllText("/sys/fs/cgroup/memory/memory.limit_in_bytes").Trim();
            if (long.TryParse(content, out var limit) && limit < long.MaxValue / 2)
                return limit;
        }

        return 0;
    }

    /// <summary>
    /// 从 ASPNETCORE_URLS 中解析端口号。
    /// URL 格式为 "http://+:80;https://+:443"（K8s）或 "http://localhost:5000"（本地），
    /// 取分号分隔后的第一个地址中的端口。通配符 + 和 * 会被替换为 localhost 以通过 Uri 解析。
    /// </summary>
    /// <param name="urls">ASPNETCORE_URLS 环境变量的值</param>
    /// <returns>第一个地址的端口号</returns>
    private static int ParsePortFromUrls(string urls)
    {
        var firstUrl = urls.Split(';', StringSplitOptions.RemoveEmptyEntries).First();
        // K8s 中 ASPNETCORE_URLS 为 http://+:80，+ 不是合法主机名，替换后只取端口
        firstUrl = firstUrl.Replace("://+", "://localhost").Replace("://*", "://localhost");
        var uri = new Uri(firstUrl);
        return uri.Port;
    }
}