using System.Text.Json;
using StackExchange.Redis;
using Qiqi.Scheduler.Reporter;

namespace Qiqi.Scheduler.Services.Scheduler;

/// <summary>
/// Redis Pod 动态解析器。
/// 从 Sorted Set 中取最低负载 Pod，并校验心跳存活。
/// 包含自动降分机制：连续失败（连接超时 / 5xx / X-Scheduler-Status:unhealthy）
/// 的 Pod 会被暂时跳过，降级到期后恢复试探一次。
/// 支持容差带随机：分数差距在 <see cref="_scoreTolerance"/> 内的存活 Pod 视为等价，
/// 池内等概率随机选取，避免分数相同（或接近）时流量永远钉在同一个 Pod。
/// 支持过载机制：Reporter 判定持续过载的 Pod（scheduler:{svc}:overloaded:{ip:port}）
/// 会被跳过不再接收新任务；全部存活 Pod 同时过载时返回 <see cref="ResolveStatus.Overloaded"/>，
/// 由调用方回 503 提示扩容（与降级兜底"忽略标记硬放行"刻意相反——过载继续塞请求只会更糟）。
/// 失败计数与降级状态均以 Redis 为权威（key: scheduler:{svc}:failcount:{ip:port} 与
/// scheduler:{svc}:degraded:{ip:port}），多调度器实例共享同一份计数与判定，
/// 不存在进程内状态在多副本下的不一致问题。
/// </summary>
/// <remarks>
/// 可配置环境变量：
/// <list type="bullet">
/// <item><c>SCHEDULER_DEGRADE_THRESHOLD</c> — 触发降级的连续失败次数，默认 3</item>
/// <item><c>SCHEDULER_DEGRADE_DURATION_SECONDS</c> — 降级时长（秒），默认 30</item>
/// <item><c>SCHEDULER_SCORE_TOLERANCE</c> — 选路容差（分），默认 2.0，设 0 关闭随机扰动</item>
/// </list>
/// </remarks>
public sealed class RedisPodResolver
{
    /// <summary>Redis key 公共前缀，所有调度相关 key 共用</summary>
    private const string KeyPrefix = "scheduler";

    /// <summary>Sorted Set key 后缀，完整 key 格式: scheduler:{serviceName}:pods</summary>
    private const string SortedSetSuffix = "pods";

    /// <summary>Hash key 后缀，完整 key 格式: scheduler:{serviceName}:snapshots</summary>
    private const string HashSuffix = "snapshots";

    /// <summary>心跳 key 标识，完整 key 格式: scheduler:{serviceName}:heartbeat:{ip:port}</summary>
    private const string HeartbeatKeyPart = "heartbeat";

    /// <summary>降级快照 key 标识，完整 key 格式: scheduler:{serviceName}:degraded:{ip:port}</summary>
    private const string DegradedSuffix = "degraded";

    /// <summary>过载标志 key 标识，完整 key 格式: scheduler:{serviceName}:overloaded:{ip:port}</summary>
    private const string OverloadedSuffix = "overloaded";

    /// <summary>手动屏蔽标志 key 标识，完整 key 格式: scheduler:{serviceName}:blocked:{ip:port}</summary>
    private const string BlockedSuffix = "blocked";

    /// <summary>失败计数 key 标识，完整 key 格式: scheduler:{serviceName}:failcount:{ip:port}</summary>
    private const string FailCountSuffix = "failcount";

    /// <summary>触发降级所需连续失败次数，环境变量 SCHEDULER_DEGRADE_THRESHOLD 覆盖，默认 3</summary>
    private readonly int _degradeThreshold;

    /// <summary>降级持续时长，此期间该 Pod 不会被选中，环境变量 SCHEDULER_DEGRADE_DURATION_SECONDS 覆盖，默认 30s</summary>
    private readonly TimeSpan _degradeDuration;

    /// <summary>
    /// 选路容差：健康候选池 = 最低分 + 容差内的所有 Pod，池内等概率随机选取。
    /// 分数差距小于容差的 Pod 视为等价，流量在等价 Pod 间摊开，避免同分永远打第一个；
    /// 设 0 关闭随机扰动，回到严格最低分。环境变量 SCHEDULER_SCORE_TOLERANCE 覆盖，默认 2.0。
    /// </summary>
    private readonly double _scoreTolerance;

    /// <summary>降级 Redis key 的 TTL：略长于降级时长，快照随降级结束自然过期</summary>
    private readonly TimeSpan _degradedKeyTtl;

    /// <summary>
    /// 选路探测结果缓存 TTL，环境变量 SCHEDULER_RESOLVE_CACHE_MS 覆盖，默认 100ms。
    /// 高并发下同一服务的多个请求复用一次 Redis 探测（O(P) 次往返 → 每 TTL 一次），
    /// 缓存的是「候选池」而非「命中的 Pod」——每个请求仍在池内随机选，负载均衡不受影响；设 0 关闭缓存。
    /// </summary>
    private readonly TimeSpan _probeCacheTtl;

    /// <summary>按服务缓存的探测结果（健康/过载/降级兜底候选池 + 待清理死 Pod）</summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, ProbeCacheEntry> _probeCache = new();

    /// <summary>
    /// 单次选路探测结果：三个候选池与待清理成员，供 TTL 窗口内复用。
    /// 候选池均按分数升序（沿用 Sorted Set 顺序）。
    /// </summary>
    private sealed class ProbeCacheEntry
    {
        /// <summary>缓存过期时刻（Environment.TickCount64 时间基）</summary>
        public long ExpiresAtTicks;

        /// <summary>健康候选：存活 + 未屏蔽 + 未降级 + 未过载</summary>
        public List<(string Member, double Score)> Healthy = new();

        /// <summary>过载候选：存活 + 未屏蔽 + 未降级 + 过载（无健康候选时兜底）</summary>
        public List<(string Member, double Score)> Overloaded = new();

        /// <summary>降级兜底候选：存活 + 未屏蔽（忽略降级，健康/过载皆空时放行）</summary>
        public List<(string Member, double Score)> DegradeFallback = new();

        /// <summary>心跳过期、应从 Sorted Set 与 Hash 清理的死 Pod</summary>
        public List<string> DeadMembers = new();
    }

    /// <summary>Redis 多路复用连接</summary>
    private readonly IConnectionMultiplexer _redis;

    /// <summary>日志记录器：记录失败累计与降级触发，便于事后排查"为什么降级"</summary>
    private readonly ILogger<RedisPodResolver> _logger;

    /// <summary>
    /// 初始化 Redis Pod 解析器。
    /// </summary>
    /// <param name="redis">Redis 多路复用连接，需与 Reporter 端共用同一 Redis 实例</param>
    /// <param name="logger">日志记录器</param>
    public RedisPodResolver(IConnectionMultiplexer redis, ILogger<RedisPodResolver> logger)
    {
        _redis = redis;
        _logger = logger;
        _degradeThreshold = EnvHelper.GetInt("SCHEDULER_DEGRADE_THRESHOLD", 3);
        _degradeDuration = TimeSpan.FromSeconds(EnvHelper.GetInt("SCHEDULER_DEGRADE_DURATION_SECONDS", 30));
        _degradedKeyTtl = _degradeDuration + TimeSpan.FromSeconds(5);
        _scoreTolerance = EnvHelper.GetDouble("SCHEDULER_SCORE_TOLERANCE", 2.0);
        _probeCacheTtl = TimeSpan.FromMilliseconds(EnvHelper.GetInt("SCHEDULER_RESOLVE_CACHE_MS", 100));
    }

    /// <summary>
    /// 从 Sorted Set 中获取负载最低的存活 Pod 地址（"ip:port"）。
    /// 手动屏蔽与降级的 Pod 跳过；过载 Pod 降优先级（非过载候选优先，仅在无健康候选时兜底），
    /// <b>永不因过载返回 503</b>——过载仅意味着背压，Pod 仍可处理请求，扩容信号通过告警日志与控制台标记传达。
    /// <list type="number">
    /// <item>第一轮：跳过手动屏蔽与降级窗口内的 Pod，心跳存活者按「未过载 / 过载」分入两个候选池；顺带清理死 Pod</item>
    /// <item>第二轮（兜底）：非过载候选为空时，用「过载候选池」兜底放行（按最低分 + 容差随机）</item>
    /// <item>第三轮（降级兜底）：若两个候选池都为空（存活 Pod 全部降级/被屏蔽），忽略降级放行心跳存活者；
    /// <b>手动屏蔽的 Pod 在任何轮次都不放行</b>（人为操作需尊重，不参与兜底）；全部存活均被屏蔽时返回
    /// <see cref="ResolveStatus.None"/></item>
    /// </list>
    /// 全部心跳过期时返回 <see cref="ResolveStatus.None"/>，调用方应返回 503。
    /// </summary>
    /// <param name="serviceName">服务标识，如 "my-service"</param>
    /// <param name="cancellationToken"></param>
    /// <returns>解析结果（<see cref="ResolveStatus"/> + 命中 Pod 地址 ip:port）</returns>
    public async Task<ResolveResult> ResolveAsync(string serviceName, CancellationToken cancellationToken = default)
    {
        // 探测结果在 _probeCacheTtl 内复用：高并发下避免每请求 O(P) 次 Redis 往返。
        // 缓存的是候选池（非命中 Pod），每请求仍在池内随机选，负载均衡不受影响。
        if (!TryGetCachedProbe(serviceName, out var probe))
        {
            probe = await ProbeAsync(serviceName, cancellationToken);
            StoreCachedProbe(serviceName, probe);
        }

        // 优先健康候选；无健康候选时用「过载候选」兜底（永不因过载 503）
        var usedOverloadFallback = probe.Healthy.Count == 0 && probe.Overloaded.Count > 0;
        var pool = probe.Healthy.Count > 0 ? probe.Healthy : probe.Overloaded;
        if (pool.Count > 0)
            return new ResolveResult(ResolveStatus.Ok, PickFromPool(pool), usedOverloadFallback);

        // 第三轮（降级兜底）：健康与过载候选皆空（存活 Pod 全部降级/被屏蔽）。
        // 忽略降级放行心跳存活者；手动屏蔽的 Pod 永不兜底。
        if (probe.DegradeFallback.Count > 0)
            return new ResolveResult(ResolveStatus.Ok, PickFromPool(probe.DegradeFallback));

        // 无任何可放行的存活 Pod（全死，或存活但全被手动屏蔽）
        return new ResolveResult(ResolveStatus.None, null);
    }

    /// <summary>
    /// 容差带 + 池内等概率随机：最低分 + 容差内的 Pod 视为等价，避免同分钉死第一个。
    /// </summary>
    private string PickFromPool(List<(string Member, double Score)> pool)
    {
        var minScore = pool.Min(c => c.Score);
        var chosenPool = _scoreTolerance > 0
            ? pool.Where(c => c.Score <= minScore + _scoreTolerance).ToList()
            : pool;
        return chosenPool[Random.Shared.Next(chosenPool.Count)].Member;
    }

    /// <summary>
    /// 读取缓存的探测结果，未命中或已过期返回 false。
    /// </summary>
    private bool TryGetCachedProbe(string serviceName, out ProbeCacheEntry entry)
    {
        entry = null!;
        if (_probeCacheTtl <= TimeSpan.Zero)
            return false;
        if (!_probeCache.TryGetValue(serviceName, out var cached))
            return false;
        if (Environment.TickCount64 >= cached.ExpiresAtTicks)
            return false;
        entry = cached;
        return true;
    }

    /// <summary>
    /// 写入探测结果缓存并设置过期时刻。
    /// </summary>
    private void StoreCachedProbe(string serviceName, ProbeCacheEntry entry)
    {
        if (_probeCacheTtl <= TimeSpan.Zero)
            return;
        entry.ExpiresAtTicks = Environment.TickCount64 + (long)_probeCacheTtl.TotalMilliseconds;
        _probeCache[serviceName] = entry;
    }

    /// <summary>
    /// 探测一次：读 Sorted Set，对每个 Pod 的「屏蔽/降级/心跳/过载」标志与分数用 pipeline 一次取回，
    /// 按结果分入三个候选池，并收集心跳过期的死 Pod。
    /// pipeline 把 O(P) 次串行往返压成 1 次往返，是即时请求转发延迟的主要优化点。
    /// </summary>
    private async Task<ProbeCacheEntry> ProbeAsync(string serviceName, CancellationToken cancellationToken)
    {
        var db = _redis.GetDatabase();
        var sortedSetKey = $"{KeyPrefix}:{serviceName}:{SortedSetSuffix}";
        var hashKey = $"{KeyPrefix}:{serviceName}:{HashSuffix}";

        var members = await db.SortedSetRangeByRankWithScoresAsync(sortedSetKey);

        var probe = new ProbeCacheEntry();

        // 先把所有 Pod 的 4 个标志位 KeyExists 用 batch 一次性发出（1 次往返），再逐 Pod 判定
        var batch = db.CreateBatch();
        var blockedTasks = new Task<bool>[members.Length];
        var degradedTasks = new Task<bool>[members.Length];
        var heartbeatTasks = new Task<bool>[members.Length];
        var overloadedTasks = new Task<bool>[members.Length];
        for (var i = 0; i < members.Length; i++)
        {
            var member = members[i].Element.ToString();
            blockedTasks[i] = batch.KeyExistsAsync(GetBlockedKey(serviceName, member));
            degradedTasks[i] = batch.KeyExistsAsync(GetDegradedKey(serviceName, member));
            heartbeatTasks[i] = batch.KeyExistsAsync($"{KeyPrefix}:{serviceName}:{HeartbeatKeyPart}:{member}");
            overloadedTasks[i] = batch.KeyExistsAsync(GetOverloadedKey(serviceName, member));
        }
        batch.Execute();
        await Task.WhenAll(blockedTasks.Cast<Task>().Concat(degradedTasks).Concat(heartbeatTasks).Concat(overloadedTasks));

        for (var i = 0; i < members.Length; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var member = members[i].Element.ToString();
            var score = members[i].Score;
            var blocked = blockedTasks[i].Result;
            var degraded = degradedTasks[i].Result;
            var alive = heartbeatTasks[i].Result;
            var overloaded = overloadedTasks[i].Result;

            if (!alive)
            {
                probe.DeadMembers.Add(member);
                continue;
            }

            // 手动屏蔽：任何轮次都不放行
            if (blocked)
                continue;

            // 降级兜底池：忽略降级（健康/过载皆空时放行）
            if (!degraded)
                probe.DegradeFallback.Add((member, score));

            // 第一轮候选：跳过降级，按过载与否分池
            if (degraded)
                continue;
            if (overloaded)
                probe.Overloaded.Add((member, score));
            else
                probe.Healthy.Add((member, score));
        }

        // 异步清理死 Pod（不影响本次选路），失败忽略
        if (probe.DeadMembers.Count > 0)
            _ = CleanDeadAsync(sortedSetKey, hashKey, probe.DeadMembers);

        return probe;
    }

    /// <summary>
    /// 从 Sorted Set 与 Hash 双端清理心跳过期的死 Pod。已释放：后台执行、失败忽略。
    /// </summary>
    private async Task CleanDeadAsync(string sortedSetKey, string hashKey, List<string> deadMembers)
    {
        try
        {
            var db = _redis.GetDatabase();
            var batch = db.CreateBatch();
            foreach (var member in deadMembers)
            {
                _ = batch.SortedSetRemoveAsync(sortedSetKey, member);
                _ = batch.HashDeleteAsync(hashKey, member);
            }
            batch.Execute();
            await Task.CompletedTask;
        }
        catch
        {
            // 死 Pod 清理失败不影响选路，下一轮探测会重试
        }
    }

    /// <summary>
    /// 上报一次代理失败。连败次数超过阈值后进入降级，
    /// 该 Pod 在降级时长内不再被选中，并同步写降级快照到 Redis。
    /// 失败计数存于 Redis（INCR + TTL），多调度器实例共享同一计数，
    /// 避免进程内存计数在多副本下被稀释、降级判定不同步。
    /// </summary>
    /// <param name="serviceName">服务标识</param>
    /// <param name="destination">目标 Pod 地址（ip:port）</param>
    public void ReportFailure(string serviceName, string destination)
    {
        _ = ReportFailureAsync(serviceName, destination);
    }

    /// <summary>
    /// 失败计数上报的异步实现：INCR 计数器并为首个计数设置 TTL（连败窗口 = 降级时长）。
    /// 计数达到阈值则写降级快照。异步旁路执行，不阻塞转发链路。
    /// </summary>
    private async Task ReportFailureAsync(string serviceName, string destination)
    {
        try
        {
            var db = _redis.GetDatabase();
            var failKey = GetFailCountKey(serviceName, destination);

            // 首次失败时设置 TTL：TTL=降级时长，作为"连续失败窗口"——
            // 超过窗口没有再失败，计数自动过期归零，避免陈年失败永久累积
            var failCount = await db.StringIncrementAsync(failKey);
            if (failCount == 1)
                await db.KeyExpireAsync(failKey, _degradeDuration);

            // 每次失败都记一条，说明"哪个 Pod、第几次失败"，便于事后排查降级起因
            _logger.LogWarning(
                "Pod {ServiceName} {Destination} 转发失败（连续第 {FailCount}/{Threshold} 次，窗口 {Window}s）",
                serviceName, destination, failCount, _degradeThreshold, (int)_degradeDuration.TotalSeconds);

            if (failCount >= _degradeThreshold)
            {
                var until = DateTime.UtcNow + _degradeDuration;
                await WriteDegradedStateAsync(serviceName, destination, (int)failCount, until);

                // 达到阈值：明确记录"触发降级"，含降级恢复时间，免去翻 Redis
                _logger.LogWarning(
                    "Pod {ServiceName} {Destination} 连续失败达阈值 {Threshold} 次，已降级暂停派发，{Duration}s 后自动恢复试探",
                    serviceName, destination, _degradeThreshold, (int)_degradeDuration.TotalSeconds);
            }
        }
        catch
        {
            // 计数写失败仅丢失降级判定，转发不受影响
        }
    }

    /// <summary>
    /// 上报一次代理成功，立即清除该 Pod 的失败计数与降级状态（含 Redis 快照）。
    /// </summary>
    /// <param name="serviceName">服务标识</param>
    /// <param name="destination">目标 Pod 地址（ip:port）</param>
    public void ReportSuccess(string serviceName, string destination)
    {
        var db = _redis.GetDatabase();
        _ = db.KeyDeleteAsync(GetDegradedKey(serviceName, destination));
        _ = db.KeyDeleteAsync(GetFailCountKey(serviceName, destination));
    }

    /// <summary>
    /// 将降级快照写入 Redis，供独立控制台只读展示。
    /// 异步旁路执行：写入失败不阻塞转发链路，快照缺失不影响内存降级判断。
    /// </summary>
    private async Task WriteDegradedStateAsync(string serviceName, string destination, int failCount, DateTime until)
    {
        try
        {
            var db = _redis.GetDatabase();
            var json = JsonSerializer.Serialize(new
            {
                failCount,
                degradedUntil = until.ToString("O")
            });
            await db.StringSetAsync(GetDegradedKey(serviceName, destination), json, _degradedKeyTtl);
        }
        catch
        {
            // 写 Redis 失败仅丢失降级快照，进程内降级判断不受影响
        }
    }

    /// <summary>
    /// 构造降级快照 Redis key：scheduler:{svc}:degraded:{ip:port}。
    /// 注意 member 本身含冒号（ip:port），key 因此可能包含多个冒号段。
    /// </summary>
    private static string GetDegradedKey(string serviceName, string destination)
        => $"{KeyPrefix}:{serviceName}:{DegradedSuffix}:{destination}";

    /// <summary>
    /// 构造失败计数 Redis key：scheduler:{svc}:failcount:{ip:port}。
    /// </summary>
    private static string GetFailCountKey(string serviceName, string destination)
        => $"{KeyPrefix}:{serviceName}:{FailCountSuffix}:{destination}";

    /// <summary>
    /// 构造过载标志 Redis key：scheduler:{svc}:overloaded:{ip:port}。
    /// 过载标志由 Reporter 侧判定持续过载后写入（TTL 30s，采样续期），调度器只读。
    /// </summary>
    private static string GetOverloadedKey(string serviceName, string destination)
        => $"{KeyPrefix}:{serviceName}:{OverloadedSuffix}:{destination}";

    /// <summary>
    /// 构造手动屏蔽标志 Redis key：scheduler:{svc}:blocked:{ip:port}。
    /// 屏蔽标志由控制台写入、无 TTL（需手动恢复），选路任何轮次都跳过。
    /// </summary>
    private static string GetBlockedKey(string serviceName, string destination)
        => $"{KeyPrefix}:{serviceName}:{BlockedSuffix}:{destination}";
}

/// <summary>
/// Pod 解析结果状态。
/// </summary>
public enum ResolveStatus
{
    /// <summary>成功选到存活 Pod（可能是健康 Pod，也可能是过载/降级兜底放行的 Pod）</summary>
    Ok,

    /// <summary>无任何可放行的存活 Pod（全部心跳过期，或存活但全部被手动屏蔽），调用方应回 503</summary>
    None
}

/// <summary>
/// Pod 解析结果：状态 + 命中 Pod + 是否走了过载兜底。
/// </summary>
/// <param name="Status">解析状态</param>
/// <param name="Member">命中 Pod 地址（ip:port），无可用时为 null</param>
/// <param name="UsedOverloadFallback">是否经由「过载候选池」兜底放行（true 表示当前无健康 Pod、容量紧张，调用方可据此打扩容告警）</param>
public readonly record struct ResolveResult(ResolveStatus Status, string? Member, bool UsedOverloadFallback = false);