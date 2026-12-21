using System.Text.Json;
using StackExchange.Redis;

namespace Qiqi.Scheduler.Console.Services;

/// <summary>
/// 控制台 Redis 查询服务。
/// 提供服务列表、Pod 明细、心跳 TTL、首次上报时间的只读查询。
/// </summary>
public sealed class RedisConsoleService
{
    /// <summary>Redis key 公共前缀，与调度器/Reporter 约定一致</summary>
    private const string KeyPrefix = "scheduler";

    /// <summary>Redis 多路复用连接</summary>
    private readonly IConnectionMultiplexer _redis;

    /// <summary>
    /// 初始化控制台 Redis 查询服务。
    /// </summary>
    /// <param name="redis">Redis 多路复用连接</param>
    public RedisConsoleService(IConnectionMultiplexer redis)
    {
        _redis = redis;
    }

    /// <summary>
    /// 扫描 Redis 获取所有服务摘要：Pod 总数、存活/死亡/新上线计数、健康灯色。
    /// </summary>
    /// <returns>服务摘要列表</returns>
    public async Task<List<ServiceSummary>> GetServicesAsync()
    {
        var db = _redis.GetDatabase();
        var result = new List<ServiceSummary>();
        var server = _redis.GetServer(_redis.GetEndPoints().First());
        var pattern = $"{KeyPrefix}:*:pods";

        foreach (var key in server.Keys(pattern: pattern))
        {
            var fullKey = key.ToString();
            var parts = fullKey.Split(':');
            if (parts.Length < 3) continue;
            var svcName = parts[1];

            var aliveCount = 0;
            var deadCount = 0;
            var newPodCount = 0;
            var hasExpiring = false;

            var members = await db.SortedSetRangeByRankWithScoresAsync(fullKey);
            foreach (var entry in members)
            {
                var member = entry.Element.ToString();
                var heartbeatKey = $"{KeyPrefix}:{svcName}:heartbeat:{member}";

                if (await db.KeyExistsAsync(heartbeatKey))
                {
                    aliveCount++;
                    var ttl = await db.KeyTimeToLiveAsync(heartbeatKey);
                    if (ttl.HasValue && ttl.Value.TotalSeconds < 5)
                        hasExpiring = true;

                    var firstSeenKey = $"{KeyPrefix}:{svcName}:firstseen:{member}";
                    var firstSeen = await db.StringGetAsync(firstSeenKey);
                    // firstseen 存的是 UTC（带 Z 后缀），用 DateTimeOffset 保留时区再与 UtcNow 比较，
                    // 避免裸 DateTime.TryParse 转成本地时间(+8)后与 UtcNow 相减导致差值失真、新上线判定永不翻转
                    if (firstSeen.HasValue && DateTimeOffset.TryParse(firstSeen, out var firstSeenTime))
                    {
                        if ((DateTime.UtcNow - firstSeenTime.UtcDateTime).TotalMinutes < 2)
                            newPodCount++;
                    }
                }
                else
                {
                    deadCount++;
                }
            }

            var health = aliveCount > 0
                ? (hasExpiring ? "yellow" : "green")
                : "red";

            // 降级 pod 数：scan 该服务的 degraded 快照 key 计数（TTL 35s，存在即降级中）
            var degradedCount = 0;
            foreach (var _ in server.Keys(pattern: $"{KeyPrefix}:{svcName}:degraded:*"))
                degradedCount++;

            // 过载 pod 数：scan 该服务的 overloaded 标志 key 计数（TTL 30s，存在即过载中）
            var overloadedCount = 0;
            foreach (var _ in server.Keys(pattern: $"{KeyPrefix}:{svcName}:overloaded:*"))
                overloadedCount++;

            // mock 启用标记：scheduler:{svc}:mock:enabled 由启用 mock 的 Pod 上报刷新（TTL 15s）
            var mockEnabled = await db.KeyExistsAsync($"{KeyPrefix}:{svcName}:mock:enabled");

            result.Add(new ServiceSummary
            {
                Name = svcName,
                PodCount = aliveCount + deadCount,
                AliveCount = aliveCount,
                DeadCount = deadCount,
                NewPodCount = newPodCount,
                DegradedCount = degradedCount,
                OverloadedCount = overloadedCount,
                MockEnabled = mockEnabled,
                Health = health
            });
        }

        return result;
    }

    /// <summary>
    /// 从 Redis 读取指定服务下处于降级状态的 Pod。
    /// 降级快照由 Scheduler 进程的 RedisPodResolver 写入（key: scheduler:{svc}:degraded:{ip:port}），
    /// 控制台只读，与调度器以 Redis 契约解耦。
    /// </summary>
    /// <param name="serviceName">服务标识</param>
    /// <returns>member → (连续失败次数, 降级到期时间) 字典，无降级为空字典</returns>
    public async Task<Dictionary<string, (int FailCount, DateTime Until)>> GetDegradedPodsAsync(string serviceName)
    {
        var db = _redis.GetDatabase();
        var result = new Dictionary<string, (int, DateTime)>();
        var server = _redis.GetServer(_redis.GetEndPoints().First());
        var pattern = $"{KeyPrefix}:{serviceName}:degraded:*";

        foreach (var key in server.Keys(pattern: pattern))
        {
            var fullKey = key.ToString();
            // key 格式 scheduler:{svc}:degraded:{ip:port}，member 含冒号，取 degraded 之后的所有段
            var marker = $"{KeyPrefix}:{serviceName}:degraded:";
            var member = fullKey[marker.Length..];

            var json = await db.StringGetAsync(fullKey);
            if (!json.HasValue) continue;

            try
            {
                using var doc = JsonDocument.Parse(json.ToString());
                var failCount = doc.RootElement.GetProperty("failCount").GetInt32();
                var untilRaw = doc.RootElement.GetProperty("degradedUntil").GetString();
                if (untilRaw is not null && DateTime.TryParse(untilRaw, out var until))
                    result[member] = (failCount, until);
            }
            catch
            {
                // 忽略格式损坏的降级快照
            }
        }

        return result;
    }

    /// <summary>
    /// 查询指定服务下处于过载状态的 Pod。
    /// 过载标志由 Reporter 进程判定持续过载后写入（key: scheduler:{svc}:overloaded:{ip:port}），
    /// 控制台只读，与调度器/Reporter 以 Redis 契约解耦。
    /// </summary>
    /// <param name="serviceName">服务标识</param>
    /// <returns>过载 Pod 地址集合，无过载为空集合</returns>
    public Task<HashSet<string>> GetOverloadedPodsAsync(string serviceName)
    {
        var result = new HashSet<string>();
        var server = _redis.GetServer(_redis.GetEndPoints().First());
        var prefix = $"{KeyPrefix}:{serviceName}:overloaded:";
        foreach (var key in server.Keys(pattern: $"{prefix}*"))
        {
            var fullKey = key.ToString();
            // key 格式 scheduler:{svc}:overloaded:{ip:port}，member 含冒号，取 overloaded 之后的所有段
            result.Add(fullKey[prefix.Length..]);
        }
        return Task.FromResult(result);
    }

    /// <summary>
    /// 查询指定服务下被手动屏蔽的 Pod 集合。
    /// 屏蔽标志由控制台写入（scheduler:{svc}:blocked:{ip:port}），调度器选路时跳过。
    /// </summary>
    /// <param name="serviceName">服务标识</param>
    /// <returns>被屏蔽 Pod 地址集合</returns>
    public Task<HashSet<string>> GetBlockedPodsAsync(string serviceName)
    {
        var result = new HashSet<string>();
        var server = _redis.GetServer(_redis.GetEndPoints().First());
        var prefix = $"{KeyPrefix}:{serviceName}:blocked:";
        foreach (var key in server.Keys(pattern: $"{prefix}*"))
        {
            result.Add(key.ToString()[prefix.Length..]);
        }
        return Task.FromResult(result);
    }

    /// <summary>
    /// 手动屏蔽一个 Pod：写 scheduler:{svc}:blocked:{ip:port}（无 TTL，需手动恢复）。
    /// 调度器选路时任何一轮都跳过被屏蔽的 Pod。
    /// </summary>
    /// <param name="serviceName">服务标识</param>
    /// <param name="member">Pod 地址（ip:port）</param>
    /// <returns>无</returns>
    public async Task BlockPodAsync(string serviceName, string member)
    {
        var db = _redis.GetDatabase();
        await db.StringSetAsync($"{KeyPrefix}:{serviceName}:blocked:{member}", DateTime.UtcNow.ToString("O"));
    }

    /// <summary>
    /// 恢复被手动屏蔽的 Pod：删除屏蔽标志，即刻恢复接单。
    /// </summary>
    /// <param name="serviceName">服务标识</param>
    /// <param name="member">Pod 地址（ip:port）</param>
    /// <returns>无</returns>
    public async Task UnblockPodAsync(string serviceName, string member)
    {
        var db = _redis.GetDatabase();
        await db.KeyDeleteAsync($"{KeyPrefix}:{serviceName}:blocked:{member}");
    }

    /// <summary>
    /// 查询指定服务的全部 Pod 明细：综合分、心跳 TTL、首次上报时间、资源快照 JSON。
    /// 降级状态由调用方通过 <see cref="PodDetail.DegradedFailCount"/> 附加，此处不填充。
    /// </summary>
    /// <param name="serviceName">服务标识</param>
    /// <returns>Pod 明细列表，按 Sorted Set 分数升序</returns>
    public async Task<List<PodDetail>> GetPodDetailsAsync(string serviceName)
    {
        var db = _redis.GetDatabase();
        var result = new List<PodDetail>();
        var sortedSetKey = $"{KeyPrefix}:{serviceName}:pods";
        var hashKey = $"{KeyPrefix}:{serviceName}:snapshots";

        var members = await db.SortedSetRangeByRankWithScoresAsync(sortedSetKey);
        foreach (var entry in members)
        {
            var member = entry.Element.ToString();
            var score = entry.Score;
            var heartbeatKey = $"{KeyPrefix}:{serviceName}:heartbeat:{member}";
            var firstSeenKey = $"{KeyPrefix}:{serviceName}:firstseen:{member}";

            var heartbeatExists = await db.KeyExistsAsync(heartbeatKey);
            TimeSpan? ttl = null;
            if (heartbeatExists)
                ttl = await db.KeyTimeToLiveAsync(heartbeatKey);

            var firstSeenRaw = await db.StringGetAsync(firstSeenKey);
            DateTime? firstSeen = null;
            if (firstSeenRaw.HasValue && DateTime.TryParse(firstSeenRaw, out var fs))
                firstSeen = fs;

            var snapshotJson = await db.HashGetAsync(hashKey, member);
            PodResourceSnapshotData? snapshot = null;
            if (snapshotJson.HasValue)
            {
                try { snapshot = JsonSerializer.Deserialize<PodResourceSnapshotData>(snapshotJson!); }
                catch { /* 忽略损坏的 JSON */ }
            }

            var status = heartbeatExists
                ? (ttl.HasValue && ttl.Value.TotalSeconds < 5 ? "warning" : "alive")
                : "dead";

            result.Add(new PodDetail
            {
                Member = member,
                Score = score,
                Status = status,
                HeartbeatTtlSeconds = ttl?.TotalSeconds,
                FirstSeenAt = firstSeen,
                Snapshot = snapshot
            });
        }

        return result;
    }
}

/// <summary>
/// 服务摘要视图模型，对应前端首页服务卡片。
/// </summary>
public sealed class ServiceSummary
{
    /// <summary>服务标识（如 "my-service"）</summary>
    public string Name { get; init; } = string.Empty;

    /// <summary>Pod 总数（存活 + 已死）</summary>
    public int PodCount { get; init; }

    /// <summary>存活 Pod 数（心跳有效）</summary>
    public int AliveCount { get; init; }

    /// <summary>已死 Pod 数（心跳过期但仍未清理）</summary>
    public int DeadCount { get; init; }

    /// <summary>新上线 Pod 数（存活 < 2 分钟），用于发布模式观测</summary>
    public int NewPodCount { get; init; }

    /// <summary>已降级 Pod 数（降级快照存在且未过期）</summary>
    public int DegradedCount { get; init; }

    /// <summary>过载 Pod 数（过载标志存在且未过期），容量不足提示扩容</summary>
    public int OverloadedCount { get; init; }

    /// <summary>该服务是否启用了 mock 测试接口（存在 mock:enabled 标记），供压测工具预检</summary>
    public bool MockEnabled { get; init; }

    /// <summary>健康状态："green" / "yellow" / "red"</summary>
    public string Health { get; init; } = "red";
}

/// <summary>
/// Pod 明细视图模型，对应前端 Pod 表格行。
/// </summary>
public sealed class PodDetail
{
    /// <summary>Pod 地址（ip:port）</summary>
    public string Member { get; init; } = string.Empty;

    /// <summary>综合得分（越低越空闲）</summary>
    public double Score { get; init; }

    /// <summary>Pod 状态："alive" / "warning"（心跳 < 5s）/ "dead"</summary>
    public string Status { get; init; } = "dead";

    /// <summary>心跳剩余秒数，null 表示已过期</summary>
    public double? HeartbeatTtlSeconds { get; init; }

    /// <summary>首次上报时间（UTC），null 表示记录不存在</summary>
    public DateTime? FirstSeenAt { get; init; }

    /// <summary>Redis Hash 中存储的完整资源快照，null 表示读取失败</summary>
    public PodResourceSnapshotData? Snapshot { get; init; }

    /// <summary>降级连续失败次数，由 RedisPodResolver 注入</summary>
    public int? DegradedFailCount { get; set; }

    /// <summary>降级到期时间（UTC），由 RedisPodResolver 注入</summary>
    public DateTime? DegradedUntil { get; set; }

    /// <summary>是否处于过载状态（过载标志 key 存在），由调用方注入</summary>
    public bool? Overloaded { get; set; }

    /// <summary>是否被手动屏蔽（屏蔽标志 key 存在），由调用方注入</summary>
    public bool? Blocked { get; set; }
}

/// <summary>
/// 资源快照数据（仅控制台读取，与 Reporter 端的 PodResourceSnapshot 对应）。
/// </summary>
public sealed class PodResourceSnapshotData
{
    /// <summary>Pod IP 地址</summary>
    public string PodIp { get; init; } = string.Empty;

    /// <summary>服务端口</summary>
    public int Port { get; init; }

    /// <summary>采集时间戳（UTC）</summary>
    public DateTime CollectedAt { get; init; }

    /// <summary>CPU 使用率（0.0~1.0）</summary>
    public double CpuUsage { get; init; }

    /// <summary>内存使用率（0.0~1.0）</summary>
    public double MemoryUsage { get; init; }

    /// <summary>线程池排队工作项数</summary>
    public long PendingWorkItemCount { get; init; }

    /// <summary>进程级在途请求数（InFlight），由业务服务中间件统计</summary>
    public long InFlightRequestCount { get; init; }

    /// <summary>综合资源得分</summary>
    public double CompositeScore { get; init; }
}