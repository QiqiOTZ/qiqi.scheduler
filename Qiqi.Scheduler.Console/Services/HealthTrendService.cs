using StackExchange.Redis;

namespace Qiqi.Scheduler.Console.Services;

/// <summary>
/// 健康趋势采集与查询服务：采集各服务降级/过载的**事件数**（每分钟新进入降级的 Pod 数、新进入过载的 Pod 数），
/// 写入 Redis 分钟桶（TTL 48h），供趋势图按时间范围展示"每分钟发生过多少次降级/过载事故"。
/// 调度器/Reporter 写入的 degraded/overloaded 快照是"当前瞬时值"，没有历史；
/// 本服务在控制台进程内按 3s 采样、检测状态跳变（只计"新进入"，持续降级不重复计），攒出可回溯的事件历史。
/// </summary>
public sealed class HealthTrendService : IHostedService, IDisposable
{
    /// <summary>采样间隔（与看板轮询节奏一致，3 秒）</summary>
    private static readonly TimeSpan SampleInterval = TimeSpan.FromSeconds(3);

    /// <summary>健康桶 TTL（与其它分钟桶一致，48 小时）</summary>
    private static readonly TimeSpan BucketTtl = TimeSpan.FromHours(48);

    /// <summary>
    /// 事件去重键 TTL：Pod 新进入降级/过载时置一个临时键，TTL 内持续采样不再重复计；
    /// 覆盖一次降级时长（默认 30s）即可，恢复后键过期，再次降级可重新计。
    /// </summary>
    private static readonly TimeSpan EventTtl = TimeSpan.FromSeconds(60);

    /// <summary>Redis key 公共前缀</summary>
    private const string KeyPrefix = "scheduler";

    private readonly IConnectionMultiplexer _redis;
    private Timer? _timer;

    /// <summary>
    /// 初始化健康趋势服务。
    /// </summary>
    /// <param name="redis">Redis 连接</param>
    public HealthTrendService(IConnectionMultiplexer redis)
    {
        _redis = redis;
    }

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken)
    {
        _timer = new Timer(_ => SampleAll(), null, SampleInterval, SampleInterval);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task StopAsync(CancellationToken cancellationToken)
    {
        _timer?.Dispose();
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public void Dispose() => _timer?.Dispose();

    /// <summary>
    /// 查询指定服务最近 N 分钟的健康趋势（每分钟新发生的降级/过载事件数）。
    /// 批量 MGET 取回窗口内全部桶（不再逐分钟往返），长范围按分钟降采样以减少点数。
    /// </summary>
    /// <param name="serviceName">服务标识</param>
    /// <param name="minutes">查询最近 N 分钟</param>
    /// <returns>逐（降采样）点事件计数（时间 / 新降级数 / 新过载数）</returns>
    public async Task<List<HealthSample>> GetTrendAsync(string serviceName, int minutes)
    {
        var db = _redis.GetDatabase();
        var minuteCount = Math.Max(minutes, 1);
        var endCeil = new DateTime(DateTime.UtcNow.Year, DateTime.UtcNow.Month, DateTime.UtcNow.Day,
            DateTime.UtcNow.Hour, DateTime.UtcNow.Minute, 0, DateTimeKind.Utc);
        var firstMinute = endCeil.AddMinutes(-(minuteCount - 1));

        // 长范围降采样（与统计图口径一致）：单点覆盖多个分钟
        var bucketMinutes = minuteCount > 1440 ? 10 : minuteCount > 360 ? 5 : minuteCount > 120 ? 2 : 1;

        var keys = new RedisKey[minuteCount * 2];
        var minutesArr = new string[minuteCount];
        for (var i = 0; i < minuteCount; i++)
        {
            var minuteStr = firstMinute.AddMinutes(i).ToString("yyMMddHHmm", System.Globalization.CultureInfo.InvariantCulture);
            minutesArr[i] = minuteStr;
            keys[i * 2] = BucketKey(minuteStr, serviceName, "degraded");
            keys[i * 2 + 1] = BucketKey(minuteStr, serviceName, "overloaded");
        }

        // 分块 MGET，避免单次超大命令
        var values = new RedisValue[keys.Length];
        const int chunkSize = 500;
        for (var i = 0; i < keys.Length; i += chunkSize)
        {
            var take = Math.Min(chunkSize, keys.Length - i);
            var sub = new RedisKey[take];
            Array.Copy(keys, i, sub, 0, take);
            var vals = await db.StringGetAsync(sub);
            Array.Copy(vals, 0, values, i, take);
        }

        // 按分钟时钟对齐聚合到 bucket，空 bucket 也产出 0 点保证时间轴连续
        var buckets = new Dictionary<DateTime, (int Degraded, int Overloaded)>();
        var ordered = new List<DateTime>();
        for (var i = 0; i < minuteCount; i++)
        {
            var m = firstMinute.AddMinutes(i);
            var bucketStart = TruncateToBucket(m, bucketMinutes);
            var degraded = values[i * 2].HasValue && int.TryParse(values[i * 2], out var dg) ? dg : 0;
            var overloaded = values[i * 2 + 1].HasValue && int.TryParse(values[i * 2 + 1], out var ov) ? ov : 0;

            buckets.TryGetValue(bucketStart, out var cur);
            buckets[bucketStart] = (cur.Degraded + degraded, cur.Overloaded + overloaded);
            if (ordered.Count == 0 || ordered[^1] != bucketStart)
                ordered.Add(bucketStart);
        }

        var result = new List<HealthSample>(ordered.Count);
        foreach (var bucketStart in ordered)
        {
            var v = buckets[bucketStart];
            result.Add(new HealthSample(bucketStart, v.Degraded, v.Overloaded));
        }
        return result;
    }

    /// <summary>把分钟截断到 bucket 边界（按分钟时钟对齐），保证跨刷新稳定。</summary>
    private static DateTime TruncateToBucket(DateTime minute, int bucketMinutes)
        => bucketMinutes <= 1
            ? minute
            : new DateTime(minute.Year, minute.Month, minute.Day, minute.Hour, (minute.Minute / bucketMinutes) * bucketMinutes, 0, DateTimeKind.Utc);

    /// <summary>事件计数桶 key：scheduler:health:{yyMMddHHmm}:{svc}:{kind}（kind = degraded|overloaded）</summary>
    private static string BucketKey(string minuteStr, string svc, string kind)
        => $"{KeyPrefix}:health:{minuteStr}:{svc}:{kind}";

    /// <summary>去重键 key：scheduler:health-active:{svc}:{kind}:{pod}，存在即该 Pod 已在状态中，不重复计</summary>
    private static string ActiveKey(string svc, string kind, string pod)
        => $"{KeyPrefix}:health-active:{svc}:{kind}:{pod}";

    /// <summary>
    /// 采样入口：异步执行，避免阻塞 Timer 回调线程。
    /// </summary>
    private void SampleAll()
    {
        _ = SampleAllAsync();
    }

    /// <summary>
    /// 扫描所有服务，统计本采样周期内**新进入**降级/过载的 Pod 数，累加进当前分钟事件桶。
    /// 只计"新进入"：用 SET NX 去重键标记该 Pod 已在状态中，持续状态（每 3s 被采到）不重复计；
    /// 去重键 TTL 到期后该 Pod 再次进入才重新计。桶用 INCR 累加，多控制台实例并发安全。
    /// </summary>
    private async Task SampleAllAsync()
    {
        try
        {
            var db = _redis.GetDatabase();
            var server = _redis.GetServer(_redis.GetEndPoints().First());
            var minuteStr = DateTime.UtcNow.ToString("yyMMddHHmm", System.Globalization.CultureInfo.InvariantCulture);

            foreach (var key in server.Keys(pattern: $"{KeyPrefix}:*:pods"))
            {
                var parts = key.ToString().Split(':');
                if (parts.Length < 3) continue;
                var svc = parts[1];

                var degradedEvents = await CountNewEventsAsync(db, server, svc, "degraded");
                var overloadedEvents = await CountNewEventsAsync(db, server, svc, "overloaded");

                if (degradedEvents > 0)
                    await IncrBucketAsync(db, BucketKey(minuteStr, svc, "degraded"), degradedEvents);
                if (overloadedEvents > 0)
                    await IncrBucketAsync(db, BucketKey(minuteStr, svc, "overloaded"), overloadedEvents);
            }
        }
        catch
        {
            // 采样失败跳过本轮
        }
    }

    /// <summary>
    /// 统计某服务当前处于指定状态（degraded/overloaded）且**本采样周期新进入**的 Pod 数。
    /// 通过 SET NX 去重键判断"新进入"，持续状态不重复计。
    /// </summary>
    private async Task<int> CountNewEventsAsync(IDatabase db, IServer server, string svc, string kind)
    {
        var count = 0;
        foreach (var stateKey in server.Keys(pattern: $"{KeyPrefix}:{svc}:{kind}:*"))
        {
            var full = stateKey.ToString();
            var pod = full[(full.LastIndexOf(':') + 1)..];
            if (pod.Length == 0) continue;
            // SET NX 成功 = 本周期新进入：置去重键并计一次；已存在 = 持续状态，跳过
            var isNew = await db.StringSetAsync(ActiveKey(svc, kind, pod), "1", EventTtl, When.NotExists);
            if (isNew) count++;
        }
        return count;
    }

    /// <summary>累加事件计数桶并按需设置 TTL。</summary>
    private static async Task IncrBucketAsync(IDatabase db, string bucketKey, int delta)
    {
        await db.StringIncrementAsync(bucketKey, delta);
        await db.KeyExpireAsync(bucketKey, BucketTtl);
    }
}

/// <summary>
/// 单个健康采样点：某分钟某服务新发生的降级/过载事件数。
/// </summary>
public sealed record HealthSample(DateTime Time, int DegradedCount, int OverloadedCount);