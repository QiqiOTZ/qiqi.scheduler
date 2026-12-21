using StackExchange.Redis;

namespace Qiqi.Scheduler.Console.Services;

/// <summary>
/// 控制台流量统计查询服务（只读）。
/// 分钟桶由 Scheduler 进程内的 ProxyStatsCollector 写入，本服务仅聚合读取，
/// 与调度器以 Redis 契约解耦，可独立进程部署。
/// </summary>
public sealed class ConsoleStatsService
{
    /// <summary>Redis key 公共前缀，与调度器/采集器约定一致</summary>
    private const string KeyPrefix = "scheduler";

    /// <summary>Redis 多路复用连接</summary>
    private readonly IConnectionMultiplexer _redis;

    /// <summary>
    /// 初始化流量统计查询服务。
    /// </summary>
    /// <param name="redis">Redis 多路复用连接</param>
    public ConsoleStatsService(IConnectionMultiplexer redis)
    {
        _redis = redis;
    }

    /// <summary>
    /// 查询指定时间段内的流量统计。
    /// 指定 podMember 时按 5 个后缀键直接批量取（MGET）；
    /// podMember 为 null 时用单次 SCAN 覆盖整窗（不再逐分钟×5 次全库扫描），再批量取值。
    /// 长范围自动降采样为每 N 分钟一个点，避免 24h 点数与传输量过大。
    /// </summary>
    /// <param name="serviceName">服务标识</param>
    /// <param name="podMember">Pod 地址（ip:port），null 表示全服务聚合</param>
    /// <param name="minutes">查询最近 N 分钟的数据</param>
    /// <returns>统计结果，含逐（降采样）点数据</returns>
    public async Task<StatsResult> QueryStatsAsync(string serviceName, string? podMember, int minutes)
    {
        var db = _redis.GetDatabase();
        var now = DateTime.UtcNow;
        // 上界取最后一个「已写完」的完整分钟：当前分钟调度器可能尚未 flush，查它只会得到空桶
        var lastMinute = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc).AddMinutes(-1);
        var minuteCount = Math.Max(minutes, 1);
        var firstMinute = lastMinute.AddMinutes(-(minuteCount - 1));

        // 长范围降采样：单点覆盖多个分钟，减少点数与 JSON 传输（吞吐/耗时仍为区间内求和后再平均）
        var bucketMinutes = minuteCount > 1440 ? 10 : minuteCount > 360 ? 5 : minuteCount > 120 ? 2 : 1;

        // 逐分钟原始累计（服务级为跨 Pod 求和）：分钟串 → (count, ms, proc, err, slow)
        var perMinute = new Dictionary<string, (long Count, double Ms, double Proc, long Err, long Slow)>();

        if (podMember is not null)
            await LoadPodMinutesAsync(db, serviceName, podMember, firstMinute, minuteCount, perMinute);
        else
            await ScanServiceMinutesAsync(db, serviceName, firstMinute, lastMinute, perMinute);

        // 按分钟时钟对齐聚合到 bucket（跨刷新稳定），空 bucket 也产出 0 点保证时间轴连续
        var buckets = new Dictionary<DateTime, (long Count, double Ms, double Proc, long Err, long Slow)>();
        var orderedBuckets = new List<DateTime>();
        for (var i = 0; i < minuteCount; i++)
        {
            var m = firstMinute.AddMinutes(i);
            var bucketStart = TruncateToBucket(m, bucketMinutes);
            perMinute.TryGetValue(m.ToString("yyMMddHHmm", System.Globalization.CultureInfo.InvariantCulture), out var raw);

            buckets.TryGetValue(bucketStart, out var cur);
            buckets[bucketStart] = (cur.Count + raw.Count, cur.Ms + raw.Ms, cur.Proc + raw.Proc, cur.Err + raw.Err, cur.Slow + raw.Slow);
            if (orderedBuckets.Count == 0 || orderedBuckets[^1] != bucketStart)
                orderedBuckets.Add(bucketStart);
        }

        long totalCount = 0, totalErr = 0, totalSlow = 0;
        double totalMs = 0, totalProc = 0;
        var points = new List<StatsPoint>();
        foreach (var bucketStart in orderedBuckets)
        {
            var v = buckets[bucketStart];
            totalCount += v.Count;
            totalMs += v.Ms;
            totalProc += v.Proc;
            totalErr += v.Err;
            totalSlow += v.Slow;
            points.Add(new StatsPoint
            {
                Time = bucketStart,
                Count = v.Count,
                AvgMs = v.Count > 0 ? Math.Round(v.Ms / v.Count, 2) : 0,
                AvgProcMs = v.Count > 0 ? Math.Round(v.Proc / v.Count, 2) : 0,
                ErrorCount = v.Err,
                SlowCount = v.Slow
            });
        }

        return new StatsResult
        {
            TotalCount = totalCount,
            AvgMs = totalCount > 0 ? Math.Round(totalMs / totalCount, 2) : 0,
            AvgProcMs = totalCount > 0 ? Math.Round(totalProc / totalCount, 2) : 0,
            TotalErrorCount = totalErr,
            TotalSlowCount = totalSlow,
            Points = points
        };
    }

    /// <summary>
    /// 单 Pod 模式：为窗口内每分钟拼出 5 个后缀键，批量 MGET 一次取回，再逐分钟归类。
    /// </summary>
    private async Task LoadPodMinutesAsync(
        IDatabase db, string serviceName, string podMember, DateTime firstMinute, int minuteCount,
        Dictionary<string, (long Count, double Ms, double Proc, long Err, long Slow)> perMinute)
    {
        var suffixes = new[] { "count", "ms", "proc", "err", "slow" };
        var keys = new List<RedisKey>(minuteCount * suffixes.Length);
        var minutes = new List<string>(minuteCount);
        for (var i = 0; i < minuteCount; i++)
        {
            var minuteStr = firstMinute.AddMinutes(i).ToString("yyMMddHHmm", System.Globalization.CultureInfo.InvariantCulture);
            minutes.Add(minuteStr);
            foreach (var suffix in suffixes)
                keys.Add($"{KeyPrefix}:stats:{minuteStr}:{serviceName}:{podMember}:{suffix}");
        }

        var values = await MGetChunkedAsync(db, keys);
        for (var i = 0; i < minuteCount; i++)
        {
            var b = i * suffixes.Length;
            perMinute[minutes[i]] = (
                ParseLong(values[b]),
                ParseDouble(values[b + 1]),
                ParseDouble(values[b + 2]),
                ParseLong(values[b + 3]),
                ParseLong(values[b + 4]));
        }
    }

    /// <summary>
    /// 服务级模式：单次 SCAN（pattern: scheduler:stats:*:{svc}:*）覆盖整窗，
    /// 解析出「分钟 + 后缀」，窗口过滤后批量 MGET，按分钟跨 Pod 归类求和。
    /// 相比原实现「每分钟 × 5 类各扫一次」把 24h 的 7200 次全库扫描降到 1 次。
    /// </summary>
    private async Task ScanServiceMinutesAsync(
        IDatabase db, string serviceName, DateTime firstMinute, DateTime lastMinute,
        Dictionary<string, (long Count, double Ms, double Proc, long Err, long Slow)> perMinute)
    {
        var server = _redis.GetServer(_redis.GetEndPoints().First());
        var scanPrefix = $"{KeyPrefix}:stats:"; // "scheduler:stats:"
        var windowStart = firstMinute.ToString("yyMMddHHmm", System.Globalization.CultureInfo.InvariantCulture);
        var windowEnd = lastMinute.ToString("yyMMddHHmm", System.Globalization.CultureInfo.InvariantCulture);

        var keys = new List<RedisKey>();
        var metas = new List<(string Minute, string Suffix)>();
        foreach (var key in server.Keys(pattern: $"{KeyPrefix}:stats:*:{serviceName}:*"))
        {
            var full = key.ToString();
            if (!full.StartsWith(scanPrefix, StringComparison.Ordinal)) continue;
            var rest = full[scanPrefix.Length..]; // "{minute}:{svc}:{pod}:{suffix}"
            var c1 = rest.IndexOf(':');
            if (c1 < 0) continue;
            var minute = rest[..c1];
            // 固定宽度数字串，可用序数比较做窗口过滤
            if (string.CompareOrdinal(minute, windowStart) < 0 || string.CompareOrdinal(minute, windowEnd) > 0) continue;

            var afterMinute = rest[(c1 + 1)..]; // "{svc}:{pod}:{suffix}"
            var c2 = afterMinute.IndexOf(':');
            if (c2 < 0 || !afterMinute[..c2].Equals(serviceName, StringComparison.Ordinal)) continue;

            var tail = afterMinute[(c2 + 1)..]; // "{pod}:{suffix}"
            var lastColon = tail.LastIndexOf(':');
            if (lastColon < 0) continue;
            var suffix = tail[(lastColon + 1)..];
            if (suffix is not ("count" or "ms" or "proc" or "err" or "slow")) continue;

            keys.Add(key);
            metas.Add((minute, suffix));
        }

        var values = await MGetChunkedAsync(db, keys);
        for (var i = 0; i < keys.Count; i++)
        {
            var (minute, suffix) = metas[i];
            perMinute.TryGetValue(minute, out var acc);
            switch (suffix)
            {
                case "count": acc.Count += ParseLong(values[i]); break;
                case "ms": acc.Ms += ParseDouble(values[i]); break;
                case "proc": acc.Proc += ParseDouble(values[i]); break;
                case "err": acc.Err += ParseLong(values[i]); break;
                case "slow": acc.Slow += ParseLong(values[i]); break;
            }
            perMinute[minute] = acc;
        }
    }

    /// <summary>
    /// 分块 MGET：把大量 key 拆成小块逐个批量取回，避免单次超大命令与 N+1 往返。
    /// </summary>
    private static async Task<RedisValue[]> MGetChunkedAsync(IDatabase db, List<RedisKey> keys)
    {
        var result = new RedisValue[keys.Count];
        const int chunkSize = 500;
        for (var i = 0; i < keys.Count; i += chunkSize)
        {
            var take = Math.Min(chunkSize, keys.Count - i);
            var sub = keys.GetRange(i, take).ToArray();
            var values = await db.StringGetAsync(sub);
            Array.Copy(values, 0, result, i, take);
        }
        return result;
    }

    /// <summary>把分钟截断到 bucket 边界（按分钟时钟对齐，如 5 分钟桶 → 0/5/10…），保证跨刷新稳定。</summary>
    private static DateTime TruncateToBucket(DateTime minute, int bucketMinutes)
        => bucketMinutes <= 1
            ? minute
            : new DateTime(minute.Year, minute.Month, minute.Day, minute.Hour, (minute.Minute / bucketMinutes) * bucketMinutes, 0, DateTimeKind.Utc);

    /// <summary>解析 Redis 整型值，缺失或非法返回 0。</summary>
    private static long ParseLong(RedisValue v)
        => v.HasValue && long.TryParse(v, out var x) ? x : 0;

    /// <summary>解析 Redis 浮点值，缺失或非法返回 0。</summary>
    private static double ParseDouble(RedisValue v)
        => v.HasValue && double.TryParse(v, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out var x) ? x : 0;

    /// <summary>
    /// 聚合各 Pod 的转发次数占比，并计算均摊度与失衡提示。
    /// 成员以「**当前存活 Pod**」为基准（与 Pod 明细一致，排除心跳过期的死 Pod），
    /// 再回填时间窗内各 Pod 的转发计数（无流量记 0%）——新启动、尚未接到流量的 Pod 也会展示为 0%。
    /// 数据来自调度器采集器写入的分钟桶（scheduler:stats:{minute}:{svc}:{pod}:count），纯只读。
    /// </summary>
    /// <param name="serviceName">服务标识</param>
    /// <param name="minutes">查询最近 N 分钟</param>
    /// <returns>各 Pod 占比与均摊统计（均摊度取变异系数 CV，失衡按 最高占比/均值 判定）</returns>
    public async Task<PodShareResult> GetPodShareAsync(string serviceName, int minutes)
    {
        var db = _redis.GetDatabase();
        var server = _redis.GetServer(_redis.GetEndPoints().First());
        var sortedSetKey = $"{KeyPrefix}:{serviceName}:pods";

        // 窗口：最后一个完整分钟起往前 N 分钟
        var now = DateTime.UtcNow;
        var lastMinute = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc).AddMinutes(-1);
        var windowStart = lastMinute.AddMinutes(-(Math.Max(minutes, 1) - 1))
            .ToString("yyMMddHHmm", System.Globalization.CultureInfo.InvariantCulture);
        var windowEnd = lastMinute.ToString("yyMMddHHmm", System.Globalization.CultureInfo.InvariantCulture);

        // 1) 单次 SCAN 覆盖整窗（替代原「逐分钟各扫一次全库」），解析窗口内各 Pod 的 count key
        var scanPrefix = $"{KeyPrefix}:stats:"; // "scheduler:stats:"
        var keys = new List<RedisKey>();
        var keyPods = new List<string>();
        foreach (var key in server.Keys(pattern: $"{KeyPrefix}:stats:*:{serviceName}:*:count"))
        {
            var full = key.ToString();
            if (!full.StartsWith(scanPrefix, StringComparison.Ordinal)) continue;
            var rest = full[scanPrefix.Length..]; // "{minute}:{svc}:{pod}:count"
            var c1 = rest.IndexOf(':');
            if (c1 < 0) continue;
            var minute = rest[..c1];
            // 固定宽度数字串，可用序数比较做窗口过滤
            if (string.CompareOrdinal(minute, windowStart) < 0 || string.CompareOrdinal(minute, windowEnd) > 0) continue;
            var afterMinute = rest[(c1 + 1)..]; // "{svc}:{pod}:count"
            var c2 = afterMinute.IndexOf(':');
            if (c2 < 0 || !afterMinute[..c2].Equals(serviceName, StringComparison.Ordinal)) continue;
            var tail = afterMinute[(c2 + 1)..]; // "{pod}:count"，pod 为 ip:port 含冒号
            if (!tail.EndsWith(":count", StringComparison.Ordinal)) continue;
            var pod = tail[..^":count".Length];
            if (pod.Length == 0) continue;
            keys.Add(key);
            keyPods.Add(pod);
        }

        // 批量取值（消除逐 key 串行往返），按 Pod 求和
        var values = await MGetChunkedAsync(db, keys);
        var counts = new Dictionary<string, long>();
        for (var i = 0; i < keys.Count; i++)
        {
            var c = ParseLong(values[i]);
            if (c <= 0) continue;
            counts[keyPods[i]] = counts.GetValueOrDefault(keyPods[i]) + c;
        }

        // 2) 以「当前存活 Pod」为成员基准（心跳 key 存在即存活），与 Pod 明细一致；死 Pod 不展示
        var members = await db.SortedSetRangeByRankWithScoresAsync(sortedSetKey);
        var alivePods = new List<string>();
        foreach (var entry in members)
        {
            var member = entry.Element.ToString();
            if (await db.KeyExistsAsync($"{KeyPrefix}:{serviceName}:heartbeat:{member}"))
                alivePods.Add(member);
        }

        var total = alivePods.Sum(p => counts.GetValueOrDefault(p));
        var pods = alivePods
            .Select(p =>
            {
                var c = counts.GetValueOrDefault(p);
                var pct = total > 0 ? Math.Round((double)c / total * 100, 1) : 0;
                return new PodShareItem(p, pct, c);
            })
            .OrderByDescending(x => x.Count)
            .ToList();

        // 3) 失衡判定：仅在有流量的 Pod 之间算（0% 的新 Pod 不参与，避免误报）
        double cv = 0;
        double imbalanceRatio = 0;
        var imbalanced = false;
        var active = pods.Where(p => p.Count > 0).ToList();
        if (active.Count >= 2 && total >= 20) // 样本过少不判失衡，避免小流量误报
        {
            // 以有流量 Pod 的份额重新归一化后再算均摊度
            var activeTotal = active.Sum(p => p.Count);
            var shares = active.Select(p => (double)p.Count / activeTotal * 100).ToList();
            var mean = 100.0 / active.Count;
            var variance = shares.Average(s => Math.Pow(s - mean, 2));
            cv = Math.Round(Math.Sqrt(variance) / mean, 2);
            var max = shares.Max();
            imbalanceRatio = mean > 0 ? Math.Round(max / mean, 2) : 0;
            imbalanced = imbalanceRatio > 2.0 || cv > 0.5;
        }

        return new PodShareResult
        {
            Pods = pods,
            TotalCount = total,
            Cv = cv,
            ImbalanceRatio = imbalanceRatio,
            Imbalanced = imbalanced
        };
    }
}

/// <summary>
/// Pod 负载占比查询结果。
/// </summary>
public sealed class PodShareResult
{
    /// <summary>各 Pod 占比明细（高分在前）</summary>
    public List<PodShareItem> Pods { get; init; } = new();

    /// <summary>时间窗内总转发次数</summary>
    public long TotalCount { get; init; }

    /// <summary>变异系数（CV）：占比分布的离散度，越接近 0 越均匀</summary>
    public double Cv { get; init; }

    /// <summary>最高占比 ÷ 平均占比 的比值；>2 视为失衡</summary>
    public double ImbalanceRatio { get; init; }

    /// <summary>是否失衡（某 Pod 占比超均值 2 倍，或 CV > 0.5）</summary>
    public bool Imbalanced { get; init; }
}

/// <summary>
/// 单个 Pod 的负载占比。
/// </summary>
public sealed record PodShareItem(string Pod, double Percent, long Count);

/// <summary>
/// 流量统计查询结果。
/// </summary>
public sealed class StatsResult
{
    /// <summary>时间段内总转发次数</summary>
    public long TotalCount { get; init; }

    /// <summary>时间段内平均全链路耗时（毫秒），含调度选 Pod + 转发 + Pod 处理</summary>
    public double AvgMs { get; init; }

    /// <summary>时间段内平均 Pod 端处理耗时（毫秒），取自 X-Processing-Time</summary>
    public double AvgProcMs { get; init; }

    /// <summary>时间段内总失败次数（HTTP >= 500）</summary>
    public long TotalErrorCount { get; init; }

    /// <summary>时间段内总慢请求次数（全链路耗时超过阈值）</summary>
    public long TotalSlowCount { get; init; }

    /// <summary>逐分钟数据点，供折线图绘制</summary>
    public List<StatsPoint> Points { get; init; } = new();
}

/// <summary>
/// 单分钟统计数据点。
/// </summary>
public sealed class StatsPoint
{
    /// <summary>该分钟起始时间（UTC）</summary>
    public DateTime Time { get; init; }

    /// <summary>该分钟转发次数</summary>
    public long Count { get; init; }

    /// <summary>该分钟平均全链路耗时（毫秒）</summary>
    public double AvgMs { get; init; }

    /// <summary>该分钟平均 Pod 端处理耗时（毫秒），取自 X-Processing-Time</summary>
    public double AvgProcMs { get; init; }

    /// <summary>该分钟失败次数（HTTP >= 500）</summary>
    public long ErrorCount { get; init; }

    /// <summary>该分钟慢请求次数（全链路耗时超过阈值）</summary>
    public long SlowCount { get; init; }
}