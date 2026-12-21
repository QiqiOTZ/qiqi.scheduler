using System.Collections.Concurrent;
using StackExchange.Redis;
using Qiqi.Scheduler.Reporter;

namespace Qiqi.Scheduler.Services.Scheduler;

/// <summary>
/// 代理流量统计采集器（内置服务，始终启用）。
/// 实现 <see cref="IProxyObserver"/>，内存聚合每 (svc, pod, 分钟) 的转发次数和延迟总和，
/// 每 5 秒批量 flush 到 Redis 分钟桶（TTL 48h）。
/// 独立部署的控制台进程只读这些分钟桶，二者以 Redis 契约为界，无代码依赖。
/// </summary>
public sealed class ProxyStatsCollector : IProxyObserver, IDisposable
{
    /// <summary>分钟桶 Redis key 过期时间：48 小时</summary>
    private static readonly TimeSpan BucketTtl = TimeSpan.FromHours(48);

    /// <summary>内存缓冲区刷新间隔：5 秒</summary>
    private static readonly TimeSpan FlushInterval = TimeSpan.FromSeconds(5);

    /// <summary>
    /// 慢请求阈值（毫秒），环境变量 SCHEDULER_SLOW_THRESHOLD_MS 覆盖，默认 10000（10 秒）。
    /// 全链路耗时超过该值即计入慢请求桶。
    /// </summary>
    private readonly long _slowThresholdMs;

    /// <summary>Redis 多路复用连接</summary>
    private readonly IConnectionMultiplexer _redis;

    /// <summary>
    /// 内存聚合缓冲区：RedisKey → (累计次数, 累计延迟毫秒, 累计失败次数, 累计慢请求次数)。
    /// 使用 ConcurrentDictionary 保证多线程安全。
    /// </summary>
    private readonly ConcurrentDictionary<string, (long Count, double TotalMs, long ErrorCount, long SlowCount)> _buffer = new();

    /// <summary>定时刷新 Timer，首次触发和间隔均为 <see cref="FlushInterval"/></summary>
    private readonly Timer _flushTimer;

    /// <summary>flush 进行中标志（0=空闲 / 1=进行中），用于防止 Timer 重入</summary>
    private int _flushing;

    /// <summary>
    /// 初始化流量统计采集器，启动定时刷新器。
    /// </summary>
    /// <param name="redis">Redis 多路复用连接</param>
    public ProxyStatsCollector(IConnectionMultiplexer redis)
    {
        _redis = redis;
        _slowThresholdMs = EnvHelper.GetLong("SCHEDULER_SLOW_THRESHOLD_MS", 10000);
        // System.Threading.Timer 不等待回调完成：上一轮 flush 未结束时又到点会并发触发同一缓冲区。
        // 走 TryFlushAsync 加互斥，确保同一时刻只有一轮 flush 在跑。
        _flushTimer = new Timer(async _ => await TryFlushAsync(), null, FlushInterval, FlushInterval);
    }

    /// <summary>
    /// 防重入的定时 flush：上一轮未完成则跳过本次（数据留在缓冲区，下一轮再写）。
    /// </summary>
    private async Task TryFlushAsync()
    {
        if (Interlocked.CompareExchange(ref _flushing, 1, 0) != 0)
            return;
        try
        {
            await FlushAsync();
        }
        finally
        {
            Interlocked.Exchange(ref _flushing, 0);
        }
    }

    /// <summary>
    /// 代理转发完成回调，把本次转发的次数、耗时和失败标记按分钟桶聚合到内存缓冲区。
    /// 失败判定与调度器降分同口径：连接失败/转发超时/5xx/X-Scheduler-Status:unhealthy。
    /// </summary>
    /// <param name="serviceName">服务标识</param>
    /// <param name="destination">目标 Pod 地址（ip:port）</param>
    /// <param name="statusCode">HTTP 状态码</param>
    /// <param name="totalMs">转发全链路总耗时（毫秒），含调度选 Pod + 转发 + Pod 处理</param>
    /// <param name="procMs">Pod 端处理耗时（毫秒），取自 X-Processing-Time 响应头，缺失时为 0</param>
    /// <param name="schedulerStatus">X-Scheduler-Status 响应头（未参与统计）</param>
    /// <param name="isFailure">本次转发是否失败（由调度器中间件判定）</param>
    public void OnProxyCompleted(string serviceName, string destination,
        int statusCode, double totalMs, double procMs, string? schedulerStatus, bool isFailure)
    {
        var minuteKey = DateTime.UtcNow.ToString("yyMMddHHmm", System.Globalization.CultureInfo.InvariantCulture);
        var errorIncr = isFailure ? 1L : 0L;
        var slowIncr = totalMs >= _slowThresholdMs ? 1L : 0L;
        var countKey = $"scheduler:stats:{minuteKey}:{serviceName}:{destination}:count";
        var msKey = $"scheduler:stats:{minuteKey}:{serviceName}:{destination}:ms";
        var procKey = $"scheduler:stats:{minuteKey}:{serviceName}:{destination}:proc";
        var errKey = $"scheduler:stats:{minuteKey}:{serviceName}:{destination}:err";
        var slowKey = $"scheduler:stats:{minuteKey}:{serviceName}:{destination}:slow";

        _buffer.AddOrUpdate(countKey, (1, 0, 0, 0),
            (_, v) => (v.Count + 1, v.TotalMs, v.ErrorCount, v.SlowCount));
        _buffer.AddOrUpdate(msKey, (0, totalMs, 0, 0),
            (_, v) => (v.Count, v.TotalMs + totalMs, v.ErrorCount, v.SlowCount));
        _buffer.AddOrUpdate(procKey, (0, procMs, 0, 0),
            (_, v) => (v.Count, v.TotalMs + procMs, v.ErrorCount, v.SlowCount));
        _buffer.AddOrUpdate(errKey, (0, 0, errorIncr, 0),
            (_, v) => (v.Count, v.TotalMs, v.ErrorCount + errorIncr, v.SlowCount));
        _buffer.AddOrUpdate(slowKey, (0, 0, 0, slowIncr),
            (_, v) => (v.Count, v.TotalMs, v.ErrorCount, v.SlowCount + slowIncr));
    }

    /// <summary>
    /// 将内存缓冲区数据批量写入 Redis 分钟桶。
    /// 使用 Redis Batch 减少网络往返，异步提交避免阻塞 ThreadPool 线程（调度器转发共用同一线程池）；
    /// 写入失败时数据回写缓冲区防止丢失。
    /// </summary>
    private async Task FlushAsync()
    {
        var snapshot = new Dictionary<string, (long Count, double TotalMs, long ErrorCount, long SlowCount)>();
        while (_buffer.Count > 0)
        {
            foreach (var kv in _buffer)
            {
                snapshot[kv.Key] = kv.Value;
                _buffer.TryRemove(kv.Key, out _);
            }
        }

        if (snapshot.Count == 0) return;

        try
        {
            var db = _redis.GetDatabase();
            // 用事务（MULTI/EXEC）而非 batch：IBatch 仅有同步 Execute()，会阻塞 ThreadPool；
            // ITransaction 提供 ExecuteAsync()，真正异步等待 Redis 往返，且整批原子提交。
            var batch = db.CreateTransaction();

            foreach (var (key, (count, ms, err, slow)) in snapshot)
            {
                if (count > 0)
                    _ = batch.StringIncrementAsync(key, count);
                if (ms > 0)
                    _ = batch.StringIncrementAsync(key, (long)Math.Round(ms));
                if (err > 0)
                    _ = batch.StringIncrementAsync(key, err);
                if (slow > 0)
                    _ = batch.StringIncrementAsync(key, slow);
                _ = batch.KeyExpireAsync(key, BucketTtl);
            }

            await batch.ExecuteAsync();
        }
        catch
        {
            // 写 Redis 失败不丢数据——下次 flush 会重新尝试
            foreach (var (key, value) in snapshot)
            {
                _buffer.AddOrUpdate(key, value, (_, v) =>
                    (v.Count + value.Count, v.TotalMs + value.TotalMs, v.ErrorCount + value.ErrorCount, v.SlowCount + value.SlowCount));
            }
        }
    }

    /// <summary>
    /// 释放定时器并执行最后一次 flush，确保缓冲数据不丢失。
    /// </summary>
    public void Dispose()
    {
        _flushTimer.Dispose();
        FlushAsync().GetAwaiter().GetResult();
    }
}