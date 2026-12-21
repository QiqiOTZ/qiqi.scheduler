using StackExchange.Redis;

namespace Qiqi.Scheduler.Reporter.Services;

/// <summary>
/// 死 Pod 数据清理器。
/// 定时扫描 Redis 心跳 key，将 Sorted Set 与 Hash 中已失去心跳的 Pod 条目清除，
/// 保证 <c>scheduler:{serviceName}:pods</c>、<c>scheduler:{serviceName}:snapshots</c>
/// 与 <c>scheduler:{serviceName}:heartbeat:*</c> 三方数据一致。
/// </summary>
/// <remarks>
/// 默认每 60 秒执行一次。执行时：
/// <list type="bullet">
/// <item>遍历 <c>scheduler:{serviceName}:pods</c> 所有 member</item>
/// <item>逐 member 检查 <c>scheduler:{serviceName}:heartbeat:{member}</c> 是否存在</item>
/// <item>不存在 → <c>ZREM</c> + <c>HDEL</c> 双端清理</item>
/// </list>
/// </remarks>
public sealed class PodSnapshotCleaner : BackgroundService
{
    /// <summary>Redis Sorted Set 键名，格式: scheduler:{serviceName}:pods</summary>
    private readonly string _sortedSetKey;

    /// <summary>Redis Hash 键名，格式: scheduler:{serviceName}:snapshots</summary>
    private readonly string _hashKey;

    /// <summary>心跳 key 前缀，格式: scheduler:{serviceName}:heartbeat</summary>
    private readonly string _heartbeatKeyPrefix;

    /// <summary>
    /// 清扫间隔，默认 60 秒
    /// </summary>
    private static readonly TimeSpan CleanInterval = TimeSpan.FromSeconds(60);

    /// <summary>Redis 多路复用连接</summary>
    private readonly IConnectionMultiplexer _redis;

    /// <summary>
    /// 初始化清理器。
    /// </summary>
    /// <param name="redis">Redis 多路复用连接</param>
    /// <param name="serviceName">服务标识，与 PodResourceReporter 保持一致</param>
    public PodSnapshotCleaner(IConnectionMultiplexer redis, string serviceName)
    {
        _redis = redis;
        _sortedSetKey = $"scheduler:{serviceName}:pods";
        _hashKey = $"scheduler:{serviceName}:snapshots";
        _heartbeatKeyPrefix = $"scheduler:{serviceName}:heartbeat";
    }

    /// <summary>
    /// BackgroundService 主循环：按 <see cref="CleanInterval"/> 周期执行清扫。
    /// </summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(CleanInterval);

        // 启动后等待首个间隔再执行，避免与 Reporter 启动竞态
        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            await CleanDeadPodsAsync(stoppingToken);
        }
    }

    /// <summary>
    /// 执行一次完整的死 Pod 清扫。
    /// </summary>
    private async Task CleanDeadPodsAsync(CancellationToken cancellationToken)
    {
        var db = _redis.GetDatabase();

        // 获取 Sorted Set 中所有 member
        var members = await db.SortedSetRangeByRankAsync(_sortedSetKey);
        if (members.Length == 0)
            return;

        // 逐一检查心跳，心跳缺失即为死 Pod
        foreach (var member in members)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var memberStr = member.ToString();
            var heartbeatKey = $"{_heartbeatKeyPrefix}:{memberStr}";

            if (!await db.KeyExistsAsync(heartbeatKey))
            {
                // 双端同步清理
                await db.SortedSetRemoveAsync(_sortedSetKey, member);
                await db.HashDeleteAsync(_hashKey, memberStr);
            }
        }
    }
}