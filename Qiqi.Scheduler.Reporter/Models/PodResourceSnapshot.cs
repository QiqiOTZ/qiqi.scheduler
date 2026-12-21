namespace Qiqi.Scheduler.Reporter.Models;

/// <summary>
/// Pod 资源快照，承载单次采集到的所有指标
/// </summary>
public sealed record PodResourceSnapshot
{
    /// <summary>
    /// Pod IP 地址，从 K8s Downward API 环境变量 POD_IP 获取
    /// </summary>
    public string PodIp { get; init; } = string.Empty;

    /// <summary>
    /// 采集时间戳
    /// </summary>
    public DateTime CollectedAt { get; init; } = DateTime.UtcNow;

    /// <summary>
    /// CPU 使用率（0.0 ~ 1.0 的比例，0.5 表示 50%）
    /// </summary>
    public double CpuUsage { get; init; }

    /// <summary>
    /// 内存使用率（0.0 ~ 1.0 的比例）
    /// 优先读取 cgroup 限制（容器场景），无限制时 fallback 宿主机总内存
    /// </summary>
    public double MemoryUsage { get; init; }

    /// <summary>
    /// ThreadPool 中当前排队等待执行的工作项数量
    /// 此值比 ThreadCount 更能反映 .NET 线程池的实际压力
    /// </summary>
    public long PendingWorkItemCount { get; init; }

    /// <summary>
    /// 进程级在途请求数（InFlight），由 InFlightTrackingMiddleware 统计。
    /// 慢连接/异步等待型请求会持续占用计数，是 CPU/内存/线程池之外
    /// 反映"占坑但未计算"压力的关键补充指标。
    /// </summary>
    public long InFlightRequestCount { get; init; }

    /// <summary>
    /// 综合资源得分，由 PodResourceScoreCalculator 计算得出
    /// 分数越低表示负载越轻
    /// </summary>
    public double CompositeScore { get; init; }

    /// <summary>
    /// 服务端口号，与 PodIp 组合后作为 Redis Sorted Set 的 member: "ip:port"
    /// </summary>
    public int Port { get; init; }

    /// <summary>
    /// Redis Sorted Set 的 member 值："ip:port"
    /// </summary>
    public string RedisMember => $"{PodIp}:{Port}";
}