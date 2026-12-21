using Qiqi.Scheduler.Reporter.Models;

namespace Qiqi.Scheduler.Reporter.Services;

/// <summary>
/// Pod 资源综合评分计算器（默认实现）。
/// 将各维度资源指标加权求和，输出一个综合得分（越低越空闲）。
/// </summary>
/// <remarks>
/// 权重等参数可通过以下环境变量覆盖（K8s Deployment env 或 launchSettings.json）：
/// <list type="bullet">
/// <item><c>SCHEDULER_CPU_WEIGHT</c> — CPU 权重，默认 0.1</item>
/// <item><c>SCHEDULER_MEMORY_WEIGHT</c> — 内存权重，默认 0.2</item>
/// <item><c>SCHEDULER_THREADPOOL_WEIGHT</c> — 线程池权重，默认 0.2</item>
/// <item><c>SCHEDULER_INFLIGHT_WEIGHT</c> — 在途请求数权重，默认 0.5</item>
/// <item><c>SCHEDULER_BASE_PENDING_WORKITEM_COUNT</c> — 线程池排队基准数，默认 128</item>
/// <item><c>SCHEDULER_BASE_INFLIGHT_COUNT</c> — 在途请求数基准（满载阈值），默认 200</item>
/// </list>
/// </remarks>
public sealed class PodResourceScoreCalculator : IPodResourceScoreCalculator
{
    /// <summary>
    /// CPU 使用率在综合得分中的权重
    /// </summary>
    public double CpuWeight { get; init; }

    /// <summary>
    /// 内存使用率在综合得分中的权重
    /// </summary>
    public double MemoryWeight { get; init; }

    /// <summary>
    /// 线程池排队数归一化后在综合得分中的权重
    /// </summary>
    public double ThreadPoolWeight { get; init; }

    /// <summary>
    /// 在途请求数归一化后在综合得分中的权重。
    /// 慢连接占坑（异步 I/O 等待）不体现在 CPU/内存/线程池排队上，需独立权重捕捉。
    /// </summary>
    public double InFlightWeight { get; init; }

    /// <summary>
    /// 线程池排队数归一化的分母基准值。
    /// 排队数 / BasePendingWorkItemCount 做归一化，超过 1 表示排队严重。
    /// </summary>
    public long BasePendingWorkItemCount { get; init; }

    /// <summary>
    /// 在途请求数归一化的分母基准值。
    /// 慢连接请求按并发数计，基准需远大于线程池排队基准（默认 200 在途算满载）。
    /// </summary>
    public long BaseInFlightRequestCount { get; init; }

    /// <summary>
    /// 私有构造器，仅通过 <see cref="Create"/> 工厂方法创建实例。
    /// </summary>
    private PodResourceScoreCalculator() { }

    /// <summary>
    /// 创建实例，优先从环境变量读取配置，未设置时使用默认值。
    /// 默认权重面向慢连接型业务：CPU 0.1 / 内存 0.2 / 线程池 0.2 / 在途 0.5，
    /// 排队基准 128，在途基准 200。
    /// </summary>
    public static PodResourceScoreCalculator Create()
    {
        return new PodResourceScoreCalculator
        {
            CpuWeight = EnvHelper.GetDouble("SCHEDULER_CPU_WEIGHT", 0.1),
            MemoryWeight = EnvHelper.GetDouble("SCHEDULER_MEMORY_WEIGHT", 0.2),
            ThreadPoolWeight = EnvHelper.GetDouble("SCHEDULER_THREADPOOL_WEIGHT", 0.2),
            InFlightWeight = EnvHelper.GetDouble("SCHEDULER_INFLIGHT_WEIGHT", 0.5),
            BasePendingWorkItemCount = EnvHelper.GetLong("SCHEDULER_BASE_PENDING_WORKITEM_COUNT", 128),
            BaseInFlightRequestCount = EnvHelper.GetLong("SCHEDULER_BASE_INFLIGHT_COUNT", 200),
        };
    }

    /// <summary>
    /// 根据资源快照计算综合得分。分数范围 0~100，越低表示 Pod 越空闲。
    /// </summary>
    public double Calculate(PodResourceSnapshot snapshot)
    {
        var threadPressure = Math.Min(1.0, (double)snapshot.PendingWorkItemCount / BasePendingWorkItemCount);
        var inFlightPressure = Math.Min(1.0, (double)snapshot.InFlightRequestCount / BaseInFlightRequestCount);

        var score = (CpuWeight * snapshot.CpuUsage
                     + MemoryWeight * snapshot.MemoryUsage
                     + ThreadPoolWeight * threadPressure
                     + InFlightWeight * inFlightPressure) * 100;

        return Math.Round(score, 2);
    }
}