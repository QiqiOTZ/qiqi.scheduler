namespace Qiqi.Scheduler.Reporter.Services;

/// <summary>
/// Pod 资源上报器接口，由 Gateway 消费
/// </summary>
public interface IPodResourceReporter
{
    /// <summary>
    /// 触发一次即时资源采集与上报，不等待定时器周期
    /// </summary>
    Task ReportOnceAsync(CancellationToken cancellationToken = default);
}