namespace Qiqi.Scheduler.Services.Scheduler;

/// <summary>
/// 代理转发观测器接口。Console 项目实现此接口来收集流量统计；
/// 不加 Console 项目时 DI 容器中无实现，中间件自动跳过。
/// </summary>
public interface IProxyObserver
{
    /// <summary>
    /// 代理转发完成后回调。
    /// </summary>
    /// <param name="serviceName">服务标识</param>
    /// <param name="destination">目标 Pod 地址（ip:port）</param>
    /// <param name="statusCode">HTTP 状态码</param>
    /// <param name="totalMs">转发全链路总耗时（ms），含调度选 Pod + 转发 + Pod 处理</param>
    /// <param name="procMs">Pod 端处理耗时（ms），取自 X-Processing-Time 响应头，缺失时为 0</param>
    /// <param name="schedulerStatus">X-Scheduler-Status 响应头，null 表示正常或不存在</param>
    /// <param name="isFailure">本次转发是否失败（连接失败/超时/5xx/业务 unhealthy，与降分判定同口径）</param>
    void OnProxyCompleted(string serviceName, string destination,
        int statusCode, double totalMs, double procMs, string? schedulerStatus, bool isFailure);
}