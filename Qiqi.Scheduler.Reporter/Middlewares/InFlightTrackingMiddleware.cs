using Microsoft.AspNetCore.Http;

namespace Qiqi.Scheduler.Reporter.Middlewares;

/// <summary>
/// 在途请求计数中间件：请求进入时计数器 +1，请求结束（含异常）时 -1。
/// 挂在业务服务管线最前端（UseScheduler 组合挂载），提供进程级在途请求数供资源上报。
/// </summary>
public sealed class InFlightTrackingMiddleware
{
    private readonly RequestDelegate _next;

    /// <summary>
    /// 初始化中间件。
    /// </summary>
    /// <param name="next">后续请求处理委托</param>
    public InFlightTrackingMiddleware(RequestDelegate next)
    {
        _next = next;
    }

    /// <summary>
    /// 计数请求在途状态：进入即 +1，管线结束后 finally 中 -1。
    /// </summary>
    public async Task InvokeAsync(HttpContext context)
    {
        InFlightCounter.Increment();
        try
        {
            await _next(context);
        }
        finally
        {
            InFlightCounter.Decrement();
        }
    }
}