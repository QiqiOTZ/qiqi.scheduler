using System.Diagnostics;
using System.Text.Json;
using Microsoft.AspNetCore.Http;

namespace Qiqi.Scheduler.Reporter.Middlewares;

/// <summary>
/// 在响应头写入请求处理耗时和附加字段。
/// </summary>
public sealed class ProcessingTimeMiddleware
{
    /// <summary>管道中的下一个中间件委托</summary>
    private readonly RequestDelegate _next;

    /// <summary>附加字段提供委托，返回对象 JSON 序列化写入 X-Proxy-Extra 响应头，可为 null</summary>
    private readonly Func<HttpContext, object?>? _extraProvider;

    /// <summary>
    /// 初始化处理耗时记录中间件。
    /// </summary>
    /// <param name="next">管道中的下一个中间件委托</param>
    /// <param name="extraProvider">附加字段提供委托，可为 null</param>
    public ProcessingTimeMiddleware(RequestDelegate next, Func<HttpContext, object?>? extraProvider)
    {
        _next = next;
        _extraProvider = extraProvider;
    }

    /// <summary>
    /// 启动秒表计时，在响应头写入 X-Processing-Time 耗时。
    /// 响应开始发送时通过 OnStarting 回调停止计时并写头，不阻塞主流程。
    /// </summary>
    /// <param name="context">当前 HTTP 上下文</param>
    public async Task InvokeAsync(HttpContext context)
    {
        var sw = Stopwatch.StartNew();

        context.Response.OnStarting(() =>
        {
            sw.Stop();
            context.Response.Headers["X-Processing-Time"] = $"{sw.Elapsed.TotalMilliseconds.ToString("F2", System.Globalization.CultureInfo.InvariantCulture)}ms";

            var extra = _extraProvider?.Invoke(context);
            if (extra is not null)
            {
                context.Response.Headers["X-Proxy-Extra"] = JsonSerializer.Serialize(extra);
            }

            return Task.CompletedTask;
        });

        await _next(context);
    }
}