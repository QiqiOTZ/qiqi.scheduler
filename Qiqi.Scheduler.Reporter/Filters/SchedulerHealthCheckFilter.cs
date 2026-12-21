using System.IO;
using System.IO.Pipelines;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Filters;

namespace Qiqi.Scheduler.Reporter.Filters;

/// <summary>
/// 业务健康检查过滤器：响应完成前由业务方传入的判断委托检测业务失败，
/// 失败时写入 X-Scheduler-Status: unhealthy 响应头供调度器自动降分。
/// </summary>
/// <remarks>
/// 采用 <see cref="IAsyncResourceFilter"/> 而非 Result Filter：
/// 异常被全局异常过滤器接住（ExceptionHandled=true）后 Result Filter 不会执行，
/// 而 Resource Filter 包裹整个 MVC 管道，异常过滤器产出的 ObjectResult 也能拿到。
/// 响应体通过 <see cref="BufferingBody"/> 缓冲，直到判定完成才刷新，
/// 保证失败时响应头尚未提交、可以被修改。
/// 构造器签名保持与旧版一致，业务方一行注册代码无需变更。
/// </remarks>
public sealed class SchedulerHealthCheckFilter : IAsyncResourceFilter
{
    /// <summary>业务健康判断委托：参数为 ObjectResult.Value，返回 true 表示业务正常</summary>
    private readonly Func<object?, bool> _isHealthy;

    /// <summary>
    /// 初始化健康检查过滤器。
    /// </summary>
    /// <param name="isHealthy">判断委托，参数为 ObjectResult.Value，返回 true 表示业务正常</param>
    public SchedulerHealthCheckFilter(Func<object?, bool> isHealthy)
    {
        _isHealthy = isHealthy;
    }

    /// <summary>
    /// 包裹 MVC 管道执行：缓冲响应体 → 等待最终 Result（含异常过滤器短路产物）
    /// → 业务失败则写入 unhealthy 头 → 刷新缓冲到真实响应。
    /// </summary>
    /// <param name="context">资源执行上下文</param>
    /// <param name="next">后续执行委托</param>
    public async Task OnResourceExecutionAsync(ResourceExecutingContext context, ResourceExecutionDelegate next)
    {
        var http = context.HttpContext;
        var originalBody = http.Features.Get<IHttpResponseBodyFeature>()!;
        var buffering = new BufferingBody(originalBody);
        http.Features.Set<IHttpResponseBodyFeature>(buffering);

        try
        {
            var executed = await next();
            if (executed.Result is ObjectResult { Value: not null } objectResult
                && !_isHealthy(objectResult.Value))
            {
                http.Response.Headers["X-Scheduler-Status"] = "unhealthy";
            }
        }
        finally
        {
            await buffering.CompleteAsync();
            http.Features.Set(originalBody);
        }
    }

    /// <summary>
    /// 响应体缓冲适配器：所有写出先进入内存缓冲，<see cref="CompleteAsync"/>
    /// 一次性拷贝到真实响应流。让判定逻辑在响应头提交前完成。
    /// </summary>
    private sealed class BufferingBody : IHttpResponseBodyFeature
    {
        private readonly IHttpResponseBodyFeature _inner;
        private readonly MemoryStream _buffer = new();

        public BufferingBody(IHttpResponseBodyFeature inner)
        {
            _inner = inner;
        }

        public Stream Stream => _buffer;

        public PipeWriter Writer => PipeWriter.Create(_buffer);

        public Task StartAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public void DisableBuffering()
        {
        }

        public Task SendFileAsync(string path, long offset, long? count, CancellationToken cancellationToken = default)
            => throw new NotSupportedException("流式文件响应不支持健康检查缓冲");

        public async Task CompleteAsync()
        {
            _buffer.Position = 0;
            await _buffer.CopyToAsync(_inner.Stream);
            await _inner.CompleteAsync();
        }

        public void Dispose() => _buffer.Dispose();
    }
}