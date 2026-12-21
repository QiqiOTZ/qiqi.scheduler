using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Qiqi.Scheduler.Reporter;
using Qiqi.Scheduler.Reporter.Middlewares;

// ReSharper disable once CheckNamespace —— 约定使用方只需写一行 using 即可
namespace Microsoft.AspNetCore.Builder;

/// <summary>
/// Scheduler 监控中间件注册扩展方法。
/// </summary>
public static class SchedulerMonitoringExtensions
{
    /// <summary>
    /// 注册调度器监控中间件组合（使用默认配置）：在途请求计数 + 处理耗时回传。
    /// 等价于 <c>UseScheduler(_ =&gt; { })</c>，mock 默认关闭。
    /// </summary>
    /// <param name="app">应用程序构建器</param>
    public static IApplicationBuilder UseScheduler(this IApplicationBuilder app)
        => UseScheduler(app, _ => { });

    /// <summary>
    /// 注册调度器监控中间件组合：在途请求计数 + 处理耗时回传，并可选挂载 mock 测试端点。
    /// 保留旧签名：<paramref name="extraProvider"/> 委托作为附加日志字段提供者，
    /// 对应 <see cref="SchedulerOptions.ExtraProvider"/>。
    /// </summary>
    /// <param name="app">应用程序构建器</param>
    /// <param name="extraProvider">生成附加日志字段的委托，返回对象 JSON 序列化到 X-Proxy-Extra 响应头</param>
    public static IApplicationBuilder UseScheduler(this IApplicationBuilder app, Func<HttpContext, object?>? extraProvider)
        => UseScheduler(app, options => options.ExtraProvider = extraProvider);

    /// <summary>
    /// 注册调度器监控中间件组合：在途请求计数 + 处理耗时回传 + 可选 mock 测试端点。
    /// 一次调用挂载多个能力：
    /// <list type="bullet">
    /// <item><see cref="InFlightTrackingMiddleware"/> — 进程级在途请求计数，供资源上报纳入综合评分</item>
    /// <item><see cref="ProcessingTimeMiddleware"/> — 响应头写入 X-Processing-Time 耗时（及可选 X-Proxy-Extra）</item>
    /// <item><see cref="SchedulerMockMiddleware"/> — <see cref="SchedulerOptions.MockEnabled"/> 为 true 时在
    /// <see cref="SchedulerOptions.MockRoute"/> 路径挂载（默认 /__mock），供控制台在线压测。</item>
    /// </list>
    /// mock 启用状态经 <see cref="SchedulerMockState.MockEnabled"/> 静态标记暴露给上报器，
    /// 上报器据此写 Redis mock 标记（scheduler:{svc}:mock:enabled），控制台压测前预检。
    /// 需在 <c>app.Build()</c> 后、业务中间件前调用。
    /// </summary>
    /// <param name="app">应用程序构建器</param>
    /// <param name="configure">配置调度器监控行为（附加字段提供者 / mock 开关与路径）</param>
    public static IApplicationBuilder UseScheduler(this IApplicationBuilder app, Action<SchedulerOptions> configure)
    {
        var options = new SchedulerOptions();
        configure?.Invoke(options);

        // 在途计数在外层（计数覆盖整个管线，含异常路径），处理耗时在内层
        app.UseMiddleware<InFlightTrackingMiddleware>();
        app.Use(next => new ProcessingTimeMiddleware(next, options.ExtraProvider).InvokeAsync);

        // mock 测试端点：启用时挂载到业务 Pod 指定路由（默认 /__mock）；
        // 静态标记供 PodResourceReporter 上报阶段写 Redis mock 启用状态
        SchedulerMockState.MockEnabled = options.MockEnabled;
        if (options.MockEnabled)
        {
            app.UseMiddleware<SchedulerMockMiddleware>(options.MockRoute);
        }

        return app;
    }
}