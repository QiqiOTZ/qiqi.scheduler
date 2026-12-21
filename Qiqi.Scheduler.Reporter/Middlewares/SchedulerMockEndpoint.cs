using Microsoft.AspNetCore.Http;

namespace Qiqi.Scheduler.Reporter.Middlewares;

/// <summary>
/// 进程级调度器测试能力状态（UseScheduler 配置时写入，Reporter 上报时读取）。
/// </summary>
public static class SchedulerMockState
{
    /// <summary>是否启用 mock 测试端点（useScheduler options.MockEnabled）</summary>
    public static bool MockEnabled { get; set; }
}

/// <summary>
/// 内置 mock 测试端点中间件（由 <c>UseScheduler(options => options.MockEnabled = true)</c> 挂载到业务 Pod）。
/// 供控制台在线压测制造 延迟/失败/内存占用 三种特征负载，验证调度器评分、慢请求、过载、降级机制。
/// 命中 <see cref="_route"/> 的请求就地响应返回（不再进入业务管线），其余请求原样放行。
/// 用法：GET {route}?delay=60&amp;mode=delay&amp;success=true&amp;memory=0&amp;memoryTtl=600
/// <list type="bullet">
/// <item>delay：挂起秒数；mode=delay 本地 Task.Delay 占坑（压测首选），mode=http 真 HttpClient 打
/// postman-echo /delay/{n} 模拟真实慢连接</item>
/// <item>success=false 时写 X-Scheduler-Status: unhealthy 响应头（HTTP 仍 200），
/// 与业务方 SchedulerHealthCheckFilter 同口径，调度器据此累计连败触发降级</item>
/// <item>memory 正值分配并保活 N MB，memoryTtl 秒后自动释放（默认 600s），防止测试内存长期残留</item>
/// </list>
/// </summary>
public sealed class SchedulerMockMiddleware
{
    /// <summary>postman-echo 延迟模拟端点，仅 http 模式使用</summary>
    private const string PostmanEchoDelayBase = "https://postman-echo.com/delay/{0}";

    /// <summary>mock 挂载路径（默认 /__mock），命中即就地响应</summary>
    private readonly PathString _route;

    /// <summary>管道中的下一个中间件委托</summary>
    private readonly RequestDelegate _next;

    /// <summary>内存占用保活字段，静态引用防 GC 回收，TTL 到期自动释放</summary>
    private static byte[]? _memoryHolder;

    /// <summary>保护 <see cref="_memoryHolder"/> 与 <see cref="_releaseTimer"/> 的锁</summary>
    private static readonly object MemoryLock = new();

    /// <summary>内存自动释放计时器：分配时重置，到期置空 <see cref="_memoryHolder"/></summary>
    private static Timer? _releaseTimer;

    /// <summary>
    /// 静态复用的 HttpClient：http 模式压测会被高频并发调用，每次 new 会短期开大量 socket 产生
    /// TIME_WAIT，接近上限时压测工具自身报连接失败、污染测试结果；复用连接池行为更贴近真实客户端，
    /// 且线程安全可直接并发调用。超时由 RequestAborted 接管，故设无限超时。
    /// </summary>
    private static readonly HttpClient HttpClient = new() { Timeout = Timeout.InfiniteTimeSpan };

    /// <summary>
    /// 初始化 mock 中间件。
    /// </summary>
    /// <param name="next">后续请求处理委托</param>
    /// <param name="route">mock 挂载路径，默认 /__mock</param>
    public SchedulerMockMiddleware(RequestDelegate next, string route = "/__mock")
    {
        _next = next;
        _route = new PathString(route);
    }

    /// <summary>
    /// 命中 mock 路径时就地响应；否则继续业务管线。
    /// </summary>
    public async Task InvokeAsync(HttpContext context)
    {
        // PathString 比较区分大小写；Mock 一般用固定小写路径，命中条件等价于路由表精确匹配
        if (!string.Equals(context.Request.Path.Value, _route.Value, StringComparison.OrdinalIgnoreCase))
        {
            await _next(context);
            return;
        }

        var query = context.Request.Query;
        var delay = GetInt(query, "delay", 0);
        var mode = GetString(query, "mode", "delay") ?? "delay";
        var success = GetBool(query, "success", true);
        var memory = GetInt(query, "memory", 0);
        var memoryTtl = GetInt(query, "memoryTtl", 600);

        await HandleAsync(context, delay, mode, success, memory, memoryTtl);
    }

    /// <summary>
    /// 执行 mock 响应：内存占用（保活 + TTL 自动释放）→ 延迟模拟 → 失败标记 → JSON 响应。
    /// </summary>
    private static async Task HandleAsync(HttpContext context, int delay, string mode, bool success, int memory, int memoryTtl)
    {
        // 内存占用：正值分配并保活 N MB，TTL 到期自动置空；0/缺省不改动当前占用。
        // 注意：每个请求各分配一块，并发下瞬时峰值 ≈ 并发 × memory，压测时需保证该值不超过 Pod 内存上限。
        if (memory > 0)
        {
            var payload = new byte[memory * 1024L * 1024L];
            lock (MemoryLock)
            {
                _memoryHolder = payload;
                _releaseTimer?.Dispose();
                _releaseTimer = new Timer(_ =>
                {
                    lock (MemoryLock)
                    {
                        _memoryHolder = null;
                        _releaseTimer?.Dispose();
                        _releaseTimer = null;
                    }
                }, null, TimeSpan.FromSeconds(Math.Max(memoryTtl, 1)), Timeout.InfiniteTimeSpan);
            }
        }

        // 延迟模拟：http 模式走真实 HttpClient 打 postman-echo，delay 模式本地 Task.Delay 占坑
        if (!string.Equals(mode, "http", StringComparison.OrdinalIgnoreCase))
        {
            if (delay > 0)
                await Task.Delay(TimeSpan.FromSeconds(delay), context.RequestAborted);
        }
        else
        {
            var url = string.Format(PostmanEchoDelayBase, Math.Max(delay, 0));
            await HttpClient.GetAsync(url, context.RequestAborted);
        }

        long heldMb;
        lock (MemoryLock)
        {
            heldMb = _memoryHolder?.Length / 1024L / 1024L ?? 0;
        }

        // success=false：HTTP 200 + 业务失败标记，与健康检查 filter 同口径 → 调度器累计连败触发降级
        if (!success)
        {
            context.Response.Headers["X-Scheduler-Status"] = "unhealthy";
        }

        context.Response.ContentType = "application/json";
        await context.Response.WriteAsync(System.Text.Json.JsonSerializer.Serialize(new
        {
            success,
            message = success ? null : $"模拟业务失败 | delay={delay}s | mode={mode}",
            data = success ? new { delay, mode, memory, heldMb } : null
        }));
    }

    /// <summary>
    /// 读取 QueryString 字符串参数，缺失或空白时返回 fallback。
    /// </summary>
    private static string? GetString(IQueryCollection query, string key, string? fallback)
        => query.TryGetValue(key, out var v) && !Microsoft.Extensions.Primitives.StringValues.IsNullOrEmpty(v)
            ? v.ToString()
            : fallback;

    /// <summary>
    /// 读取 QueryString 整型参数，缺失或解析失败时返回 fallback。
    /// </summary>
    private static int GetInt(IQueryCollection query, string key, int fallback)
        => int.TryParse(GetString(query, key, null), out var result) ? result : fallback;

    /// <summary>
    /// 读取 QueryString 布尔参数，缺失或解析失败时返回 fallback。
    /// </summary>
    private static bool GetBool(IQueryCollection query, string key, bool fallback)
        => bool.TryParse(GetString(query, key, null), out var result) ? result : fallback;
}
