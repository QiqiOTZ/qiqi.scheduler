using System.Diagnostics;
using System.Globalization;
using Yarp.ReverseProxy.Forwarder;
using Qiqi.Scheduler.Reporter;

namespace Qiqi.Scheduler.Services.Scheduler;

/// <summary>
/// 调度代理中间件。
/// /{serviceName}/** → 从 Redis 取最低负载 Pod → YARP 流式转发。
/// 内置超时保护、自动降分判定和观测器回调。
/// </summary>
public sealed class SchedulerProxyMiddleware
{
    /// <summary>TCP 连接超时，连不上立即失败不堆积线程</summary>
    private static readonly TimeSpan ConnectTimeout = TimeSpan.FromSeconds(5);

    /// <summary>
    /// 转发整体超时，默认 70s（覆盖 mock 最长 60s delay + 网络抖动）。
    /// 环境变量 SCHEDULER_ACTIVITY_TIMEOUT_SECONDS 覆盖；mock 用例 delay 不得超过该值，否则必然被掐断。
    /// </summary>
    private static readonly TimeSpan ActivityTimeout =
        TimeSpan.FromSeconds(EnvHelper.GetInt("SCHEDULER_ACTIVITY_TIMEOUT_SECONDS", 70));

    /// <summary>YARP 转发器，负责流式转发请求与响应</summary>
    private readonly IHttpForwarder _forwarder;

    /// <summary>Redis Pod 解析器，用于选取最低负载存活 Pod</summary>
    private readonly RedisPodResolver _resolver;

    /// <summary>HTTP 客户端调用器，配置了连接超时</summary>
    private readonly HttpMessageInvoker _httpClient;

    /// <summary>日志记录器</summary>
    private readonly ILogger<SchedulerProxyMiddleware> _logger;

    /// <summary>已解析为数组的观测器列表，避免每次请求遍历 IEnumerable</summary>
    private readonly IProxyObserver[] _observers;

    /// <summary>过载告警日志限流：service → 上次打日志时间，避免每请求刷屏（间隔 <see cref="OverloadWarnInterval"/> 跳过）</summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, long> _lastOverloadWarn = new();

    /// <summary>过载告警日志最小间隔（同一服务）</summary>
    private static readonly TimeSpan OverloadWarnInterval = TimeSpan.FromSeconds(30);

    /// <summary>
    /// 初始化调度代理中间件。
    /// </summary>
    /// <param name="forwarder">YARP 转发器</param>
    /// <param name="resolver">Redis Pod 解析器</param>
    /// <param name="logger">日志记录器</param>
    /// <param name="observers">代理转发观测器集合，可空（无 Console 时为空集合）</param>
    public SchedulerProxyMiddleware(
        IHttpForwarder forwarder,
        RedisPodResolver resolver,
        ILogger<SchedulerProxyMiddleware> logger,
        IEnumerable<IProxyObserver> observers)
    {
        _forwarder = forwarder;
        _resolver = resolver;
        _logger = logger;
        _observers = observers.ToArray();
        _httpClient = new HttpMessageInvoker(new SocketsHttpHandler
        {
            ConnectTimeout = ConnectTimeout
        });
    }

    /// <summary>
    /// 入口方法：提取路由 → 解析 Pod → YARP 转发 → 降分判定 → 观测回调。
    /// /console 和 /api 开头路径不代理，交由后续中间件处理。
    /// </summary>
    public async Task InvokeAsync(HttpContext context)
    {
        var startTime = Stopwatch.GetTimestamp();

        if (ShouldSkipProxy(context.Request.Path))
            return;

        if (!TryParseRoute(context, out var serviceName, out var targetPath))
            return;

        var resolve = await _resolver.ResolveAsync(serviceName, context.RequestAborted);
        if (resolve.Status == ResolveStatus.None)
        {
            context.Response.StatusCode = 503;
            context.Response.ContentType = "text/plain";
            await context.Response.WriteAsync($"No available pod for service '{serviceName}'");
            return;
        }
        var podAddress = resolve.Member!;

        // 过载兜底：无健康 Pod、只能放行过载 Pod（永不 503）。打告警提示扩容，按服务限流避免刷屏。
        if (resolve.UsedOverloadFallback && ShouldLogOverloadWarning(serviceName))
            _logger.LogWarning("Service {ServiceName} no healthy pod, forwarding to overloaded pod — please scale up", serviceName);

        context.Request.Path = new PathString(targetPath);
        var destination = $"http://{podAddress}";

        ForwarderError error;
        try
        {
            error = await _forwarder.SendAsync(context, destination, _httpClient,
                new ForwarderRequestConfig { ActivityTimeout = ActivityTimeout });
        }
        catch
        {
            error = ForwarderError.Request;
        }

        var totalMs = (Stopwatch.GetTimestamp() - startTime) / (double)Stopwatch.Frequency * 1000;
        var statusCode = context.Response.StatusCode;
        // Pod 端处理耗时：取自 X-Processing-Time 响应头，缺失时记 0（转发延迟 = totalMs - procMs）
        var procMs = TryParseProcessingTime(context.Response.Headers["X-Processing-Time"].FirstOrDefault()) ?? 0;
        LogProxy(context, startTime, serviceName, targetPath, destination);

        // 自动降分：连接失败 / 转发超时 / 5xx / X-Scheduler-Status:unhealthy
        var schedulerStatus = context.Response.Headers["X-Scheduler-Status"].FirstOrDefault();
        bool isFailure = error != ForwarderError.None
                         || statusCode is >= 500 and < 600
                         || string.Equals(schedulerStatus, "unhealthy", StringComparison.OrdinalIgnoreCase);

        if (isFailure)
            _resolver.ReportFailure(serviceName, podAddress);
        else
            _resolver.ReportSuccess(serviceName, podAddress);

        foreach (var observer in _observers)
        {
            observer.OnProxyCompleted(serviceName, podAddress, statusCode, totalMs, procMs, schedulerStatus, isFailure);
        }
    }

    /// <summary>
    /// 判断是否应输出过载告警日志：同一服务两次告警间隔需 ≥ <see cref="OverloadWarnInterval"/>，
    /// 用 CAS 更新上次时间戳，避免高并发下每请求刷屏。
    /// </summary>
    /// <param name="serviceName">服务标识</param>
    /// <returns>true 表示本次应打日志</returns>
    private bool ShouldLogOverloadWarning(string serviceName)
    {
        var now = Environment.TickCount64;
        var last = _lastOverloadWarn.GetOrAdd(serviceName, 0L);
        if (now - last < OverloadWarnInterval.TotalMilliseconds)
            return false;
        return _lastOverloadWarn.TryUpdate(serviceName, now, last);
    }

    /// <summary>
    /// 保留路径第一段为 console 或 api 时跳过代理，交由后续中间件处理。
    /// 根路径也跳过，走健康检查占位路由。
    /// </summary>
    /// <param name="path">完整请求路径</param>
    /// <returns>true 表示应跳过代理</returns>
    private static bool ShouldSkipProxy(string? path)
    {
        if (string.IsNullOrEmpty(path) || path == "/")
            return true;

        var firstSegment = path.Split('/', StringSplitOptions.RemoveEmptyEntries).FirstOrDefault();
        return firstSegment is "console" or "api";
    }

    /// <summary>
    /// 从路径提取 serviceName（第一段）和 targetPath（剩余路径）。
    /// 路径无效时直接写 400 响应并返回 false。
    /// </summary>
    private static bool TryParseRoute(HttpContext context, out string serviceName, out string targetPath)
    {
        serviceName = targetPath = string.Empty;

        var path = context.Request.Path.Value;
        if (string.IsNullOrEmpty(path) || path == "/")
            return false;

        var segments = path.Split('/', StringSplitOptions.RemoveEmptyEntries);
        if (segments.Length < 2)
        {
            context.Response.StatusCode = 400;
            context.Response.WriteAsync("Invalid proxy path, expected /{serviceName}/...");
            return false;
        }

        serviceName = segments[0];
        targetPath = "/" + string.Join("/", segments.Skip(1));
        return true;
    }

    /// <summary>
    /// 记录代理日志：总耗时、目标处理耗时、网络延迟及目标端附加字段。
    /// </summary>
    private void LogProxy(HttpContext context, long startTime, string serviceName, string targetPath, string destination)
    {
        var totalMs = (Stopwatch.GetTimestamp() - startTime) / (double)Stopwatch.Frequency * 1000;
        var targetMs = TryParseProcessingTime(context.Response.Headers["X-Processing-Time"].FirstOrDefault());
        var latencyMs = totalMs - targetMs;
        var extra = context.Response.Headers["X-Proxy-Extra"].FirstOrDefault() ?? "-";

        _logger.LogInformation(
            "Proxy {ServiceName} {TargetPath} → {Destination} | {StatusCode} | Total:{Total:F2}ms | Proc:{Proc}ms | Latency:{Latency}ms | Extra:{Extra}",
            serviceName, targetPath, destination, context.Response.StatusCode,
            totalMs, FormatMs(targetMs), FormatMs(latencyMs), extra);
    }

    /// <summary>
    /// 从 X-Processing-Time 响应头解析目标服务器处理耗时（毫秒）。
    /// 格式为 "12.34ms"，尾缀 "ms" 后剥离再解析。
    /// </summary>
    private static double? TryParseProcessingTime(string? header)
    {
        if (header is not null && header.EndsWith("ms") &&
            double.TryParse(header.AsSpan()[..^2], NumberStyles.Float, CultureInfo.InvariantCulture, out var value))
            return value;
        return null;
    }

    /// <summary>
    /// 格式化毫秒值为固定两位小数的字符串，null 时返回 "-"。
    /// </summary>
    private static string FormatMs(double? ms) => ms?.ToString("F2", CultureInfo.InvariantCulture) ?? "-";
}