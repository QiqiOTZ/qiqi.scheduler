using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net.Http;

namespace Qiqi.Scheduler.Console.Services;

/// <summary>
/// 在线压测请求参数。
/// </summary>
public sealed class BenchmarkRequest
{
    /// <summary>目标基础地址，如 http://scheduler.example.com（用户手填，服务可达地址）</summary>
    public string BaseUrl { get; init; } = string.Empty;

    /// <summary>服务名（URL 第一段，调度器据此路由）</summary>
    public string Service { get; init; } = string.Empty;

    /// <summary>用例名（同一轮压测中用于累积报告，重复跑同名用例取最新）</summary>
    public string? CaseName { get; init; }

    /// <summary>mock 路径，默认 /__mock</summary>
    public string Path { get; init; } = "/__mock";

    /// <summary>并发数</summary>
    public int Concurrency { get; init; } = 10;

    /// <summary>总请求数</summary>
    public int Total { get; init; } = 100;

    /// <summary>mock 延迟秒数</summary>
    public int Delay { get; init; }

    /// <summary>mock 模式：delay 本地占坑 / http 真实慢连接</summary>
    public string? Mode { get; init; }

    /// <summary>mock 是否返回业务失败</summary>
    public bool? Success { get; init; }

    /// <summary>mock 内存占用 MB</summary>
    public int? Memory { get; init; }

    /// <summary>mock 内存 TTL 秒</summary>
    public int? MemoryTtl { get; init; }
}

/// <summary>
/// 压测聚合结果。
/// </summary>
public sealed class BenchmarkResult
{
    /// <summary>实际完成的请求数（可能因取消小于 Total）</summary>
    public int Completed { get; init; }

    /// <summary>总耗时（秒）</summary>
    public double DurationSeconds { get; init; }

    /// <summary>吞吐（请求/秒）</summary>
    public double Rps { get; init; }

    /// <summary>平均延迟（全链路，毫秒）</summary>
    public double AvgMs { get; init; }

    /// <summary>P50 延迟（毫秒）</summary>
    public double P50Ms { get; init; }

    /// <summary>P95 延迟（毫秒）</summary>
    public double P95Ms { get; init; }

    /// <summary>P99 延迟（毫秒）</summary>
    public double P99Ms { get; init; }

    /// <summary>平均 Pod 端处理耗时（毫秒），取自 X-Processing-Time 响应头</summary>
    public double AvgProcMs { get; init; }

    /// <summary>平均转发延迟（毫秒）= AvgMs - AvgProcMs（调度器选路+转发等待）</summary>
    public double AvgLatencyMs { get; init; }

    /// <summary>失败请求数（网络异常 / 4xx / 5xx / 业务 unhealthy 标记）</summary>
    public int Errors { get; init; }

    /// <summary>成功请求数（响应状态 &lt; 400 且无 X-Scheduler-Status: unhealthy 标记）</summary>
    public int SuccessCount { get; init; }

    /// <summary>HTTP 状态码分布（2xx/3xx/4xx/5xx/其他）</summary>
    public Dictionary<int, int> StatusDist { get; init; } = new();

    /// <summary>全链路耗时明细（升序），供报告绘制区间分布</summary>
    public double[] TotalMsSamples { get; init; } = Array.Empty<double>();

    /// <summary>Pod 处理耗时明细（升序），供报告分析"设计 delay → 实际 Proc"膨胀</summary>
    public double[] ProcMsSamples { get; init; } = Array.Empty<double>();
}

/// <summary>
/// 单次压测请求的耗时采样（total + proc），报告阶段按 Pod 维度分析。
/// </summary>
public sealed record RequestSample(double TotalMs, double? ProcMs);

/// <summary>
/// 在线压测执行服务。
/// 后端代理发起并发 HTTP 请求（浏览器无法直接高并发），目标为业务系统经调度器转发的 mock 接口。
/// 与调度器/控制台进程隔离：此服务崩溃不影响调度链路。
/// </summary>
public sealed class BenchmarkService
{
    /// <summary>日志记录器</summary>
    private readonly ILogger<BenchmarkService> _logger;

    /// <summary>压测用 HttpClient（经 IHttpClientFactory 创建，复用连接池）</summary>
    private readonly HttpClient _client;

    /// <summary>
    /// 初始化压测服务。
    /// </summary>
    /// <param name="logger">日志记录器</param>
    /// <param name="factory">HttpClient 工厂</param>
    public BenchmarkService(ILogger<BenchmarkService> logger, IHttpClientFactory factory)
    {
        _logger = logger;
        _client = factory.CreateClient("benchmark");
    }

    /// <summary>
    /// 执行压测：并发 worker 轮流取任务，直到发满 Total 个请求。
    /// </summary>
    /// <param name="request">压测参数</param>
    /// <param name="cancellationToken"></param>
    /// <returns>聚合结果</returns>
    public async Task<BenchmarkResult> RunAsync(BenchmarkRequest request, CancellationToken cancellationToken = default)
    {
        var url = BuildUrl(request);
        var total = Math.Max(request.Total, 1);
        var concurrency = Math.Clamp(request.Concurrency, 1, 200);
        var samples = new ConcurrentBag<RequestSample>();
        var statusDist = new ConcurrentDictionary<int, int>();
        var errors = 0;
        var successes = 0;
        var stopwatch = Stopwatch.StartNew();

        using var semaphore = new SemaphoreSlim(concurrency);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var pending = new List<Task>();

        for (var i = 0; i < total && !cts.IsCancellationRequested; i++)
        {
            await semaphore.WaitAsync(cts.Token);
            pending.Add(Task.Run(async () =>
            {
                try
                {
                    var sw = Stopwatch.StartNew();
                    using var response = await _client.GetAsync(url, cts.Token);
                    sw.Stop();
                    // 全链路耗时 total；Pod 端处理耗时 X-Processing-Time（"12.34ms"），
                    // 调度器据此计算转发延迟 Latency = Total - Proc
                    var procMs = ParseProcessingTime(response.Headers.TryGetValues("X-Processing-Time", out var hv) ? hv.FirstOrDefault() : null);
                    samples.Add(new RequestSample(sw.Elapsed.TotalMilliseconds, procMs));
                    statusDist.AddOrUpdate((int)response.StatusCode, 1, (_, c) => c + 1);

                    // 失败口径与调度器对齐：网络异常 / 4xx / 5xx / 业务 unhealthy 标记均记为失败。
                    // 否则 404（mock 缺失、Pod 未就绪）会被算作成功，成功率虚高失真。
                    var schedulerStatus = response.Headers.TryGetValues("X-Scheduler-Status", out var sv) ? sv.FirstOrDefault() : null;
                    var isFailure = (int)response.StatusCode >= 400
                                    || string.Equals(schedulerStatus, "unhealthy", StringComparison.OrdinalIgnoreCase);
                    if (isFailure)
                        Interlocked.Increment(ref errors);
                    else
                        Interlocked.Increment(ref successes);
                }
                catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException)
                {
                    Interlocked.Increment(ref errors);
                }
                finally
                {
                    semaphore.Release();
                }
            }, cts.Token));
        }

        try
        {
            await Task.WhenAll(pending);
        }
        catch (OperationCanceledException)
        {
            _logger.LogWarning("Benchmark canceled by user");
        }

        stopwatch.Stop();
        var duration = Math.Max(stopwatch.Elapsed.TotalSeconds, 0.001);
        var totals = samples.Select(s => s.TotalMs).OrderBy(x => x).ToArray();
        var procs = samples.Where(s => s.ProcMs.HasValue).Select(s => s.ProcMs!.Value).OrderBy(x => x).ToArray();
        var count = totals.Length;
        var avgTotal = count > 0 ? totals.Average() : 0;
        var avgProc = procs.Length > 0 ? procs.Average() : 0;

        return new BenchmarkResult
        {
            Completed = count,
            DurationSeconds = Math.Round(duration, 2),
            Rps = Math.Round(count / duration, 1),
            AvgMs = count > 0 ? Math.Round(avgTotal, 1) : 0,
            P50Ms = count > 0 ? Math.Round(totals[(int)(count * 0.50)], 1) : 0,
            P95Ms = count > 0 ? Math.Round(totals[(int)(count * 0.95)], 1) : 0,
            P99Ms = count > 0 ? Math.Round(totals[(int)(count * 0.99)], 1) : 0,
            AvgProcMs = Math.Round(avgProc, 1),
            AvgLatencyMs = Math.Round(avgTotal - avgProc, 1),
            Errors = errors,
            SuccessCount = successes,
            TotalMsSamples = totals,
            ProcMsSamples = procs,
            StatusDist = statusDist.OrderBy(kv => kv.Key).ToDictionary(kv => kv.Key, kv => kv.Value)
        };
    }

    /// <summary>
    /// 解析 X-Processing-Time 响应头（格式 "12.34ms"），解析失败返回 null。
    /// </summary>
    private static double? ParseProcessingTime(string? header)
    {
        if (header is not null && header.EndsWith("ms", StringComparison.OrdinalIgnoreCase) &&
            double.TryParse(header[..^2], System.Globalization.NumberStyles.Float,
                System.Globalization.CultureInfo.InvariantCulture, out var value))
            return value;
        return null;
    }

    /// <summary>
    /// 拼接压测目标：{baseUrl}/{service}/{path}?mock参数。
    /// </summary>
    private static string BuildUrl(BenchmarkRequest request)
    {
        var baseUrl = request.BaseUrl.TrimEnd('/');
        var svc = request.Service.TrimStart('/');
        var path = string.IsNullOrWhiteSpace(request.Path) ? "/__mock" : request.Path;
        if (!path.StartsWith('/')) path = "/" + path;

        var query = new List<string>();
        if (request.Delay > 0) query.Add($"delay={request.Delay}");
        if (!string.IsNullOrWhiteSpace(request.Mode)) query.Add($"mode={Uri.EscapeDataString(request.Mode)}");
        if (request.Success is not null) query.Add($"success={request.Success.Value.ToString().ToLowerInvariant()}");
        if (request.Memory is > 0) query.Add($"memory={request.Memory}");
        if (request.MemoryTtl is > 0) query.Add($"memoryTtl={request.MemoryTtl}");

        return query.Count > 0 ? $"{baseUrl}/{svc}{path}?{string.Join("&", query)}" : $"{baseUrl}/{svc}{path}";
    }
}