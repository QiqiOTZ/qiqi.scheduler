using System.Collections.Concurrent;

namespace Qiqi.Scheduler.Console.Services;

/// <summary>
/// 一次异步压测任务的运行状态。
/// 执行与 HTTP 请求解耦：<c>run</c> 端点立即返回 runId，前端轮询取结果，
/// 避免"跑完一个用例"的长阻塞请求被前置网关（CLB/Ingress，空闲或读取超时约 60s）掐断成 504。
/// </summary>
public sealed class BenchmarkRun
{
    /// <summary>保护状态字段的锁（后台执行线程写、请求线程读，需保证可见性）</summary>
    private readonly object _lock = new();

    private string _status = "running";
    private BenchmarkResult? _result;
    private string? _error;

    /// <summary>任务 ID（前端轮询凭据）</summary>
    public string RunId { get; init; } = Guid.NewGuid().ToString("N");

    /// <summary>执行状态：running / done / error</summary>
    public string Status
    {
        get { lock (_lock) return _status; }
    }

    /// <summary>完成后的聚合结果（Status=done 时非空）</summary>
    public BenchmarkResult? Result
    {
        get { lock (_lock) return _result; }
    }

    /// <summary>失败原因（Status=error 时非空）</summary>
    public string? Error
    {
        get { lock (_lock) return _error; }
    }

    /// <summary>任务开始时间（UTC）</summary>
    public DateTime StartedAt { get; init; } = DateTime.UtcNow;

    /// <summary>取消令牌源：用户取消时触发，联动取消底层压测</summary>
    public CancellationTokenSource Cts { get; } = new();

    /// <summary>标记任务完成（先写入结果，最后置状态，避免读到 done 却取不到结果）。</summary>
    public void Complete(BenchmarkResult result)
    {
        lock (_lock)
        {
            _result = result;
            _status = "done";
        }
    }

    /// <summary>标记任务失败。</summary>
    public void Fail(string error)
    {
        lock (_lock)
        {
            _error = error;
            _status = "error";
        }
    }
}

/// <summary>
/// 异步压测任务注册表：启动后台执行、按 runId 查询状态、支持取消。
/// 后台任务完成后把结果累积进 <see cref="BenchmarkReportService"/>（即使浏览器已断开也会落库），
/// 并在保留期后自动清理，避免内存长期驻留。
/// </summary>
public sealed class BenchmarkRunService
{
    /// <summary>任务结果保留时长：前端取走后即可清理，留足轮询窗口</summary>
    private static readonly TimeSpan Retention = TimeSpan.FromMinutes(10);

    /// <summary>压测执行上限（兜底，避免异常任务悬挂）</summary>
    private static readonly TimeSpan MaxRunDuration = TimeSpan.FromMinutes(30);

    private readonly ConcurrentDictionary<string, BenchmarkRun> _runs = new();
    private readonly BenchmarkService _benchmark;
    private readonly BenchmarkReportService _report;
    private readonly ILogger<BenchmarkRunService> _logger;

    /// <summary>
    /// 初始化压测任务注册表。
    /// </summary>
    public BenchmarkRunService(
        BenchmarkService benchmark,
        BenchmarkReportService report,
        ILogger<BenchmarkRunService> logger)
    {
        _benchmark = benchmark;
        _report = report;
        _logger = logger;
    }

    /// <summary>
    /// 启动一次异步压测任务：立即返回任务句柄，执行在后台进行。
    /// </summary>
    /// <param name="request">压测参数</param>
    /// <returns>任务运行状态（含 runId）</returns>
    public BenchmarkRun Start(BenchmarkRequest request)
    {
        var run = new BenchmarkRun();
        _runs[run.RunId] = run;
        _ = ExecuteAsync(run, request);
        return run;
    }

    /// <summary>按 runId 查询任务状态，不存在或已清理返回 null。</summary>
    public BenchmarkRun? Get(string runId)
        => _runs.TryGetValue(runId, out var run) ? run : null;

    /// <summary>取消指定任务（联动取消底层压测）。</summary>
    public void Cancel(string runId)
    {
        if (_runs.TryGetValue(runId, out var run))
            run.Cts.Cancel();
    }

    /// <summary>
    /// 后台执行压测：跑完把结果累积进报告会话，设置任务状态；完成后延迟清理。
    /// </summary>
    private async Task ExecuteAsync(BenchmarkRun run, BenchmarkRequest request)
    {
        try
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(run.Cts.Token);
            cts.CancelAfter(MaxRunDuration);
            var result = await _benchmark.RunAsync(request, cts.Token);

            // 累积进报告会话（与浏览器是否在线无关），再标记完成——保证前端看到 done 时报告已就绪
            if (!string.IsNullOrWhiteSpace(request.CaseName))
            {
                _report.AddCase(new BenchmarkCaseReport
                {
                    Name = request.CaseName,
                    Delay = request.Delay,
                    Mode = request.Mode ?? "delay",
                    Success = request.Success ?? true,
                    Memory = request.Memory ?? 0,
                    Concurrency = request.Concurrency,
                    Total = request.Total,
                    StartedAt = DateTime.UtcNow.AddSeconds(-result.DurationSeconds),
                    Result = result
                });
            }

            run.Complete(result);
        }
        catch (Exception ex)
        {
            run.Fail(ex.Message);
            _logger.LogWarning(ex, "Benchmark run {RunId} failed", run.RunId);
        }
        finally
        {
            _ = Task.Delay(Retention).ContinueWith(_ =>
            {
                _runs.TryRemove(run.RunId, out var _);
                run.Cts.Dispose();
            }, TaskScheduler.Default);
        }
    }
}
