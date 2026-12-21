using System.Text;

namespace Qiqi.Scheduler.Console.Services;

/// <summary>
/// 报告生成请求参数。
/// </summary>
public sealed class BenchmarkReportRequest
{
    /// <summary>目标服务</summary>
    public string Service { get; init; } = "";

    /// <summary>调度器入口</summary>
    public string BaseUrl { get; init; } = "";
}

/// <summary>
/// 单次压测会话中一个用例的配置与结果（报告素材）。
/// </summary>
public sealed class BenchmarkCaseReport
{
    /// <summary>用例名（前端命名）</summary>
    public string Name { get; init; } = "";

    /// <summary>mock delay（秒），即"设计理想处理耗时"基准</summary>
    public int Delay { get; init; }

    /// <summary>mock 模式</summary>
    public string? Mode { get; init; }

    /// <summary>是否成功（false = 失败模拟）</summary>
    public bool Success { get; init; }

    /// <summary>内存占用 MB</summary>
    public int Memory { get; init; }

    /// <summary>并发数</summary>
    public int Concurrency { get; init; }

    /// <summary>该用例配置的请求总数（区分于实际完成数）</summary>
    public int Total { get; init; }

    /// <summary>该用例执行开始时间（UTC）</summary>
    public DateTime StartedAt { get; init; }

    /// <summary>聚合结果</summary>
    public BenchmarkResult Result { get; init; } = null!;
}

/// <summary>
/// 压测报告生成与内存存储。<br/>
/// 报告由前端在整轮用例跑完后触发生成；仅内存保留当前一份，
/// 控制台重启即丢失（使用者需在需要时复制 Markdown 原文）。
/// </summary>
public sealed class BenchmarkReportService
{
    /// <summary>当前报告（仅一份，最新覆盖）</summary>
    private volatile BenchmarkReport? _current;

    /// <summary>锁保护内存态</summary>
    private readonly object _lock = new();

    /// <summary>当前会话累积的用例结果（明细样本保留在后端，不经过前端往返）</summary>
    private readonly List<BenchmarkCaseReport> _sessionCases = new();

    /// <summary>开始新一轮压测会话：清空此前的用例累积。</summary>
    public void StartSession()
    {
        lock (_lock)
        {
            _sessionCases.Clear();
            _current = null;
        }
    }

    /// <summary>把一个用例的执行结果累积进当前会话（按用例名覆盖，重复跑同名用例取最新）。</summary>
    public void AddCase(BenchmarkCaseReport item)
    {
        lock (_lock)
        {
            _sessionCases.RemoveAll(c => c.Name == item.Name);
            _sessionCases.Add(item);
        }
    }

    /// <summary>
    /// 由当前会话全部用例结果生成 Markdown 报告并保存。
    /// </summary>
    /// <param name="service">目标服务</param>
    /// <param name="baseUrl">调度器入口</param>
    public BenchmarkReport? Generate(string service, string baseUrl)
    {
        List<BenchmarkCaseReport> cases;
        DateTime startedAt;
        lock (_lock)
        {
            if (_sessionCases.Count == 0) return null;
            cases = _sessionCases.ToList();
            startedAt = _sessionCases.Min(c => c.StartedAt);
        }

        var md = BuildMarkdown(service, baseUrl, startedAt, cases);
        var report = new BenchmarkReport
        {
            Service = service,
            BaseUrl = baseUrl,
            StartedAt = startedAt,
            Markdown = md
        };
        lock (_lock)
        {
            _current = report;
        }
        return report;
    }

    /// <summary>获取当前报告，无则返回 null。</summary>
    public BenchmarkReport? GetCurrent() => _current;

    /// <summary>
    /// 组装 Markdown 正文。核心突出"设计 delay → 实际 Proc → 转发延迟 → 实际 Total"的膨胀分析。
    /// </summary>
    private static string BuildMarkdown(string service, string baseUrl, DateTime startedAt, List<BenchmarkCaseReport> cases)
    {
        var sb = new StringBuilder();
        var localStart = startedAt.ToLocalTime().ToString("yyyy-MM-dd HH:mm:ss");

        sb.AppendLine($"# 在线压测报告 — {service}");
        sb.AppendLine();
        sb.AppendLine($"- **时间**：{localStart}");
        sb.AppendLine($"- **目标服务**：`{service}`");
        sb.AppendLine($"- **调度器入口**：`{baseUrl}`");
        sb.AppendLine($"- **用例数**：{cases.Count}");
        sb.AppendLine();

        // 整体汇总：跨用例聚合成功/失败与请求数，给出本轮整体健康度
        var totalCompleted = cases.Sum(c => c.Result.Completed);
        var totalSuccess = cases.Sum(c => c.Result.SuccessCount);
        var totalErrors = cases.Sum(c => c.Result.Errors);
        var totalAttempted = totalSuccess + totalErrors;
        // 整体 P95：合并所有用例的全链路耗时明细后取分位（样本足够时比"P95 的均值"更真实）
        var allTotals = cases.SelectMany(c => c.Result.TotalMsSamples).OrderBy(x => x).ToArray();
        var overallP95 = Percentile(allTotals, 0.95);
        var overallP99 = Percentile(allTotals, 0.99);
        var overallSuccessRate = totalAttempted > 0 ? (double)totalSuccess / totalAttempted * 100 : 0;
        var passedCount = cases.Count(c => CasePassed(c));
        sb.AppendLine("## 整体汇总");
        sb.AppendLine();
        sb.AppendLine($"- **请求总数**：{totalCompleted}（发送 {cases.Sum(c => c.Total)}）");
        sb.AppendLine($"- **成功 / 失败**：{totalSuccess} / {totalErrors}，**整体成功率 {overallSuccessRate:F1}%**");
        sb.AppendLine($"- **用例结论**：通过 {passedCount} / 未通过 {cases.Count - passedCount}（断言 = 期望请求结果的用例，实际与之相符即视为通过）");
        if (allTotals.Length > 0)
            sb.AppendLine($"- **全链路耗时**：P95 {overallP95:F0}ms / P99 {overallP99:F0}ms");
        sb.AppendLine();

        // 汇总表：每用例一行，突出 结论 / 设计delay / Proc / Latency / Total / 膨胀倍数
        sb.AppendLine("## 用例耗时总览");
        sb.AppendLine();
        sb.AppendLine("| 用例 | 结论 | 并发 | 完成 | 成功 | 失败 | 设计delay(s) | 实际Proc(avg,ms) | 转发延迟(avg,ms) | 实际Total(avg,ms) | P95(ms) | Total膨胀倍数 |");
        sb.AppendLine("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
        foreach (var c in cases)
        {
            var r = c.Result;
            var designMs = c.Delay * 1000.0;
            // 膨胀倍数 = 实际 Total / 理想（设计 delay + 最小硬件开销忽略），设计 delay 为 0 时无意义显示 -
            var inflate = designMs > 0 ? r.AvgMs / designMs : (double?)null;
            var verdict = CasePassed(c) ? "通过" : "未通过";
            sb.AppendLine($"| {EscapeMd(c.Name)} | {verdict} | {c.Concurrency} | {r.Completed} | {r.SuccessCount} | {r.Errors} | {c.Delay} | {r.AvgProcMs:F0} | {r.AvgLatencyMs:F0} | {r.AvgMs:F0} | {r.P95Ms:F0} | {(inflate is null ? "-" : inflate.Value.ToString("F2") + "x")} |");
        }
        sb.AppendLine();

        // 转发延迟专项
        sb.AppendLine("## 转发延迟（Latency = Total − Proc）");
        sb.AppendLine();
        sb.AppendLine("> 转发延迟 = 调度器选路 + 转发等待（不含 Pod 处理）。高负载下该值会随排队膨胀，是本轮压测重点观察项。");
        sb.AppendLine();
        sb.AppendLine("| 用例 | 平均Total(ms) | 平均Proc(ms) | 平均转发延迟(ms) | 转发延迟占比 |");
        sb.AppendLine("|---|---:|---:|---:|---:|");
        foreach (var c in cases)
        {
            var r = c.Result;
            var ratio = r.AvgMs > 0 ? r.AvgLatencyMs / r.AvgMs * 100 : 0;
            sb.AppendLine($"| {EscapeMd(c.Name)} | {r.AvgMs:F0} | {r.AvgProcMs:F0} | {r.AvgLatencyMs:F0} | {ratio:F0}% |");
        }
        sb.AppendLine();

        // 膨胀分析（突出"1s 变 3s"）
        sb.AppendLine("## 负载升高下的耗时膨胀（核心）");
        sb.AppendLine();
        sb.AppendLine("> 若 Pod 因高负载排队，**理想 delay 的请求会被拉长**：实际 Proc 增大、转发延迟增大、最终 Total 数倍于设计值。");
        sb.AppendLine();
        sb.AppendLine("| 用例 | 设计理想(ms) | 实际Total avg(ms) | P50(ms) | P95(ms) | P99(ms) | 膨胀倍数 | 结论 |");
        sb.AppendLine("|---|---:|---:|---:|---:|---:|---:|---|");
        foreach (var c in cases)
        {
            var r = c.Result;
            var designMs = c.Delay * 1000.0;
            var inflate = designMs > 0 ? r.AvgMs / designMs : (double?)null;
            var verdict = inflate is null || inflate < 1.2 ? "正常" : inflate >= 3 ? "**严重膨胀**" : "明显膨胀";
            sb.AppendLine($"| {EscapeMd(c.Name)} | {designMs:F0} | {r.AvgMs:F0} | {r.P50Ms:F0} | {r.P95Ms:F0} | {r.P99Ms:F0} | {(inflate is null ? "-" : inflate.Value.ToString("F2") + "x")} | {verdict} |");
        }
        sb.AppendLine();

        // 各用例明细
        sb.AppendLine("## 用例明细");
        sb.AppendLine();
        foreach (var c in cases)
        {
            var r = c.Result;
            sb.AppendLine($"### {EscapeMd(c.Name)}");
            sb.AppendLine();
            var success = CalcSuccess(r);
            var verdict = CasePassed(c) ? "通过" : "未通过";
            sb.AppendLine($"- 参数：`delay={c.Delay}s`、mode=`{c.Mode}`、memory={c.Memory}MB、并发 {c.Concurrency}、请求 {c.Total}（完成 {r.Completed}）");
            sb.AppendLine($"- **用例结论：{verdict}**（断言 = 期望请求{(c.Success ? "成功" : "失败")}）");
            sb.AppendLine($"- 请求成功 {r.SuccessCount}，失败 {r.Errors}，请求成功率 {success:F1}%");
            sb.AppendLine($"- Total：avg {r.AvgMs:F0}ms / P50 {r.P50Ms:F0} / P95 {r.P95Ms:F0} / P99 {r.P99Ms:F0}");
            sb.AppendLine($"- Proc avg {r.AvgProcMs:F0}ms，转发延迟 avg {r.AvgLatencyMs:F0}ms");
            sb.AppendLine();
            if (r.StatusDist.Count > 0)
            {
                sb.AppendLine(string.Join("，", r.StatusDist.OrderBy(kv => kv.Key).Select(kv => $"`{kv.Key}` × {kv.Value}")));
                sb.AppendLine();
            }
        }

        sb.AppendLine("---");
        sb.AppendLine("> 本报告由 Qiqi Scheduler Console 在线压测工具生成，仅保留最新一份（重启即失）。");
        return sb.ToString();
    }

    private static double CalcSuccess(BenchmarkResult r)
    {
        // 分母为"有明确结局的请求数"：成功 + 失败（含 4xx/5xx/unhealthy 与网络异常）。
        // 不能用 Completed 作分母——它只含收到 HTTP 响应的请求，会把 404 当成成功。
        var attempted = r.SuccessCount + r.Errors;
        return attempted > 0 ? (double)r.SuccessCount / attempted * 100 : 0;
    }

    /// <summary>
    /// 用例结论：断言（期望的请求结果）与实际是否一致。
    /// 期望成功 =（有成功且无失败）；期望失败 =（有失败且无成功）。
    /// 与"请求结果"区分——期望失败的用例，请求全失败恰是断言兑现、用例通过。
    /// </summary>
    private static bool CasePassed(BenchmarkCaseReport c)
    {
        var r = c.Result;
        return c.Success
            ? r.SuccessCount > 0 && r.Errors == 0
            : r.SuccessCount == 0 && r.Errors > 0;
    }

    /// <summary>Markdown 转义：表格单元格中的管道符与换行</summary>
    private static string EscapeMd(string s)
        => s.Replace("|", "\\|").Replace("\r", " ").Replace("\n", " ");

    /// <summary>取升序数组的分位值（分位下标取整），空数组返回 0。</summary>
    private static double Percentile(double[] sortedAsc, double p)
    {
        if (sortedAsc.Length == 0) return 0;
        var idx = (int)(sortedAsc.Length * p);
        if (idx >= sortedAsc.Length) idx = sortedAsc.Length - 1;
        return sortedAsc[idx];
    }
}

/// <summary>
/// 已生成的内存报告。
/// </summary>
public sealed class BenchmarkReport
{
    /// <summary>目标服务</summary>
    public string Service { get; init; } = "";

    /// <summary>调度器入口</summary>
    public string BaseUrl { get; init; } = "";

    /// <summary>压测开始时间（UTC）</summary>
    public DateTime StartedAt { get; init; }

    /// <summary>Markdown 正文</summary>
    public string Markdown { get; init; } = "";
}