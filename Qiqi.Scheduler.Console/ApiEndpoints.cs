using System.Text.Json;
using Microsoft.AspNetCore.Mvc;
using Qiqi.Scheduler.Console.Services;

namespace Qiqi.Scheduler.Console;

/// <summary>
/// 控制台数据 API 端点映射。
/// 全部端点只读 Redis，与调度器进程完全解耦；
/// 调度器挂掉时本进程仍可独立工作，用于故障诊断。
/// </summary>
public static class ApiEndpoints
{
    /// <summary>API 响应序列化配置：camelCase 属性名，前端直接使用</summary>
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
    };

    /// <summary>
    /// 注册控制台全部数据端点：/api/scheduler/services、pods、stats、self。
    /// 页面入口 / 由 wwwroot 静态文件提供，不在此注册。
    /// </summary>
    /// <param name="app">WebApplication 实例</param>
    public static void MapApiEndpoints(this WebApplication app)
    {
        // 服务列表：扫描 Redis 全部 extends :pods 键，返回各服务的 Pod 摘要与健康状态
        app.MapGet("/api/scheduler/services", async (RedisConsoleService consoleService) =>
            Results.Json(await consoleService.GetServicesAsync(), JsonOptions));

        // Pod 明细：返回单个服务的全部 Pod（心跳/存活/快照），并附加降级/过载/屏蔽状态
        app.MapGet("/api/scheduler/services/{serviceName}/pods", async (
            string serviceName,
            RedisConsoleService consoleService) =>
        {
            var pods = await consoleService.GetPodDetailsAsync(serviceName);
            var degraded = await consoleService.GetDegradedPodsAsync(serviceName);
            var overloaded = await consoleService.GetOverloadedPodsAsync(serviceName);
            var blocked = await consoleService.GetBlockedPodsAsync(serviceName);
            foreach (var pod in pods)
            {
                if (degraded.TryGetValue(pod.Member, out var d))
                {
                    pod.DegradedFailCount = d.FailCount;
                    pod.DegradedUntil = d.Until;
                }
                pod.Overloaded = overloaded.Contains(pod.Member);
                pod.Blocked = blocked.Contains(pod.Member);
            }
            return Results.Json(pods, JsonOptions);
        });

        // 手动屏蔽 Pod：暂停向该 Pod 派发新流量（调度器选路跳过），需手动恢复
        app.MapPost("/api/scheduler/services/{serviceName}/pods/{member}/block", async (
            string serviceName,
            string member,
            RedisConsoleService consoleService) =>
        {
            await consoleService.BlockPodAsync(serviceName, member);
            return Results.Ok(new { blocked = true, member });
        });

        // 恢复被屏蔽的 Pod：删除屏蔽标志，即刻恢复接单
        app.MapDelete("/api/scheduler/services/{serviceName}/pods/{member}/block", async (
            string serviceName,
            string member,
            RedisConsoleService consoleService) =>
        {
            await consoleService.UnblockPodAsync(serviceName, member);
            return Results.Ok(new { blocked = false, member });
        });

        // 统计图表：按服务/单 Pod 过滤，聚合 Redis 分钟桶（range 档位换算出分钟数）
        app.MapGet("/api/scheduler/stats", async (
            string? serviceName,
            string? podMember,
            string? range,
            ConsoleStatsService statsService) =>
        {
            serviceName ??= "";
            var minutes = range switch
            {
                "5m" => 5,
                "30m" => 30,
                "2h" => 120,
                "6h" => 360,
                "12h" => 720,
                "24h" => 1440,
                "48h" => 2880,
                _ => 60
            };
            var result = await statsService.QueryStatsAsync(serviceName, podMember, minutes);
            return Results.Json(result, JsonOptions);
        });

        // Pod 负载占比：聚合分钟桶内各 Pod 转发次数占比 + 均摊度（CV）/失衡判定
        app.MapGet("/api/scheduler/podshare", async (
            string serviceName,
            string? range,
            ConsoleStatsService statsService) =>
        {
            var minutes = range switch
            {
                "5m" => 5,
                "30m" => 30,
                "2h" => 120,
                "6h" => 360,
                "12h" => 720,
                "24h" => 1440,
                "48h" => 2880,
                _ => 60
            };
            var result = await statsService.GetPodShareAsync(serviceName, minutes);
            return Results.Json(result, JsonOptions);
        });

        // 降级/过载趋势：按时间范围从 Redis 分钟桶聚合降级/过载 Pod 数
        app.MapGet("/api/scheduler/healthtrend", async (
            string serviceName,
            string? range,
            [FromServices] HealthTrendService healthTrend) =>
        {
            var minutes = range switch
            {
                "5m" => 5,
                "30m" => 30,
                "2h" => 120,
                "6h" => 360,
                "12h" => 720,
                "24h" => 1440,
                "48h" => 2880,
                _ => 60
            };
            var result = await healthTrend.GetTrendAsync(serviceName, minutes);
            return Results.Json(result, JsonOptions);
        });

        // 控制台自检：返回本进程实例信息（实例 ID / 启动时间 / 内存 / 核心数）
        app.MapGet("/api/scheduler/self", () =>
        {
            var process = System.Diagnostics.Process.GetCurrentProcess();
            return Results.Json(new
            {
                instanceId = Environment.MachineName + "-" + process.Id,
                startTime = process.StartTime.ToString("O"),
                memoryMb = Math.Round(process.WorkingSet64 / 1024.0 / 1024.0, 1),
                processorCount = Environment.ProcessorCount
            }, JsonOptions);
        });

        // 在线压测（异步）：后端代理发请求到业务系统经调度器转发的 mock 接口（浏览器无法高并发直发）。
        // 执行与 HTTP 请求解耦——立即返回 runId，前端轮询 /run/{runId} 取结果，
        // 避免"跑完整个用例"的长阻塞请求被前置网关（CLB/Ingress 约 60s 超时）掐断成 504。
        app.MapPost("/api/benchmark/run", (
            BenchmarkRequest req,
            BenchmarkRunService runService) =>
        {
            // 校验必须字段
            if (string.IsNullOrWhiteSpace(req.BaseUrl) || string.IsNullOrWhiteSpace(req.Service))
                return Results.BadRequest(new { error = "baseUrl 与 service 均必填" });
            if (req.Concurrency is > 200 or < 1)
                return Results.BadRequest(new { error = "concurrency 需在 1~200 之间" });
            if (req.Total is < 1 or > 100000)
                return Results.BadRequest(new { error = "total 需在 1~100000 之间" });

            var run = runService.Start(req);
            return Results.Json(new { runId = run.RunId, status = run.Status }, JsonOptions);
        });

        // 轮询压测任务状态：running 时前端继续等待，done/error 时取回结果
        app.MapGet("/api/benchmark/run/{runId}", (string runId, BenchmarkRunService runService) =>
        {
            var run = runService.Get(runId);
            if (run is null)
                return Results.NotFound(new { error = "任务不存在或已过期" });
            return Results.Json(new
            {
                runId = run.RunId,
                status = run.Status,
                result = run.Result,
                error = run.Error
            }, JsonOptions);
        });

        // 取消压测任务：联动取消底层执行
        app.MapPost("/api/benchmark/run/{runId}/cancel", (string runId, BenchmarkRunService runService) =>
        {
            runService.Cancel(runId);
            return Results.Ok();
        });

        // 生成报告：由当前会话累积的全部用例结果组装 Markdown 并保存（内存仅一份）
        app.MapPost("/api/benchmark/report", (
            BenchmarkReportRequest req,
            BenchmarkReportService reportService) =>
        {
            var report = reportService.Generate(req.Service, req.BaseUrl);
            return report is null
                ? Results.BadRequest(new { error = "当前没有已执行的用例，无法生成报告" })
                : Results.Json(new { report.Markdown, report.StartedAt }, JsonOptions);
        });

        // 获取最新报告（Markdown 原文），供前端"查看报告"渲染
        app.MapGet("/api/benchmark/report", (BenchmarkReportService reportService) =>
        {
            var report = reportService.GetCurrent();
            return report is null
                ? Results.Json((object?)null, JsonOptions)
                : Results.Json(new { report.Markdown, report.StartedAt }, JsonOptions);
        });

        // 开始新会话：清空此前累积（前端每轮压测开始前调用）
        app.MapPost("/api/benchmark/session/start", (BenchmarkReportService reportService) =>
        {
            reportService.StartSession();
            return Results.Ok();
        });
    }
}