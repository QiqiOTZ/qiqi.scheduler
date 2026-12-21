using Microsoft.AspNetCore.Http;

namespace Qiqi.Scheduler.Reporter;

/// <summary>
/// UseScheduler 配置项。业务方通过 <c>app.UseScheduler(options => ...)</c> 控制监控与测试能力。
/// 配置项仅影响当前业务进程，与调度器/控制台的部署无关。
/// </summary>
public sealed class SchedulerOptions
{
    /// <summary>
    /// 附加日志字段提供委托，返回对象 JSON 序列化写入 X-Proxy-Extra 响应头，供调度器解析。可为 null。
    /// </summary>
    public Func<HttpContext, object?>? ExtraProvider { get; set; }

    /// <summary>
    /// 是否启用内置 mock 测试接口（默认 false）。
    /// 启用后业务 Pod 挂载 <see cref="MockRoute"/> 路径的 mock 端点，供控制台在线压测制造
    /// 延迟/失败/内存占用；同时向 Redis 写 mock 启用标记，控制台据此预检。
    /// 默认关闭，避免生产环境暴露测试口。
    /// </summary>
    public bool MockEnabled { get; set; }

    /// <summary>
    /// mock 接口的挂载路径，默认 /__mock。
    /// 双下划线前缀与业务路由区分，避免误读为业务接口；业务方如与自身路由冲突可覆写，
    /// 压测工具按此路径拼接目标地址（表单中可改）。
    /// </summary>
    public string MockRoute { get; set; } = "/__mock";
}