using StackExchange.Redis;
using Qiqi.Scheduler.Console;
using Qiqi.Scheduler.Console.Services;

// 控制台为独立部署进程：只读 Redis，与调度器通过 Redis 契约解耦。
var builder = WebApplication.CreateBuilder(args);

// Redis 多路复用连接（与调度器共用同一 Redis 实例）
var redisConnection = builder.Configuration.GetConnectionString("RedisCacheConnection");
if (string.IsNullOrWhiteSpace(redisConnection))
    throw new InvalidOperationException("ConnectionStrings:RedisCacheConnection 未配置");

builder.Services.AddSingleton<IConnectionMultiplexer>(_ =>
    ConnectionMultiplexer.Connect(redisConnection));

builder.Services.AddSingleton<RedisConsoleService>();
builder.Services.AddSingleton<ConsoleStatsService>();
builder.Services.AddSingleton<BenchmarkService>();
builder.Services.AddSingleton<BenchmarkReportService>();
builder.Services.AddSingleton<BenchmarkRunService>();
// 健康趋势采样服务：具体类型注册供 Minimal API 服务解析（AddHostedService 只映射 IHostedService）
builder.Services.AddSingleton<HealthTrendService>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<HealthTrendService>());
builder.Services.AddHttpClient("benchmark", client =>
{
    // 压测目标可能长延迟（如 60s+），不做客户端超时，由用户取消令牌接管
    client.Timeout = Timeout.InfiniteTimeSpan;
});

var app = builder.Build();

// 前缀自适应：请求以 /console 开头时先剥掉再交给路由，否则原样放行。
// 必须在 UseRouting/UseEndpoints 之前执行——否则路由已按原路径匹配，剥前缀时为时已晚，API 会 404。
const string _consolePrefix = "/console";
app.Use(async (context, next) =>
{
    var path = context.Request.Path.Value ?? "/";
    if (path.StartsWith(_consolePrefix, StringComparison.OrdinalIgnoreCase))
    {
        context.Request.Path = path.Length == _consolePrefix.Length
            ? PathString.FromUriComponent("/")
            : new PathString(path[_consolePrefix.Length..]);
    }
    await next();
});

app.UseRouting();

// 访问 /console（无尾斜杠）→ 301 到 /console/，保证静态资源相对路径正确解析
app.Use(async (context, next) =>
{
    var path = context.Request.Path.Value ?? "/";
    if (path.Equals(_consolePrefix, StringComparison.OrdinalIgnoreCase))
    {
        context.Response.Redirect(_consolePrefix + "/");
        return;
    }
    await next();
});

// index.html 位于 wwwroot，默认映射到 /
app.UseDefaultFiles();
app.UseStaticFiles();

// 数据端点：全部只读 Redis
app.MapApiEndpoints();

app.UseEndpoints(_ => { });

app.Run();