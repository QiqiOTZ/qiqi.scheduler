using Serilog;
using StackExchange.Redis;
using Qiqi.Scheduler.Services.Scheduler;

// 必须在 WebApplication.CreateBuilder 之前初始化 Serilog，因为 builder.Configuration 此时不存在
var env = Environment.GetEnvironmentVariable("ASPNETCORE_ENVIRONMENT");
Log.Logger = new LoggerConfiguration()
    .ReadFrom.Configuration(new ConfigurationBuilder()
        .AddJsonFile("appsettings.json", optional: false, reloadOnChange: true)
        .AddJsonFile($"appsettings.{env}.json", optional: true)
        .Build())
    .CreateLogger();

try
{
    // 创建 Web 主机，加载配置、日志、DI 容器
    var builder = WebApplication.CreateBuilder(args);

    // 用 Serilog 替换内置日志
    builder.Host.UseSerilog();

    // Redis 多路复用连接
    var redisConnection = builder.Configuration.GetConnectionString("RedisCacheConnection");
    if (string.IsNullOrWhiteSpace(redisConnection))
        throw new InvalidOperationException("ConnectionStrings:RedisCacheConnection 未配置");

    builder.Services.AddSingleton<IConnectionMultiplexer>(_ =>
        ConnectionMultiplexer.Connect(redisConnection));

    // Redis Pod 解析器：从 Sorted Set 查询最低负载 Pod
    builder.Services.AddSingleton<RedisPodResolver>();
    
    // YARP 流式转发器
    builder.Services.AddHttpForwarder();
    
    // 调度代理中间件
    builder.Services.AddSingleton<SchedulerProxyMiddleware>();
    
    // 流量统计采集器（内置）：把转发统计写入 Redis 分钟桶，
    // 供独立部署的控制台进程只读。调度器始终启用，不依赖 Console 项目。
    builder.Services.AddSingleton<ProxyStatsCollector>();
    builder.Services.AddSingleton<IProxyObserver>(sp => sp.GetRequiredService<ProxyStatsCollector>());
    
    var app = builder.Build();
    app.Use(async (context, next) =>
    {
        var middleware = context.RequestServices.GetRequiredService<SchedulerProxyMiddleware>();
        await middleware.InvokeAsync(context);

        if (!context.Response.HasStarted)
        {
            await next(context);
        }
    });

    // 健康检查 / 根路径占位
    app.MapGet("/", () => "Qiqi.Scheduler");
    app.Run();
}
finally
{
    // 确保 Serilog 缓冲区落盘
    Log.CloseAndFlush();
}