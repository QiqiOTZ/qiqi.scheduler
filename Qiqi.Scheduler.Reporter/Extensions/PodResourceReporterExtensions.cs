using StackExchange.Redis;
using Qiqi.Scheduler.Reporter.Services;

// ReSharper disable once CheckNamespace —— 约定使用方只需写一行 using 即可
namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// PodResourceReporter DI 注册扩展方法。
/// 使用方（Gateway）只需一行 AddPodResourceReporter() 即可完成注入。
/// </summary>
public static class PodResourceReporterExtensions
{
    /// <summary>
    /// 注册 Pod 资源上报服务（使用默认评分算法 <see cref="PodResourceScoreCalculator"/>）。
    /// 如需自定义评分策略，调用泛型重载 <see cref="AddPodResourceReporter{TCalculator}"/>。
    /// </summary>
    /// <param name="services">DI 容器</param>
    /// <param name="configuration">应用程序配置</param>
    /// <param name="serviceName">服务标识，如 "my-service"，用于区分不同服务在 Redis 中的 key 前缀</param>
    public static IServiceCollection AddPodResourceReporter(
        this IServiceCollection services,
        IConfiguration configuration,
        string serviceName)
    {
        services.AddSingleton<IPodResourceScoreCalculator>(_ => PodResourceScoreCalculator.Create());
        return services.AddPodResourceReporterCore(configuration, serviceName);
    }

    /// <summary>
    /// 注册 Pod 资源上报服务（使用自定义评分算法）。
    /// <typeparamref name="TCalculator"/> 必须实现 <see cref="IPodResourceScoreCalculator"/>。
    /// </summary>
    /// <typeparam name="TCalculator">自定义评分计算器类型</typeparam>
    /// <param name="services">DI 容器</param>
    /// <param name="configuration">应用程序配置</param>
    /// <param name="serviceName">服务标识，如 "my-service"，用于区分不同服务在 Redis 中的 key 前缀</param>
    public static IServiceCollection AddPodResourceReporter<TCalculator>(
        this IServiceCollection services,
        IConfiguration configuration,
        string serviceName)
        where TCalculator : class, IPodResourceScoreCalculator
    {
        services.AddSingleton<IPodResourceScoreCalculator, TCalculator>();
        return services.AddPodResourceReporterCore(configuration, serviceName);
    }

    /// <summary>
    /// 注册上报器核心依赖：Redis 连接、PodResourceReporter、PodSnapshotCleaner。
    /// 校验 Redis 连接串存在，缺失时启动即抛异常。
    /// </summary>
    /// <param name="services">DI 容器</param>
    /// <param name="configuration">应用程序配置，读取 ConnectionStrings:RedisCacheConnection</param>
    /// <param name="serviceName">服务标识，用于构造 Redis key 前缀</param>
    private static IServiceCollection AddPodResourceReporterCore(
        this IServiceCollection services,
        IConfiguration configuration,
        string serviceName)
    {
        var connectionString = configuration.GetConnectionString("RedisCacheConnection");
        if (string.IsNullOrWhiteSpace(connectionString))
            throw new InvalidOperationException("ConnectionStrings:RedisCacheConnection 未配置");

        services.AddSingleton<IConnectionMultiplexer>(_ =>
            ConnectionMultiplexer.Connect(connectionString));

        services.AddSingleton<PodResourceReporter>(sp => new PodResourceReporter(
            sp.GetRequiredService<IConnectionMultiplexer>(),
            sp.GetRequiredService<IPodResourceScoreCalculator>(),
            serviceName));
        services.AddSingleton<IPodResourceReporter>(sp => sp.GetRequiredService<PodResourceReporter>());
        services.AddHostedService(sp => sp.GetRequiredService<PodResourceReporter>());

        // 死 Pod 数据清扫器
        services.AddSingleton<PodSnapshotCleaner>(sp => new PodSnapshotCleaner(
            sp.GetRequiredService<IConnectionMultiplexer>(),
            serviceName));
        services.AddHostedService(sp => sp.GetRequiredService<PodSnapshotCleaner>());

        return services;
    }
}