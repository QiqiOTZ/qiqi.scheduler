namespace Qiqi.Scheduler.Reporter.Middlewares;

/// <summary>
/// 进程级在途请求计数器（静态共享）。
/// 由 <see cref="InFlightTrackingMiddleware"/> 在请求进入/完成时原子增减，
/// 供 <see cref="Services.PodResourceReporter"/> 采集"在途慢请求数"。
/// 慢连接（如等待海外供应商 20s 返回）不会释放计数，从而准确反映"占坑"压力，
/// 弥补 CPU/内存/线程池三个资源指标在异步 I/O 场景下的盲区。
/// </summary>
public static class InFlightCounter
{
    private static int _count;

    /// <summary>当前在途请求数</summary>
    public static int Current => Volatile.Read(ref _count);

    /// <summary>请求进入：递增</summary>
    public static void Increment() => Interlocked.Increment(ref _count);

    /// <summary>请求完成/异常：递减</summary>
    public static void Decrement() => Interlocked.Decrement(ref _count);
}