namespace Qiqi.Scheduler.Reporter;

/// <summary>
/// 环境变量读取工具类，提供类型安全的默认值回退逻辑。
/// </summary>
public static class EnvHelper
{
    /// <summary>
    /// 从环境变量读取字符串值，未设置或空白时返回 null。
    /// </summary>
    public static string? GetString(string key)
    {
        var value = Environment.GetEnvironmentVariable(key);
        return string.IsNullOrWhiteSpace(value) ? null : value;
    }

    /// <summary>
    /// 从环境变量读取 int 值，读取失败或未设置时返回默认值。
    /// </summary>
    public static int GetInt(string key, int defaultValue)
    {
        var value = GetString(key);
        return value is not null && int.TryParse(value, out var result) ? result : defaultValue;
    }

    /// <summary>
    /// 从环境变量读取 long 值，读取失败或未设置时返回默认值。
    /// </summary>
    public static long GetLong(string key, long defaultValue)
    {
        var value = GetString(key);
        return value is not null && long.TryParse(value, out var result) ? result : defaultValue;
    }

    /// <summary>
    /// 从环境变量读取 double 值，读取失败或未设置时返回默认值。
    /// </summary>
    public static double GetDouble(string key, double defaultValue)
    {
        var value = GetString(key);
        return value is not null && double.TryParse(value, out var result) ? result : defaultValue;
    }
}