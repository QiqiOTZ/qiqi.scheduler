using Qiqi.Scheduler.Reporter.Models;

namespace Qiqi.Scheduler.Reporter.Services;

/// <summary>
/// Pod 资源综合评分计算器接口。
/// 实现此接口可自定义评分策略；默认实现为 <see cref="PodResourceScoreCalculator"/>。
/// </summary>
public interface IPodResourceScoreCalculator
{
    /// <summary>
    /// 根据资源快照计算综合得分。分数越低表示 Pod 越空闲。
    /// </summary>
    /// <param name="snapshot">资源采集快照</param>
    /// <returns>综合得分，范围建议 0~100</returns>
    double Calculate(PodResourceSnapshot snapshot);
}