using QMS.Core.Demand;

namespace QMS.Tests;

/// <summary>
/// The settings the Python version worked by: each demand type its own forecast method, the safety stock of the formula
/// unscaled. Tests of the methods themselves and against Python's stored results take them; the defaults are what the
/// backtest found better.
/// </summary>
internal static class AsPython
{
    public static readonly IReadOnlyDictionary<string, string> Methods = new Dictionary<string, string>();

    public static readonly ForecastParams Forecast = new() { MethodsByType = Methods, HorizonWeeks = 12 }; // Python forecast 12 weeks

    public static readonly SafetyParams Safety = new() { Scale = 1, MethodsByType = Methods };
}
