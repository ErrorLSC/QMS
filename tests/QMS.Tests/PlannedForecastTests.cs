using System.Text.RegularExpressions;

namespace QMS.Tests;

public sealed class PlannedForecastTests
{
    /// <summary>
    /// A step that forecasts for itself would miss what changes the plan's forecast, and plan another demand than the rest.
    /// Those that may: the backtest and the simulation of shipping, which try the methods on the past, and, as yet, the safety
    /// stock of burst demand.
    /// </summary>
    [Fact]
    public void Every_step_of_the_chain_takes_the_plans_forecast_from_one_place()
    {
        string root = Path.Combine(PrivateNamesTests.Root, "src");
        Dictionary<string, string> files = new[] { "*.cs", "*.razor" }.SelectMany(p => Directory.EnumerateFiles(root, p, SearchOption.AllDirectories))
            .Where(f => !Path.GetRelativePath(root, f).Split(Path.DirectorySeparatorChar).Intersect(["bin", "obj"]).Any())
            .ToDictionary(f => Path.GetRelativePath(root, f).Replace('\\', '/'), File.ReadAllText);
        string[] Calling(string method) => [.. files.Where(f => Regex.IsMatch(f.Value, $@"(?<!<see cref=""){Regex.Escape(method)}\(")).Select(f => f.Key).Order(StringComparer.Ordinal)];

        // The trials are of the past, and of a method a planner asks for: no step of the chain.
        Assert.Equal(["QMS.Core/Demand/Backtest.cs", "QMS.Core/Demand/ForecastTrials.cs", "QMS.Core/Demand/PlannedForecast.cs", "QMS.Core/Demand/SafetyStock.cs", "QMS.Core/Route/RouteSimulation.cs"], Calling("DemandForecast.Weeks"));
        Assert.Equal(["QMS.Core/Demand/Backtest.cs", "QMS.Core/Demand/PlannedForecast.cs"], Calling("ForecastConsumption.Of"));
        Assert.Empty(Calling("DemandForecast.Of"));
        Assert.Equal(["QMS.Core/Demand/ForecastTable.cs", "QMS.Core/Demand/MrpTable.cs", "QMS.Core/Fcl/Consolidation.cs", "QMS.Core/Planning/InventoryPlan.cs"],
            Calling("PlannedForecast.Weeks").Union(Calling("PlannedForecast.Net")).Union(Calling("PlannedForecast.Planned")).Order(StringComparer.Ordinal));
    }
}
