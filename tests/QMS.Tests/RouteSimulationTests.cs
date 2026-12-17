using QMS.Core.Route;

namespace QMS.Tests;

public sealed class RouteSimulationTests
{
    // Sea: 50 days (8 weeks), 100 + 1 a kilogram. Air: 8 days (2 weeks), 100 + 10 a kilogram. 1 kg a piece.
    private static readonly SimItem Item = new("a", "1", 50, 100, 1, "Air", 8, 100, 10, 1, 1);

    private static PolicyOutcome Play(ShipPolicy policy, int weeks, Func<int, double> safety, double weekly = 5)
    {
        IReadOnlyDictionary<(string, string), WeekPlan>[] plans =
            [.. Enumerable.Range(0, weeks).Select(k => new Dictionary<(string, string), WeekPlan> { [("a", "1")] = new([.. Enumerable.Repeat(weekly, 12)], safety(k)) })];
        Dictionary<(string, string), double[]> demand = new() { [("a", "1")] = [.. Enumerable.Repeat(weekly, weeks)] };
        return RouteSimulation.Simulate([Item], plans, demand, policy, warmup: 0);
    }

    [Fact]
    public void Steady_demand_is_served_by_each_policy_by_its_own_route()
    {
        PolicyOutcome fast = Play(ShipPolicy.Fast, 30, _ => 10), sea = Play(ShipPolicy.Sea, 30, _ => 10), first = Play(ShipPolicy.SeaFirst, 30, _ => 10);

        Assert.All(new[] { fast, sea, first }, o => Assert.Equal((150.0, 150.0, 0.0), (o.Demand, o.Served, o.ShortUnitWeeks)));
        Assert.Equal((0L, 0.0), (fast.SeaShipments, fast.SeaShare));
        Assert.Equal((0L, 1.0), (sea.FastShipments, sea.SeaShare));
        // Planned by the sea's lead time, nothing is short before the sea: nothing flies.
        Assert.Equal((0L, 1.0), (first.FastShipments, first.SeaShare));
        // Each shipment: its base and a kilogram a piece at its rate.
        Assert.Equal(fast.FastKg * 10, fast.FreightPerKg);
        Assert.Equal(sea.SeaShipments * 100.0, sea.FreightBase);
    }

    [Fact]
    public void When_the_safety_stock_rises_beyond_what_the_sea_can_bring_in_time_the_shortfall_flies()
    {
        // From the 5th week, 40 to keep, not 10: the sea brings it only in the 12th.
        PolicyOutcome sea = Play(ShipPolicy.Sea, 30, k => k < 5 ? 10 : 40), first = Play(ShipPolicy.SeaFirst, 30, k => k < 5 ? 10 : 40);

        Assert.Equal(0, sea.FastShipments);
        Assert.True(first.FastShipments > 0 && first.SeaShipments > 0, $"{first}");
        Assert.True(first.SeaShare < 1 && first.SeaShare > 0.5, $"{first.SeaShare}");
        Assert.Equal(first.Demand, first.Served);
    }
}
