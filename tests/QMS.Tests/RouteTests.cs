using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.LeadTime;
using QMS.Core.Route;

namespace QMS.Tests;

public sealed class RouteTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18); // a Friday of the week from 14 July

    private static MrpOrder Order(long available, double safety, long quantity) =>
        new("1", "a", 1, "Default", 0, null, null, null, "main", null, available, 0, "Steady Demand", "Active", 0.9, 0, safety, safety, 0, quantity, Mrp.Static, null, AsOf);

    private static TransportStats Stats(string vendor, string mode, double days, double? perKg) =>
        new(vendor, mode, "1", days, 1, days, days, days, days, 5, perKg, perKg == null ? null : 100, AsOf);

    // 30 in stock, 5 out each week.
    private static readonly VirtualTransaction[] Weekly =
        [.. Enumerable.Range(1, 8).Select(k => new VirtualTransaction("a", "1", Etas.WeekOf(AsOf.AddDays(7 * k)), VirtualTransactions.Demand, -5))];

    private static string[] Plan(MrpOrder order, VirtualTransaction[] movements, bool bySea = true)
    {
        // main: by sea, slow and cheap (10 days to prepare, 40 on the way); by courier, quick and dear; by truck as set by
        // hand, freight unknown. other: by air, between (no prepare time: what IWI's 20 days leave after 8, 12).
        TransportStats[] transport = [Stats("main", "Courier", 3, 500), Stats("other", "Air", 8, 100), .. bySea ? [Stats("main", "Vessel", 40, 10)] : Array.Empty<TransportStats>()];
        RouteData data = new(
            new[] { order }.AsPolarsQueryable(), movements.AsPolarsQueryable(),
            new[] { new TransportPreference("a", "1", "other", "Air", 1, 3, 0.5, AsOf, AsOf) }.AsPolarsQueryable(),
            new[] { new ItemWeight("a", "main", 2) }.AsPolarsQueryable(), transport.AsPolarsQueryable(),
            new[] { new VendorLeadTime("main", "Truck", 2) }.AsPolarsQueryable(),
            new[] { new PrepareStats("a", "main", "1", 10, 1, 10, 10, 12, 10, 4, AsOf) }.AsPolarsQueryable(),
            new[] { new WarehouseItem("a", "1", 20, 0) }.AsPolarsQueryable());
        IQueryable<RouteOption> query = Routes.Of(data, AsOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        return [.. query.ToList().Select(r => FormattableString.Invariant($"{r.Rank} {r.VendorCode} {r.TransportMode} {r.LeadDays} {r.InTime} {r.Freight} {r.Plan} {r.PlannedQty}"))];
    }

    [Fact]
    public void An_order_goes_by_sea_when_the_sea_comes_in_time()
    {
        // Below the safety stock of 0 in the 7th week from now (1 September); the sea comes on 6 September, within it.
        Assert.Equal(
            [
                "1 main Vessel 50 Y 300 Sea 10", // 100 + 10 a kilogram x 2 kg x 10
                "2 other Air 20 Y 2100  0",
                "3 main Courier 13 Y 10100  0",
                "4 main Truck 12 Y   0", // freight unknown: after those known
            ],
            Plan(Order(30, 0, 10), Weekly));
    }

    [Fact]
    public void What_cannot_wait_for_the_sea_flies_and_the_rest_goes_by_sea()
    {
        // Below the safety stock of 20 in the 3rd week (4 August): the sea comes too late, in the 7th, when the stock is
        // down to -5. 25 fly (the cheapest in time), the other 15 of 40 go by sea.
        Assert.Equal(
            ["1 other Air 20 Y 8100 Bridge 25", "2 main Vessel 50 N 900 Sea 15", "3 main Courier 13 Y 40100  0", "4 main Truck 12 Y   0"],
            Plan(Order(30, 20, 40), Weekly));
    }

    [Fact]
    public void Without_a_sea_route_the_best_route_takes_all()
    {
        // Short already: nothing is in time, the quickest takes all.
        Assert.Equal(
            ["1 main Truck 12 N  Main 10", "2 main Courier 13 N 10100  0", "3 other Air 20 N 2100  0"],
            Plan(Order(-1, 0, 10), [], bySea: false));
    }
}
