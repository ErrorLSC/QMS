using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.LeadTime;
using QMS.Core.Route;

namespace QMS.Tests;

public sealed class RouteTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18); // a Friday of week 29

    private static MrpOrder Order(string item, long available) =>
        new("1", item, 1, "Default", 0, null, null, null, "main", null, available, 0, "Steady Demand", "Active", 0.9, 0, 0, 0, 0, 10, Mrp.Static, null, AsOf);

    private static TransportStats Stats(string vendor, string mode, double days, double? perKg) =>
        new(vendor, mode, "1", days, 1, days, days, days, days, 5, perKg, perKg == null ? null : 100, AsOf);

    private static List<RouteOption> Rank(MrpOrder order, VirtualTransaction[] movements)
    {
        RouteData data = new(
            new[] { order }.AsPolarsQueryable(), movements.AsPolarsQueryable(),
            new[] { new TransportPreference(order.ITEMNUM, "1", "other", "Air", 1, 3, 0.5, AsOf, AsOf) }.AsPolarsQueryable(),
            new[] { new ItemWeight(order.ITEMNUM, "main", 2) }.AsPolarsQueryable(),
            // main: by sea, slow and cheap; by courier, quick and dear. other: by air, between.
            new[] { Stats("main", "Vessel", 40, 10), Stats("main", "Courier", 3, 500), Stats("other", "Air", 8, 100) }.AsPolarsQueryable(),
            new[] { new VendorLeadTime("main", "Truck", 2) }.AsPolarsQueryable(),
            new[] { new PrepareStats(order.ITEMNUM, "main", "1", 10, 1, 10, 10, 12, 10, 4, AsOf) }.AsPolarsQueryable(),
            new[] { new WarehouseItem(order.ITEMNUM, "1", 20, 0) }.AsPolarsQueryable());
        IQueryable<RouteOption> query = Routes.Of(data, AsOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        return query.ToList();
    }

    private static string[] Show(List<RouteOption> routes) =>
        [.. routes.Select(r => FormattableString.Invariant($"{r.Rank} {r.VendorCode} {r.TransportMode} {r.LeadDays} {r.InTime} {r.Freight}"))];

    [Fact]
    public void The_cheapest_route_in_time_comes_first()
    {
        // 30 in stock, 5 out each week: out in week 7 from now; sea (10 + 40 days) is in time.
        VirtualTransaction[] movements = [.. Enumerable.Range(1, 8).Select(k => new VirtualTransaction("a", "1", Etas.WeekOf(AsOf.AddDays(7 * k)), VirtualTransactions.Demand, -5))];

        Assert.Equal(
            [
                "1 main Vessel 50 Y 300", // 100 + 10 a kilogram x 2 kg x 10
                "2 other Air 20 Y 2100", // no prepare time from other: what IWI's 20 days leave after 8, 12
                "3 main Courier 13 Y 10100",
                "4 main Truck 12 Y ", // set by hand, no freight known
            ],
            Show(Rank(Order("a", 30), movements)));
    }

    [Fact]
    public void Too_late_the_quickest_comes_first()
    {
        // Out already: nothing is in time, the quickest first.
        List<RouteOption> routes = Rank(Order("a", -1), []);

        Assert.Equal(["1 main Truck 12 N ", "2 main Courier 13 N 10100", "3 other Air 20 N 2100", "4 main Vessel 50 N 300"], Show(routes));
        Assert.All(routes, r => Assert.Equal(new DateOnly(2025, 7, 14), r.NeedDate));
    }
}
