using Polars.CSharp.Linq;
using QMS.Core.Route;

namespace QMS.Tests;

public sealed class RoutesTests
{
    private static RouteCandidate Route(string vendor, string mode, long lead, double? perKg, bool main = false) =>
        new("a", "1", vendor, mode, 0, Routes.FromStats, lead, lead, 0, perKg, 2, main);

    private static readonly RouteCandidate[] Candidates =
    [
        Route("cheap", "Vessel", 60, 10), Route("quick", "Vessel", 30, 20), Route("unknown", "Vessel", 20, null),
        Route("cheap", "Air", 9, 300), Route("quick", "Air", 5, 900), Route("main", "Courier", 5, 900, main: true),
    ];

    [Fact]
    public void By_sea_the_cheapest_wins_otherwise_the_quickest_ties_to_the_main_vendor_natively()
    {
        IQueryable<RankedRoute> query = Routes.Ranked(Candidates.AsPolarsQueryable());

        List<RankedRoute> ranked = query.ToList();

        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal(6, ranked.Count);
        // The nested record comes back whole.
        Assert.All(ranked, r => Assert.Contains(r.Route, Candidates));
        RankedRoute sea = Assert.Single(ranked, r => r.Sea && r.Best), other = Assert.Single(ranked, r => !r.Sea && r.Best);
        Assert.Equal(("cheap", "Vessel"), (sea.Route.VendorCode, sea.Route.TransportMode));
        // 5 days twice: the main vendor's.
        Assert.Equal(("main", "Courier"), (other.Route.VendorCode, other.Route.TransportMode));
    }

    [Fact]
    public void A_preferred_vendor_comes_first_of_its_kind()
    {
        IQueryable<RouteCandidate> query = Routes.Ranked(Candidates.AsPolarsQueryable(), "quick").Where(r => r.Best).Select(r => r.Route);

        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal([("quick", "Air"), ("quick", "Vessel")], query.ToList().Select(r => (r.VendorCode, r.TransportMode)).Order());
    }
}
