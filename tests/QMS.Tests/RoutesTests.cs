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

    [Fact]
    public void A_priority_comes_before_cost_and_speed_and_after_a_preferred_vendor()
    {
        // The dearer sea route and the slower air route given priority 1: each wins its kind.
        RouteCandidate[] prioritised = [.. Candidates.Select(c => c.VendorCode == "quick" && c.TransportMode == "Vessel" || c.VendorCode == "cheap" && c.TransportMode == "Air"
            ? c with { Priority = 1, PrioritySource = RoutePriorities.Internal } : c)];
        IQueryable<RouteCandidate> query = Routes.Ranked(prioritised.AsPolarsQueryable()).Where(r => r.Best).Select(r => r.Route);

        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal([("cheap", "Air"), ("quick", "Vessel")], query.ToList().Select(r => (r.VendorCode, r.TransportMode)).Order());
        // A hub still comes first.
        Assert.Equal([("main", "Courier"), ("quick", "Vessel")],
            Routes.Ranked(prioritised.AsPolarsQueryable(), "main").Where(r => r.Best).Select(r => r.Route).ToList().Select(r => (r.VendorCode, r.TransportMode)).Order());
    }

    [Fact]
    public void Of_the_priorities_that_match_a_route_the_fed_in_wins_then_the_most_specific_then_the_lowest()
    {
        VendorRoute[] routes = [new("a", "1", "v", "Vessel"), new("a", "1", "v", "Air"), new("b", "1", "v", "Vessel"), new("c", "1", "w", "Truck")];
        RoutePriority[] priorities =
        [
            new(null, null, "v", null, 5, RoutePriorities.Internal),            // all of v
            new("a", null, "v", "Vessel", 3, RoutePriorities.Internal),         // a by sea from v: more specific
            new(null, null, null, "Vessel", 1, RoutePriorities.Internal),       // any sea: less specific, lower number
            new("b", null, null, null, 9, RoutePriorities.External),            // fed in for b: wins over the planners'
        ];
        IQueryable<RouteRank> query = RoutePriorities.Resolve(routes.AsPolarsQueryable(), priorities.AsPolarsQueryable());

        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal(["a Air 5 Internal", "a Vessel 3 Internal", "b Vessel 9 External"],
            query.ToList().Select(r => $"{r.ITEMNUM} {r.TransportMode} {r.Priority} {r.Source}").Order());
    }

    [Fact]
    public void A_manual_priority_a_scenario_sets_comes_before_the_fed_in_and_the_planners_and_hides_them()
    {
        VendorRoute[] routes = [new("a", "1", "v", "Vessel"), new("b", "1", "v", "Vessel")];
        RoutePriority[] priorities =
        [
            new("a", null, "v", "Vessel", 3, RoutePriorities.Internal),
            new("b", null, null, null, 9, RoutePriorities.External),
            new("b", null, null, null, 7, RoutePriorities.Internal),
            new(null, null, "v", null, 8, RoutePriorities.Manual, "scenario 'x'"), // less specific, yet first
        ];
        IQueryable<RouteRank> query = RoutePriorities.Resolve(routes.AsPolarsQueryable(), priorities.AsPolarsQueryable());

        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal(["a 8 Manual", "b 8 Manual"], query.ToList().Select(r => $"{r.ITEMNUM} {r.Priority} {r.Source}").Order());
        Assert.Equal([7L], RoutePriorities.Shadowed(priorities).Select(p => p.Priority)); // b's planners' under the one fed in
        Assert.Equal([3L, 9L, 7L], RoutePriorities.Shadowed([.. priorities, new("a", null, "v", "Vessel", 1, RoutePriorities.Manual), new("b", null, null, null, 2, RoutePriorities.Manual)])
            .Select(p => p.Priority));
    }
}
