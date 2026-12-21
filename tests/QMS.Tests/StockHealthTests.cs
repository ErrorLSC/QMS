using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.LeadTime;

namespace QMS.Tests;

public sealed class StockHealthTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18);

    private static Peg Supply(string item, string kind, double quantity, string reference = "") =>
        new(item, "1", "", "", null, kind, reference, "", AsOf, quantity, null);

    private static DemandWeek Week(string item, int ago, double quantity) => new(item, "1", AsOf.AddDays(-7 * ago), ago, quantity);

    private static Delivery Delivered(string item, string po, DateOnly invoiced, long prepare) =>
        new(po, "1", "v1", "1", item, invoiced, invoiced.AddDays(30), prepare, 30, "Vessel");

    [Fact]
    public void The_most_an_item_needs_is_its_safety_stock_and_a_cycle_at_the_ninetieth_percentile_by_policy_and_as_measured()
    {
        // a: 30 on hand and 10 on order, safety 5, 2 a week forecast, weeks of 0 and 4 (deviation 2.83), MOQ 3; four orders a year.
        // b: 4 on hand, MOQ 10, no forecast, not ordered for a year: the longest cycle. c: nothing on hand or on order, left out.
        Peg[] pegs =
        [
            Supply("a", Pegging.OnHandSupply, 30), Supply("a", Pegging.PoLine, 6, "P1|1"), Supply("a", Pegging.PoLine, 4, "P1|1"),
            Supply("b", Pegging.OnHandSupply, 4), Supply("c", Pegging.Planned, 7, "v|Courier"),
        ];
        ItemSafety[] safeties = [new("a", "1", 0.9, 5, 5, AsOf)];
        ForecastWeek[] forecast = [.. Enumerable.Range(0, 27).Select(s => new ForecastWeek("a", "1", "m", s, s == 0 ? 100 : 2))];
        DemandWeek[] history = [Week("a", 1, 0), Week("a", 2, 4)];
        WarehouseOrdering[] orderings = [new("a", "1", 70, 0, 3, null), new("b", "1", 70, 0, 10, null)];
        Delivery[] deliveries =
        [
            Delivered("a", "P7", AsOf.AddDays(-100), 10), Delivered("a", "P8", AsOf.AddDays(-50), 10),
            Delivered("a", "P8", AsOf.AddDays(-40), 10), // a second line of one order
            Delivered("a", "P2", AsOf.AddDays(-400), 10), // more than a year ago
        ];
        OpenLine[] open =
        [
            new("P1", "1", "a", "1", "v1", 10, 10, 0, AsOf.AddDays(-20), null, "Vessel", null), new("P9", "1", "a", "1", "v1", 1, 1, 0, AsOf.AddDays(-200), null, "Vessel", null),
        ];

        IQueryable<StockLevel> query = StockHealth.Of(
            pegs.AsPolarsQueryable(), safeties.AsPolarsQueryable(), forecast.AsPolarsQueryable(), history.AsPolarsQueryable(), orderings.AsPolarsQueryable(),
            deliveries.AsPolarsQueryable(), open.AsPolarsQueryable(), AsOf, 26);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<StockLevel> levels = query.ToList();

        Assert.Equal(["a", "b"], levels.Select(l => l.ITEMNUM));
        double z = 1.2815515655446004, deviation = Math.Sqrt(8);
        StockLevel a = levels[0];
        Assert.Equal((30.0, 10.0, 5.0, 2.0, 3.0, 4L), (a.OnHand, a.OnOrder, a.SafetyStock, a.WeeklyForecast, a.MinLot, a.OrdersPastYear));
        Assert.Equal(deviation, a.WeeklyDeviation, 1e-9);
        Assert.Equal(2 + z * deviation, a.CycleQty, 1e-6); // a week at P90 is more than the MOQ
        Assert.Equal(5 + 2 + z * deviation, a.MaxStock, 1e-6);
        Assert.Equal(40 - (5 + 2 + z * deviation), a.OverStock, 1e-6);
        Assert.Equal(13.0, a.MeasuredCycleWeeks); // 52 weeks over 4 orders
        Assert.Equal(5 + 26 + z * deviation * Math.Sqrt(13), a.MeasuredMaxStock!.Value, 1e-6);
        Assert.Equal(0, a.MeasuredOverStock); // 40 is less than that: no over stock by the cycle measured

        StockLevel b = levels[1];
        Assert.Equal((10.0, 10.0, 0.0, 0L, (double?)13, (double?)0), (b.CycleQty, b.MaxStock, b.OverStock, b.OrdersPastYear, b.MeasuredCycleWeeks, b.MeasuredOverStock));
    }
}
