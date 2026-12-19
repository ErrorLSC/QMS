using Polars.CSharp.Linq;
using QMS.Core.Demand;

namespace QMS.Tests;

public sealed class ForecastConsumptionTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18); // a Friday: week 1 begins Monday 21 July

    private static DateOnly Week(int step) => new DateOnly(2025, 7, 14).AddDays(7 * step);

    /// <summary>Item a: 10 a week for six weeks.</summary>
    private static ForecastWeek[] Flat(string item = "a", double each = 10, int weeks = 6) =>
        [.. Enumerable.Range(1, weeks).Select(step => new ForecastWeek(item, "1", "Steady Demand", step, each))];

    private static OrderLine Order(string line, int step, double quantity, string item = "a", DateOnly? ordered = null, int day = 2) =>
        new(item, "1", ordered ?? AsOf.AddDays(-3), Week(step).AddDays(day), quantity, "o", line);

    private static NetForecast Net(OrderLine[] orders, ForecastWeek[] forecast, ForecastParams? settings = null, Replacement[]? replacements = null,
        DemandLine[]? lines = null, OnHand[]? stock = null) =>
        ForecastConsumption.Of(
            orders.AsPolarsQueryable(), (lines ?? [new("a", "1", AsOf.AddDays(-30), 1)]).AsPolarsQueryable(),
            (replacements ?? []).AsPolarsQueryable(), forecast.AsPolarsQueryable(), AsOf, settings, stock?.AsPolarsQueryable());

    private static string[] Weeks(NetForecast net) =>
        [.. net.Weeks.ToList().OrderBy(w => w.ITEMNUM).ThenBy(w => w.Step).Select(w => FormattableString.Invariant($"{w.ITEMNUM} {w.Step} {w.Quantity}"))];

    private static string[] Pegs(NetForecast net) =>
        [.. net.Consumptions.Select(c => FormattableString.Invariant($"{c.LLINE} {c.OrderStep}>{(c.ForecastStep is int s ? s.ToString() : "over")} {c.Quantity}"))];

    [Fact]
    public void An_order_consumes_its_own_week_then_the_weeks_before_it_nearest_first()
    {
        NetForecast net = Net([Order("1", 4, 25)], Flat());

        Assert.Equal(["1 4>4 10", "1 4>3 10", "1 4>2 5"], Pegs(net));
        Assert.Equal(["a 1 10", "a 2 5", "a 3 0", "a 4 0", "a 5 10", "a 6 10"], Weeks(net));
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", net.Weeks.Explain());
    }

    [Fact]
    public void What_the_window_cannot_hold_is_over_consumed_and_shown_as_an_exception_with_its_order_lines()
    {
        // Two weeks back at most, and the as-of's week is past: the first order takes weeks 2 and 1, the second finds nothing left.
        NetForecast net = Net([Order("1", 2, 25), Order("2", 1, 4)], Flat(), new() { ConsumeBackwardWeeks = 2 });

        Assert.Equal(["2 1>1 4", "1 2>2 10", "1 2>1 6", "1 2>over 9"], Pegs(net)); // by the day wanted: line 2 (week 1) first
        // Every piece of every order is somewhere: consumed or over.
        Assert.Equal(29, net.Consumptions.Sum(c => c.Quantity), 9);

        var (symptoms, causes) = ForecastConsumption.Exceptions(net);
        PlanException symptom = Assert.Single(symptoms);
        Assert.Equal(("a|1|OverConsumed", 9.0, Week(2).AddDays(2)), (symptom.ExceptionId, symptom.ShortQty, symptom.NeedDate));
        ExceptionCause cause = Assert.Single(causes);
        Assert.Equal((PlanExceptions.OrderAboveForecast, PlanExceptions.OrderLineObject, "o|1"), (cause.CauseCode, cause.ObjectKind, cause.ObjectRef));
    }

    [Fact]
    public void An_item_forecast_nothing_is_planned_by_its_orders_and_shows_no_exception()
    {
        NetForecast net = Net([Order("1", 2, 5)], [.. Flat(each: 0), .. Flat("b")]);

        Assert.Equal(["1 2>over 5"], Pegs(net));
        Assert.Empty(ForecastConsumption.Exceptions(net).Symptoms);
    }

    [Fact]
    public void Forward_consumption_is_off_unless_set_and_the_outlier_share_caps_one_order()
    {
        Assert.Equal(["1 1>1 10", "1 1>over 5"], Pegs(Net([Order("1", 1, 15)], Flat())));
        Assert.Equal(["1 1>1 10", "1 1>2 5"], Pegs(Net([Order("1", 1, 15)], Flat(), new() { ConsumeForwardWeeks = 1 })));
        // At most half a week's forecast by one order: 5 of week 3, 5 of week 2, 5 of week 1.
        Assert.Equal(["1 3>3 5", "1 3>2 5", "1 3>1 5", "1 3>over 3"], Pegs(Net([Order("1", 3, 18)], Flat(), new() { ConsumeOutlierShare = 0.5 })));
    }

    [Fact]
    public void Only_orders_placed_by_the_as_of_and_wanted_after_it_consume_and_returns_do_not()
    {
        OrderLine[] orders =
        [
            Order("later", 2, 5, ordered: AsOf.AddDays(1)), // not placed yet
            Order("past", 0, 5, day: -3), // wanted before the as-of: history
            Order("return", 2, -5),
            Order("weekend", 0, 3, day: 6), // Sunday 20 July, in the as-of's week: from week 1
        ];

        NetForecast net = Net(orders, Flat());

        Assert.Equal(["weekend 1>1 3"], Pegs(net));
    }

    [Fact]
    public void A_replaced_items_order_consumes_the_forecast_of_its_replacement()
    {
        DemandLine[] lines = [new("old", "1", AsOf.AddDays(-30), 1), new("new", "1", AsOf.AddDays(-20), 1)];
        NetForecast net = Net([Order("1", 1, 4, item: "old")], Flat("new"), replacements: [new("old", "new", "1", "Y")], lines: lines);

        Assert.Equal("new 1 6", Weeks(net)[0]);
        Assert.Equal("new", Assert.Single(net.Consumptions).ITEMNUM);
    }

    [Fact]
    public void What_the_allocation_does_not_hold_is_planned_as_demand_the_latest_wanted_lines_first_and_shown()
    {
        // 6 allocated (on hand 4, available -2) holds line 1 (week 1, 4) and 2 of line 2 (week 3, 5): 3 of it are not.
        // The forecast of 10 a week is consumed all the same.
        NetForecast net = Net([Order("1", 1, 4), Order("2", 3, 5), Order("other", 2, 2, item: "b")], [.. Flat(), .. Flat("b", 0)],
            stock: [new("a", "1", 4, -2)]);

        Assert.Equal(["a o 2 3 3", "b o other 2 2"], net.Unallocated.Select(u => FormattableString.Invariant($"{u.ITEMNUM} {u.LORD} {u.LLINE} {u.Step} {u.Quantity}")));
        Assert.Equal(["a 1 6", "a 2 10", "a 3 5", "a 4 10", "a 5 10", "a 6 10"], Weeks(net)[..6]); // consumed
        string[] planned = [.. net.Planned.ToList().OrderBy(w => w.ITEMNUM).ThenBy(w => w.Step).Select(w => FormattableString.Invariant($"{w.ITEMNUM} {w.Step} {w.Quantity}"))];
        Assert.Equal(["a 1 6", "a 2 10", "a 3 8", "a 4 10", "a 5 10", "a 6 10", "b 1 0", "b 2 2"], planned[..8]);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", net.Planned.Explain());

        var (symptoms, causes) = ForecastConsumption.UnallocatedExceptions(net);
        Assert.Equal(["a|1|Unallocated 3", "b|1|Unallocated 2"], symptoms.Select(e => FormattableString.Invariant($"{e.ExceptionId} {e.ShortQty}")));
        Assert.Equal([PlanExceptions.OrderNotAllocated, PlanExceptions.OrderNotAllocated], causes.Select(c => c.CauseCode));
        // Without the stock, every known order is taken as held.
        Assert.Empty(Net([Order("1", 1, 4)], Flat()).Unallocated);
    }

    [Fact]
    public void An_order_wanted_beyond_the_horizon_consumes_back_into_it()
    {
        Assert.Equal(["1 8>6 10", "1 8>5 2"], Pegs(Net([Order("1", 8, 12)], Flat())));
    }
}
