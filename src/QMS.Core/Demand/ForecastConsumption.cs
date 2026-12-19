using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>
/// What a known order line took of the forecast: <paramref name="Quantity"/> of the week <paramref name="ForecastStep"/>
/// weeks after the as-of's, or with no <paramref name="ForecastStep"/>, what it ordered above the forecast of its window
/// (over-consumption). <paramref name="OrderStep"/> is the forecast week the order is wanted in. The rows of a line sum to
/// its quantity: they are what pegging will follow.
/// </summary>
public sealed record Consumption(
    string ITEMNUM, string Warehouse, string LORD, string LLINE, DateOnly Requested, int OrderStep, int? ForecastStep, double Quantity);

/// <summary>
/// The forecast less what the known orders consumed of it, week by week; how each order consumed it; and the items with
/// known orders that have a forecast at all (<paramref name="Forecast"/>), a week of it above 0.
/// </summary>
public sealed record NetForecast(IQueryable<ForecastWeek> Weeks, IReadOnlyList<Consumption> Consumptions, IReadOnlySet<(string ITEMNUM, string Warehouse)> Forecast);

/// <summary>
/// Forecast consumption: the customer orders known at the as-of take the place of the forecast they were part of, so that
/// they are not counted twice. MRP then plans the net forecast, max(forecast - consumed, 0) a week; the orders themselves
/// reach it through the stock, as BPCS allocates every open order (AVAIL is on hand less allocated, below zero where
/// customers wait). What the orders ask above the forecast is in AVAIL too, and so replenished; it is shown as an
/// exception (<see cref="PlanExceptions.OverConsumed"/>): the forecast too low, or an order out of the ordinary.
/// </summary>
/// <remarks>
/// <para>
/// A known order is placed by the as-of and wanted after it (<see cref="OrderLine.Requested"/>); returns do not consume. A
/// replaced item's order consumes its replacement's forecast, as its demand counts there.
/// </para>
/// <para>
/// An order consumes the forecast of the week it is wanted in, then of the weeks before it, nearest first, as far as
/// <see cref="ForecastParams.ConsumeBackwardWeeks"/> (thirteen weeks, three months) but never the as-of's week or before
/// (that forecast is gone), then of the weeks after it as far as <see cref="ForecastParams.ConsumeForwardWeeks"/> (none
/// by default: consumed forward, excess orders eat into later forecasts). Orders go by the day wanted, then order and line.
/// An order wanted in what is left of the as-of's week consumes from the first forecast week, its own being past; one
/// wanted beyond the horizon has no week of its own and consumes backward into it. With
/// <see cref="ForecastParams.ConsumeOutlierShare"/>, one order takes at most that share of any week's forecast (Oracle's
/// outlier update percent), so that a one-off project order does not wipe out the regular forecast.
/// </para>
/// <para>
/// The consumption is a greedy, one order after another, each week's forecast left shared between them: it has no
/// native query, and runs in C# over the known orders (a few hundred). The net weeks are a query again.
/// </para>
/// </remarks>
public static class ForecastConsumption
{
    private sealed record Known(string ITEMNUM, string Warehouse, string LORD, string LLINE, DateOnly Requested, double LQORD);

    private sealed record Consumed(string ITEMNUM, string Warehouse, int Step, double Quantity);

    /// <summary>The known orders consume <paramref name="forecast"/>; see <see cref="ForecastConsumption"/>.</summary>
    /// <param name="lines">The demand history, which says where a replaced item's demand went.</param>
    public static NetForecast Of(
        IQueryable<OrderLine> orders, IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<ForecastWeek> forecast, DateOnly asOf,
        ForecastParams? settings = null)
    {
        ForecastParams p = settings ?? new();
        if (p.ConsumeBackwardWeeks < 0 || p.ConsumeForwardWeeks < 0)
            throw new ArgumentException("Forecast consumption looks back and forward zero weeks or more.", nameof(settings));
        if (p.ConsumeOutlierShare is <= 0)
            throw new ArgumentException($"An order may consume a share of a week's forecast above 0, not {p.ConsumeOutlierShare}.", nameof(settings));

        IQueryable<Succession> successors = WeeklyDemand.Successors(lines, replacements, asOf);
        List<Known> known =
        [
            .. (from o in orders
                where o.Ordered <= asOf && o.Requested > asOf && o.LQORD > 0
                join s in successors on new { o.ITEMNUM, o.Warehouse } equals new { ITEMNUM = s.ITEMNUM_PARENT, s.Warehouse } into found
                from s in found.DefaultIfEmpty()
                select new Known(s == null ? o.ITEMNUM : s.Successor, o.Warehouse, o.LORD, o.LLINE, o.Requested, o.LQORD)).ToList()
                .OrderBy(k => k.ITEMNUM, StringComparer.Ordinal).ThenBy(k => k.Warehouse, StringComparer.Ordinal).ThenBy(k => k.Requested)
                .ThenBy(k => k.LORD, StringComparer.Ordinal).ThenBy(k => k.LLINE, StringComparer.Ordinal),
        ];

        IQueryable<Route.ItemPlace> places = known.Select(k => new Route.ItemPlace(k.ITEMNUM, k.Warehouse)).Distinct().AsPolarsQueryable();
        Dictionary<(string, string, int), double> gross = (
                from f in forecast
                join i in places on new { f.ITEMNUM, f.Warehouse } equals new { i.ITEMNUM, i.Warehouse }
                select new { f.ITEMNUM, f.Warehouse, f.Step, Quantity = f.Quantity ?? 0 }).ToList()
            .ToDictionary(f => (f.ITEMNUM, f.Warehouse, f.Step), f => f.Quantity);
        Dictionary<(string, string, int), double> left = new(gross);

        DateOnly week = WeeklyDemand.MondayOf(asOf);
        List<Consumption> consumptions = [];
        foreach (Known k in known)
        {
            int step = Math.Max(1, (WeeklyDemand.MondayOf(k.Requested).DayNumber - week.DayNumber) / 7);
            IEnumerable<int> buckets = new[] { step }
                .Concat(Enumerable.Range(1, p.ConsumeBackwardWeeks).Select(back => step - back).TakeWhile(b => b >= 1))
                .Concat(Enumerable.Range(1, p.ConsumeForwardWeeks).Select(ahead => step + ahead));
            double remaining = k.LQORD;
            foreach (int b in buckets)
            {
                if (remaining <= 0) break;
                if (!left.TryGetValue((k.ITEMNUM, k.Warehouse, b), out double free) || free <= 0) continue;
                double most = p.ConsumeOutlierShare is double share ? share * gross[(k.ITEMNUM, k.Warehouse, b)] : double.PositiveInfinity;
                double take = Math.Min(remaining, Math.Min(free, most));
                if (take <= 0) continue;
                left[(k.ITEMNUM, k.Warehouse, b)] = free - take;
                remaining -= take;
                consumptions.Add(new(k.ITEMNUM, k.Warehouse, k.LORD, k.LLINE, k.Requested, step, b, take));
            }
            if (remaining > 0) consumptions.Add(new(k.ITEMNUM, k.Warehouse, k.LORD, k.LLINE, k.Requested, step, null, remaining));
        }

        IQueryable<Consumed> consumed = consumptions
            .Where(c => c.ForecastStep != null)
            .GroupBy(c => (c.ITEMNUM, c.Warehouse, Step: c.ForecastStep!.Value))
            .Select(g => new Consumed(g.Key.ITEMNUM, g.Key.Warehouse, g.Key.Step, g.Sum(c => c.Quantity)))
            .ToList().AsPolarsQueryable();

        IQueryable<ForecastWeek> net =
            from f in forecast
            join c in consumed on new { f.ITEMNUM, f.Warehouse, f.Step } equals new { c.ITEMNUM, c.Warehouse, c.Step } into taken
            from c in taken.DefaultIfEmpty()
            select new ForecastWeek(
                f.ITEMNUM, f.Warehouse, f.ForecastModel, f.Step,
                c == null ? f.Quantity : f.Quantity == null ? null : Math.Max(f.Quantity.Value - c.Quantity, 0));
        return new(net, consumptions, gross.Where(g => g.Value > 0).Select(g => (g.Key.Item1, g.Key.Item2)).ToHashSet());
    }

    /// <summary>
    /// The symptoms and causes of over-consumption: an item whose known orders ask more than the forecast of their windows
    /// (<see cref="PlanExceptions.OverConsumed"/>, needed when the first such order is wanted), and as its causes the order
    /// lines above it (<see cref="PlanExceptions.OrderAboveForecast"/>, an order line each, by order and line). Only an item
    /// with a forecast: one forecast nothing (Single, New, cold or capped to nothing) is planned by its orders, and every
    /// order would be above it. Either way the orders are in the stock and replenished.
    /// </summary>
    public static (List<PlanException> Symptoms, List<ExceptionCause> Causes) Exceptions(NetForecast net)
    {
        List<Consumption> over = [.. net.Consumptions.Where(c => c.ForecastStep == null && net.Forecast.Contains((c.ITEMNUM, c.Warehouse)))];
        List<PlanException> symptoms =
        [
            .. over.GroupBy(c => (c.ITEMNUM, c.Warehouse)).Select(g => new PlanException(
                g.Key.ITEMNUM + "|" + g.Key.Warehouse + "|" + PlanExceptions.OverConsumed, g.Key.ITEMNUM, g.Key.Warehouse, g.Min(c => c.Requested),
                g.Sum(c => c.Quantity), PlanExceptions.OverConsumed)),
        ];
        List<ExceptionCause> causes =
        [
            .. over.Select(c => new ExceptionCause(
                c.ITEMNUM + "|" + c.Warehouse + "|" + PlanExceptions.OverConsumed, PlanExceptions.OrderAboveForecast, c.Requested, c.ITEMNUM, c.Warehouse,
                PlanExceptions.OrderLineObject, c.LORD + "|" + c.LLINE, null,
                FormattableString.Invariant($"{c.Quantity:0.##} above the forecast of its window, wanted {c.Requested:yyyy-MM-dd}"))),
        ];
        return (symptoms, causes);
    }
}
