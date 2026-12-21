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
/// A known order line, or the part of it, that the stock's allocation does not hold (<see cref="ForecastConsumption"/>):
/// MRP plans it as demand of the forecast week <paramref name="Step"/> it is wanted in.
/// </summary>
public sealed record UnallocatedOrder(string ITEMNUM, string Warehouse, string LORD, string LLINE, DateOnly Requested, int Step, double Quantity);

/// <summary>
/// The forecast less what the known orders consumed of it, week by week (<paramref name="Weeks"/>); how each order
/// consumed it; the items with known orders that have a forecast at all (<paramref name="Forecast"/>), a week of it above
/// 0; the known orders the allocation does not hold (<paramref name="Unallocated"/>); and what MRP plans,
/// <paramref name="Planned"/>: the net forecast and those orders, week by week.
/// </summary>
public sealed record NetForecast(
    IQueryable<ForecastWeek> Weeks, IReadOnlyList<Consumption> Consumptions, IReadOnlySet<(string ITEMNUM, string Warehouse)> Forecast,
    IReadOnlyList<UnallocatedOrder> Unallocated, IQueryable<ForecastWeek> Planned)
{
    /// <summary>What is to be sent to other warehouses (<see cref="Network.Transfers"/>), which <see cref="Planned"/> holds too.</summary>
    public IReadOnlyList<Network.PlannedTransfer> Transfers { get; init; } = [];

    /// <summary>The transfer orders placed and not sent (<see cref="Network.OpenTransfer"/>): stock allocated at the warehouse that sends them, each a demand of its own there.</summary>
    public IReadOnlyList<Network.OpenTransfer> Placed { get; init; } = [];

    /// <summary>With the <paramref name="first"/> stock of new products as demand of the week it is to be there by (<see cref="NewProducts"/>).</summary>
    public NetForecast Stocked(IReadOnlyList<GivenSafety> first)
    {
        if (first.Count == 0) return this;
        IQueryable<GivenSafety> wanted = first.AsPolarsQueryable();
        return this with
        {
            Planned =
                from f in Planned
                join s in wanted on new { f.ITEMNUM, f.Warehouse, f.Step } equals new { s.ITEMNUM, s.Warehouse, s.Step } into begins
                from s in begins.DefaultIfEmpty()
                select new ForecastWeek(f.ITEMNUM, f.Warehouse, f.ForecastModel, f.Step, s == null ? f.Quantity : (f.Quantity ?? 0) + s.Pieces),
        };
    }

    private sealed record Sending(string ITEMNUM, string Warehouse, int Step, double Quantity);

    /// <summary>With the transfers as demand of the warehouses that send them, in the week each is due (now: the first).</summary>
    public NetForecast With(IReadOnlyList<Network.PlannedTransfer> transfers)
    {
        if (transfers.Count == 0) return this;
        IQueryable<Sending> sent = transfers.GroupBy(t => (t.ITEMNUM, t.FromWarehouse, Step: (int)Math.Max(1, t.DueWeek)))
            .Select(g => new Sending(g.Key.ITEMNUM, g.Key.FromWarehouse, g.Key.Step, g.Sum(t => t.Quantity))).AsPolarsQueryable();
        return this with
        {
            Transfers = transfers,
            Planned =
                from f in Planned
                join s in sent on new { f.ITEMNUM, f.Warehouse, f.Step } equals new { s.ITEMNUM, s.Warehouse, s.Step } into leaving
                from s in leaving.DefaultIfEmpty()
                select new ForecastWeek(f.ITEMNUM, f.Warehouse, f.ForecastModel, f.Step, s == null ? f.Quantity : (f.Quantity ?? 0) + s.Quantity),
        };
    }
}

/// <summary>
/// Forecast consumption: the customer orders known at the as-of take the place of the forecast they were part of, so that
/// they are not counted twice. MRP then plans the net forecast, max(forecast - consumed, 0) a week; the orders themselves
/// reach it through the stock where BPCS allocated them (AVAIL is on hand less allocated, below zero where customers
/// wait), and as demand where it did not. What the orders ask above the forecast is replenished either way; it is shown
/// as an exception (<see cref="PlanExceptions.OverConsumed"/>): the forecast too low, or an order out of the ordinary.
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
/// The allocation (QTYOH - AVAIL, a replaced item's with its replacement's) holds only about half the known orders: an
/// item without a stock row has none at all. Given the stock, an item's allocation is taken to hold its known orders
/// earliest wanted first, and what it does not hold, max(known - allocated, 0), is planned as demand in the week each
/// line is wanted (from the first forecast week; one wanted beyond the horizon is not planned yet), and shown as an
/// exception (<see cref="PlanExceptions.Unallocated"/>): a line to check in the ERP, an order sales placed and forgot
/// among them. Nothing tells a line shipped early (the ship date LSDTE is not kept reliably): it would count here too.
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

    private sealed record Added(string ITEMNUM, string Warehouse, int Step, double Quantity);

    /// <summary>The known orders consume <paramref name="forecast"/>; see <see cref="ForecastConsumption"/>.</summary>
    /// <param name="lines">The demand history, which says where a replaced item's demand went.</param>
    /// <param name="stock">The stock, whose allocation holds known orders; without it, every known order is taken as held.</param>
    public static NetForecast Of(
        IQueryable<OrderLine> orders, IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<ForecastWeek> forecast, DateOnly asOf,
        ForecastParams? settings = null, IQueryable<OnHand>? stock = null)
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

        // What the allocation does not hold, the latest-wanted lines of each item.
        List<UnallocatedOrder> unallocated = [];
        if (stock != null)
        {
            Dictionary<(string, string), double> allocated = (
                    from s in stock
                    join r in successors on new { s.ITEMNUM, s.Warehouse } equals new { ITEMNUM = r.ITEMNUM_PARENT, r.Warehouse } into taken
                    from r in taken.DefaultIfEmpty()
                    join i in places on new { ITEMNUM = r == null ? s.ITEMNUM : r.Successor, s.Warehouse } equals new { i.ITEMNUM, i.Warehouse }
                    group (s.QTYOH ?? 0) - (s.AVAIL ?? 0) by new { i.ITEMNUM, i.Warehouse } into g
                    select new { g.Key.ITEMNUM, g.Key.Warehouse, Allocated = g.Sum() }).ToList()
                .ToDictionary(a => (a.ITEMNUM, a.Warehouse), a => Math.Max(a.Allocated, 0));
            foreach (var item in known.GroupBy(k => (k.ITEMNUM, k.Warehouse)))
            {
                double held = allocated.GetValueOrDefault(item.Key);
                foreach (Known k in item) // in the order they are wanted
                {
                    double taken = Math.Min(held, k.LQORD);
                    held -= taken;
                    if (k.LQORD - taken > 1e-9)
                        unallocated.Add(new(k.ITEMNUM, k.Warehouse, k.LORD, k.LLINE, k.Requested,
                            Math.Max(1, (WeeklyDemand.MondayOf(k.Requested).DayNumber - week.DayNumber) / 7), k.LQORD - taken));
                }
            }
        }
        IQueryable<Added> added = unallocated.GroupBy(u => (u.ITEMNUM, u.Warehouse, u.Step))
            .Select(g => new Added(g.Key.ITEMNUM, g.Key.Warehouse, g.Key.Step, g.Sum(u => u.Quantity))).ToList().AsPolarsQueryable();
        IQueryable<ForecastWeek> planned =
            from f in net
            join a in added on new { f.ITEMNUM, f.Warehouse, f.Step } equals new { a.ITEMNUM, a.Warehouse, a.Step } into more
            from a in more.DefaultIfEmpty()
            select new ForecastWeek(f.ITEMNUM, f.Warehouse, f.ForecastModel, f.Step, a == null ? f.Quantity : (f.Quantity ?? 0) + a.Quantity);

        return new(net, consumptions, gross.Where(g => g.Value > 0).Select(g => (g.Key.Item1, g.Key.Item2)).ToHashSet(), unallocated, planned);
    }

    /// <summary>
    /// The known orders the stock's allocation does not hold (<see cref="PlanExceptions.Unallocated"/>, an item, needed when
    /// the first is wanted, short their quantity), each line a cause (<see cref="PlanExceptions.OrderNotAllocated"/>):
    /// planned as demand all the same, but to be checked in the ERP, an order placed to hold stock and forgotten among them.
    /// </summary>
    public static (List<PlanException> Symptoms, List<ExceptionCause> Causes) UnallocatedExceptions(NetForecast net)
    {
        static string Id(UnallocatedOrder u) => u.ITEMNUM + "|" + u.Warehouse + "|" + PlanExceptions.Unallocated;
        List<PlanException> symptoms =
        [
            .. net.Unallocated.GroupBy(Id).Select(g => new PlanException(
                g.Key, g.First().ITEMNUM, g.First().Warehouse, g.Min(u => u.Requested), Math.Round(g.Sum(u => u.Quantity), 6), PlanExceptions.Unallocated)),
        ];
        List<ExceptionCause> causes =
        [
            .. net.Unallocated.Select(u => new ExceptionCause(
                Id(u), PlanExceptions.OrderNotAllocated, u.Requested, u.ITEMNUM, u.Warehouse, PlanExceptions.OrderLineObject, u.LORD + "|" + u.LLINE, null,
                FormattableString.Invariant($"{u.Quantity:0.##} not allocated, requested for {u.Requested:yyyy-MM-dd}; planned as demand"))),
        ];
        return (symptoms, causes);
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
                FormattableString.Invariant($"{c.Quantity:0.##} above the forecast of the consumption window, requested for {c.Requested:yyyy-MM-dd}"))),
        ];
        return (symptoms, causes);
    }
}
