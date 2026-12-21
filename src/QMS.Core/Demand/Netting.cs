using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>
/// A week's demand netted against the plan before (<see cref="Netting"/>): its known orders and net forecast (the
/// forecast less what the orders consumed), told apart by what the plan before committed to the week
/// (<paramref name="PreviousRtf"/>). The three classes of orders add up to <paramref name="Orders"/>, the two of forecast
/// to <paramref name="NetForecast"/>.
/// </summary>
public sealed record NettedWeek(
    string ITEMNUM, string Warehouse, DateOnly WeekStart, int Step, double Forecast, double Orders, double NetForecast, double PreviousRtf,
    double ComOrder, double NewOrder, double UnfOrder, double ComFcst, double NewFcst);

/// <summary>What the plan before committed to an item's week (RETURN_TO_FORECAST).</summary>
public sealed record Commitment(string ITEMNUM, string Warehouse, DateOnly WeekStart, double Rtf);

/// <summary>
/// The part of a demand in one class: an order line or a forecast week, as pegging names it (<see cref="Peg.DemandKind"/>,
/// <see cref="Peg.DemandRef"/>), of the forecast week <paramref name="Step"/>.
/// </summary>
public sealed record NettedDemand(string ITEMNUM, string Warehouse, string DemandKind, string DemandRef, int Step, string DemandClass, double Quantity);

/// <summary>The order supply serves the classes of demand in, where it is short.</summary>
public sealed record NettingParams
{
    /// <summary>
    /// Every class once, the first served first. By default what was committed before, then the customers' orders, foreseen
    /// or not, and the new forecast last: in spare parts an order in hand does not wait for one that may come. Where
    /// stable plans matter more, the unforeseen orders go last.
    /// </summary>
    public IReadOnlyList<string> Priority { get; init; } = [Netting.ComOrder, Netting.ComFcst, Netting.NewOrder, Netting.UnfOrder, Netting.NewFcst];

    /// <summary>The Demand Priority module's keys, of which the netting class is one (<see cref="DemandPriorityParams"/>).</summary>
    public DemandPriorityParams Demand { get; init; } = new();
}

/// <summary>
/// Netting, its second step: the demand left by forecast consumption (<see cref="ForecastConsumption"/>, the first) told
/// apart by what the plan before committed (its <see cref="ReturnToForecast"/>), in five classes, which pegging serves by
/// priority: what was promised is kept first, so that plans are stable.
/// </summary>
/// <remarks>
/// <para>
/// In one week, of orders O, forecast F and commitment R: <see cref="ComOrder"/> min(O, R); <see cref="NewOrder"/> the
/// orders beyond it within the forecast, min(O, max(F, R)) - min(O, R); <see cref="UnfOrder"/> those beyond both;
/// <see cref="ComFcst"/> the forecast left within the commitment left, <see cref="NewFcst"/> the rest. A commitment above
/// both is nothing: the demand is gone.
/// </para>
/// <para>
/// Orders consume the forecast of weeks before their own, so does the commitment follow: a line takes the commitment of
/// its own week, then that of each other week it consumed forecast of, as much as it consumed there. One wanted in what is
/// left of the as-of's week takes that week's commitment first, less the orders wanted in it by the as-of, which had it
/// before. Weeks are matched by date: the week 2 of the plan before is the week 1 of the next.
/// </para>
/// <para>
/// Like the consumption, a greedy of one line after another: C# over the known orders. It counts in whole millionths
/// (<see cref="Millionths"/>), as plans are stored: a commitment rounded and a forecast not would leave a class of 1e-8,
/// which pegging, its ends to the millionth, cannot tell from its neighbour.
/// </para>
/// </remarks>
public static class Netting
{
    public const string Name = "DEMAND_NETTING";

    public static readonly string[] Key = ["ITEMNUM", "Warehouse", "WeekStart"];

    /// <summary>The classes: orders committed before, new within the forecast, unforecast; forecast committed before, new.</summary>
    public const string ComOrder = "COM_ORDER", NewOrder = "NEW_ORDER", UnfOrder = "UNF_ORDER", ComFcst = "COM_FCST", NewFcst = "NEW_FCST";


    /// <summary>Every class.</summary>
    public static readonly IReadOnlyList<string> Classes = [ComOrder, NewOrder, UnfOrder, ComFcst, NewFcst];

    /// <summary>A quantity in whole millionths, what plans are kept to.</summary>
    internal static long Millionths(double quantity) => (long)Math.Round(quantity * 1e6);

    /// <summary>The demand by class, and by week.</summary>
    public sealed record Result(IReadOnlyList<NettedDemand> Demand, IReadOnlyList<NettedWeek> Weeks);

    /// <param name="previous">The return to forecast of the plan before; none at the first.</param>
    /// <param name="orders">Every customer order line, of which those wanted in the as-of's week by the as-of have had their commitment.</param>
    /// <param name="lines">The demand history, which says where a replaced item's commitment went.</param>
    public static Result Of(
        NetForecast net, IQueryable<Commitment> previous, IQueryable<OrderLine> orders, IQueryable<DemandLine> lines, IQueryable<Replacement> replacements,
        DateOnly asOf, int horizon)
    {
        DateOnly monday = WeeklyDemand.MondayOf(asOf);
        IQueryable<Succession> successors = WeeklyDemand.Successors(lines, replacements, asOf);

        Dictionary<(string, string, int), long> committed = (
                from c in previous
                where c.WeekStart >= monday && c.Rtf > 0
                join s in successors on new { c.ITEMNUM, c.Warehouse } equals new { ITEMNUM = s.ITEMNUM_PARENT, s.Warehouse } into found
                from s in found.DefaultIfEmpty()
                group c.Rtf by new { ITEMNUM = s == null ? c.ITEMNUM : s.Successor, c.Warehouse, c.WeekStart } into g
                select new Commitment(g.Key.ITEMNUM, g.Key.Warehouse, g.Key.WeekStart, g.Sum())).ToList()
            .ToDictionary(c => (c.ITEMNUM, c.Warehouse, (c.WeekStart.DayNumber - monday.DayNumber) / 7), c => Millionths(c.Rtf));
        Dictionary<(string, string, int), long> left = new(committed);
        // The as-of's week: the orders wanted in it by now had its commitment first.
        if (committed.Keys.Any(k => k.Item3 == 0))
            foreach (Commitment had in (
                from o in orders
                where o.Ordered <= asOf && o.Requested >= monday && o.Requested <= asOf && o.LQORD > 0
                join s in successors on new { o.ITEMNUM, o.Warehouse } equals new { ITEMNUM = s.ITEMNUM_PARENT, s.Warehouse } into found
                from s in found.DefaultIfEmpty()
                group o.LQORD by new { ITEMNUM = s == null ? o.ITEMNUM : s.Successor, o.Warehouse } into g
                select new Commitment(g.Key.ITEMNUM, g.Key.Warehouse, monday, g.Sum())).ToList())
                Take(left, (had.ITEMNUM, had.Warehouse, 0), Millionths(had.Rtf));

        List<NettedDemand> demand = [];
        void Add(string item, string warehouse, string kind, string reference, int step, string name, long millionths)
        {
            if (millionths > 0) demand.Add(new(item, warehouse, kind, reference, step, name, millionths / 1e6));
        }

        // The lines in the order they consumed the forecast: by the day wanted.
        foreach (var line in net.Consumptions.GroupBy(c => (c.ITEMNUM, c.Warehouse, c.LORD, c.LLINE, c.Requested, c.OrderStep)))
        {
            var (item, warehouse, order, number, requested, step) = line.Key;
            long quantity = Millionths(line.Sum(c => c.Quantity)), forecast = Millionths(line.Where(c => c.ForecastStep != null).Sum(c => c.Quantity)), kept = 0;
            if (requested < monday.AddDays(7)) kept += Take(left, (item, warehouse, 0), quantity);
            kept += Take(left, (item, warehouse, step), quantity - kept);
            foreach (Consumption c in line.Where(c => c.ForecastStep is int b && b != step))
                kept += Take(left, (item, warehouse, c.ForecastStep!.Value), Math.Min(Millionths(c.Quantity), quantity - kept));
            long within = Math.Max(forecast - kept, 0);
            string reference = order + "|" + number;
            Add(item, warehouse, Pegging.Order, reference, step, ComOrder, kept);
            Add(item, warehouse, Pegging.Order, reference, step, NewOrder, within);
            Add(item, warehouse, Pegging.Order, reference, step, UnfOrder, quantity - kept - within);
        }
        List<ForecastWeek> weeks = [.. net.Weeks.Where(w => w.Quantity > 0 && w.Step <= horizon).ToList()];
        foreach (ForecastWeek w in weeks)
        {
            long quantity = Millionths(w.Quantity!.Value), kept = Take(left, (w.ITEMNUM, w.Warehouse, w.Step), quantity);
            string reference = Pegging.WeekRef(w.Step);
            Add(w.ITEMNUM, w.Warehouse, Pegging.Forecast, reference, w.Step, ComFcst, kept);
            Add(w.ITEMNUM, w.Warehouse, Pegging.Forecast, reference, w.Step, NewFcst, quantity - kept);
        }

        ILookup<(string, string, int), NettedDemand> byWeek = demand.ToLookup(d => (d.ITEMNUM, d.Warehouse, d.Step));
        Dictionary<(string, string, int), double> consumed = net.Consumptions.Where(c => c.ForecastStep != null)
            .GroupBy(c => (c.ITEMNUM, c.Warehouse, c.ForecastStep!.Value)).ToDictionary(g => g.Key, g => g.Sum(c => c.Quantity));
        List<NettedWeek> table =
        [
            .. byWeek.Select(g => g.Key).Union(consumed.Keys).Union(committed.Keys)
                .Where(k => k.Item3 >= 1 && k.Item3 <= horizon)
                .OrderBy(k => k.Item1, StringComparer.Ordinal).ThenBy(k => k.Item2, StringComparer.Ordinal).ThenBy(k => k.Item3)
                .Select(k =>
                {
                    double Of(string name) => Math.Round(byWeek[k].Where(d => d.DemandClass == name).Sum(d => d.Quantity), 6);
                    double netted = byWeek[k].Where(d => d.DemandKind == Pegging.Forecast).Sum(d => d.Quantity);
                    return new NettedWeek(
                        k.Item1, k.Item2, monday.AddDays(7 * k.Item3), k.Item3, Math.Round(netted + consumed.GetValueOrDefault(k), 6),
                        Math.Round(byWeek[k].Where(d => d.DemandKind == Pegging.Order).Sum(d => d.Quantity), 6), Math.Round(netted, 6),
                        committed.GetValueOrDefault(k) / 1e6, Of(ComOrder), Of(NewOrder), Of(UnfOrder), Of(ComFcst), Of(NewFcst));
                }),
        ];
        return new(demand, table);
    }

    /// <summary>Takes up to <paramref name="wanted"/> of what is left there.</summary>
    private static long Take(Dictionary<(string, string, int), long> left, (string, string, int) at, long wanted)
    {
        long taken = Math.Min(left.GetValueOrDefault(at), Math.Max(wanted, 0));
        if (taken > 0) left[at] -= taken;
        return taken;
    }
}
