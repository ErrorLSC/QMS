using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>
/// The return to forecast of an item in a warehouse for the forecast week from <paramref name="WeekStart"/> (week
/// <paramref name="Step"/> of the horizon): what supply commits to the week's demand. The demand is the week's known
/// orders and its net forecast (<paramref name="Demand"/> = <paramref name="Orders"/> + <paramref name="NetForecast"/>;
/// <paramref name="Forecast"/> is the week's forecast before the orders consumed it). Of it, met in time by stock on hand
/// (<paramref name="OnHand"/>), an open PO line (<paramref name="PoLine"/>) or a planned order (<paramref name="Planned"/>);
/// needed beyond the item's lead time and not met in time yet, so bought in time by a later order (<paramref name="Future"/>);
/// met late (<paramref name="Late"/>, the last of it there on <paramref name="LateUntil"/>), or not at all
/// (<paramref name="Short"/>), within the lead time. <paramref name="Rtf"/> is what is committed (in time and future),
/// <paramref name="Gap"/> the rest (late and short), <paramref name="GapValue"/> that at the item's cost (IIM.ISCST).
/// </summary>
public sealed record RtfWeek(
    string ITEMNUM, string Warehouse, DateOnly WeekStart, int Step, double Forecast, double Orders, double NetForecast, double Demand,
    double OnHand, double PoLine, double Planned, double Future, double Late, DateOnly? LateUntil, double Short, double Rtf, double Gap, double GapValue);

/// <summary>
/// How the return to forecast counts supply: with <see cref="Planned"/> (the default), the orders MRP plans now and those a
/// later run will place in time, as MRP will place them; without, only the supply that is there or bought (on hand and
/// the open PO lines), pegged again without the planned orders.
/// </summary>
public sealed record RtfParams(bool Planned = true);

/// <summary>
/// Return to forecast (RTF): the supply committed to the forecast, week by week, as the constrained plan can deliver it; the
/// sales side sees what to promise, and the next plan's netting tells the demand committed before from the new.
/// </summary>
/// <remarks>
/// <para>
/// Read off the pegs (<see cref="Pegging"/>): a week's demand is its known order lines (by the Monday of the day wanted;
/// one wanted in what is left of the as-of's week counts in the first week, as it consumes it) and its net forecast; the
/// allocated block and the safety stock are not the customers' demand and are not returned. A peg in time (supply there
/// by the day the demand is needed: the order's day wanted, the forecast week's Monday) is committed.
/// </para>
/// <para>
/// The constraints are those the plan has: lead times and sources. MRP orders only what is needed now, so the demand
/// needed after today + the item's planned lead time (<see cref="SmartMrp.PlannedLeads"/>) and not met in time is bought
/// in time by a later order: committed, as <see cref="RtfWeek.Future"/>. An item with no route to take has no lead time:
/// nothing of it is committed by a later order. Within the lead time, what comes late or not at all is the gap.
/// </para>
/// </remarks>
public static class ReturnToForecast
{
    public const string Name = "RETURN_TO_FORECAST";

    public static readonly string[] Key = ["ITEMNUM", "Warehouse", "WeekStart"];

    /// <summary>A share of a week, from the pegs or the forecast: the columns of <see cref="RtfWeek"/> that add up.</summary>
    private sealed record Part(
        string ITEMNUM, string Warehouse, int Step, double Forecast, double Orders, double NetForecast, double OnHand, double PoLine, double Planned,
        double Future, double Late, DateOnly? LateDate, double Short);

    private sealed record Summed(
        string ITEMNUM, string Warehouse, int Step, double Forecast, double Orders, double NetForecast, double OnHand, double PoLine, double Planned,
        double Future, double Late, DateOnly? LateUntil, double Short);

    /// <summary>
    /// The return to forecast of the weeks 1 to <paramref name="horizon"/> after the as-of's; see <see cref="ReturnToForecast"/>.
    /// </summary>
    /// <param name="pegs">The plan's pegs, short ones with them (a frame's rows: they are read twice).</param>
    /// <param name="net">The forecast consumed by the known orders: the forecast of each week is the net and what was consumed.</param>
    /// <param name="leads">The lead time each item is planned by; none (empty) to commit nothing to later orders.</param>
    /// <param name="costs">The items' costs, which value the gap.</param>
    public static IQueryable<RtfWeek> Of(
        IQueryable<Peg> pegs, NetForecast net, IQueryable<ItemLead> leads, IQueryable<ItemCost> costs, DateOnly asOf, int horizon)
    {
        DateOnly monday = WeeklyDemand.MondayOf(asOf);
        int week = monday.DayNumber;

        IQueryable<Part> pegged =
            from p in pegs
            where (p.DemandKind == Pegging.Order || p.DemandKind == Pegging.Forecast) && p.NeedDate != null
            join l in leads on new { p.ITEMNUM, p.Warehouse } equals new { l.ITEMNUM, l.Warehouse } into led
            from l in led.DefaultIfEmpty()
            let step = Math.Max(1, (p.NeedDate!.Value.DayNumber - week) / 7)
            let inTime = p.SupplyKind != "" && p.DaysLate == 0
            let later = !inTime && l != null && l.LeadDays != null && p.NeedDate!.Value > asOf.AddDays((int)l.LeadDays!.Value)
            let late = !inTime && !later && p.SupplyKind != ""
            select new Part(
                p.ITEMNUM, p.Warehouse, step, 0,
                p.DemandKind == Pegging.Order ? p.Quantity : 0, p.DemandKind == Pegging.Forecast ? p.Quantity : 0,
                inTime && p.SupplyKind == Pegging.OnHandSupply ? p.Quantity : 0, inTime && p.SupplyKind == Pegging.PoLine ? p.Quantity : 0,
                inTime && p.SupplyKind == Pegging.Planned ? p.Quantity : 0, later ? p.Quantity : 0, late ? p.Quantity : 0,
                late ? p.AvailableDate : null, !inTime && !later && p.SupplyKind == "" ? p.Quantity : 0);

        // The forecast before consumption: what is left of each week and what the orders took of it.
        IQueryable<Part> forecast =
            net.Weeks.Where(w => w.Quantity > 0).Select(w => new Part(w.ITEMNUM, w.Warehouse, w.Step, w.Quantity!.Value, 0, 0, 0, 0, 0, 0, 0, null, 0))
            .Concat(
                from c in net.Consumptions.Where(c => c.ForecastStep != null).AsPolarsQueryable()
                select new Part(c.ITEMNUM, c.Warehouse, c.ForecastStep!.Value, c.Quantity, 0, 0, 0, 0, 0, 0, 0, null, 0));

        IQueryable<Summed> weeks =
            from x in pegged.Concat(forecast)
            where x.Step <= horizon
            group x by new { x.ITEMNUM, x.Warehouse, x.Step } into g
            select new Summed(
                g.Key.ITEMNUM, g.Key.Warehouse, g.Key.Step, g.Sum(x => x.Forecast), g.Sum(x => x.Orders), g.Sum(x => x.NetForecast), g.Sum(x => x.OnHand),
                g.Sum(x => x.PoLine), g.Sum(x => x.Planned), g.Sum(x => x.Future), g.Sum(x => x.Late), g.Max(x => x.LateDate), g.Sum(x => x.Short));

        return
            from w in weeks
            join c in costs on w.ITEMNUM equals c.ITEMNUM into priced
            from c in priced.DefaultIfEmpty()
            let rtf = w.OnHand + w.PoLine + w.Planned + w.Future
            let gap = w.Late + w.Short
            orderby w.ITEMNUM, w.Warehouse, w.Step
            // To the millionth, as the pegs.
            select new RtfWeek(
                w.ITEMNUM, w.Warehouse, monday.AddDays(7 * w.Step), w.Step, Math.Round(w.Forecast * 1e6) / 1e6, Math.Round(w.Orders * 1e6) / 1e6,
                Math.Round(w.NetForecast * 1e6) / 1e6, Math.Round((w.Orders + w.NetForecast) * 1e6) / 1e6, Math.Round(w.OnHand * 1e6) / 1e6,
                Math.Round(w.PoLine * 1e6) / 1e6, Math.Round(w.Planned * 1e6) / 1e6, Math.Round(w.Future * 1e6) / 1e6, Math.Round(w.Late * 1e6) / 1e6,
                w.LateUntil, Math.Round(w.Short * 1e6) / 1e6, Math.Round(rtf * 1e6) / 1e6, Math.Round(gap * 1e6) / 1e6,
                Math.Round(gap * (c == null ? 0 : c.ISCST ?? 0) * 1e6) / 1e6);
    }

    /// <summary>
    /// The return to forecast of the supply there or bought only (<see cref="RtfParams.Planned"/> false): on hand and the
    /// open PO lines, pegged again without the planned orders (supply goes by date, so the pegs of the plan less its
    /// planned orders would not do: a PO line moves up to the demand a planned order met before it), nothing left to
    /// later orders. The arguments are <see cref="Pegging.ByPriority"/>'s and <see cref="Of"/>'s.
    /// </summary>
    public static DataFrame Firm(
        NetForecast net, IQueryable<ItemSafety> safeties, IQueryable<OnHand> stock, IQueryable<Eta.EtaRow> etas, IQueryable<DemandLine> lines,
        IQueryable<Replacement> replacements, IQueryable<ItemCost> costs, DateOnly asOf, int horizon, IReadOnlyList<NettedDemand> netted,
        IReadOnlyDictionary<(string, string), long?> leads, NettingParams? netting = null, IReadOnlyList<OrderPriority>? orders = null)
    {
        using DataFrame pegs = Pegging.ByPriority(
            net, safeties, stock, etas, Array.Empty<SmartOrder>().AsPolarsQueryable(), lines, replacements, asOf, netted, leads, netting, orders);
        return Of(pegs.AsQueryable<Peg>(), net, Array.Empty<ItemLead>().AsPolarsQueryable(), costs, asOf, horizon).ToDataFrame();
    }

    /// <summary>
    /// The forecast not returned in time (<see cref="PlanExceptions.ForecastNotReturned"/>): of an item, the forecast needed
    /// within its lead time (<paramref name="leads"/>, days; all where it has none) that comes late or not at all, one
    /// exception an item, needed from its first such week. Its causes, a supply each: a PO line or planned order late
    /// (<see cref="PlanExceptions.SupplyLate"/>, a planned order's chained to its item's Late exception, where it has one),
    /// or none (<see cref="PlanExceptions.NoSupply"/>, chained to the item's Unsourced exception, where it has one). The
    /// orders' own are <see cref="PlanExceptions.OrderLate"/>.
    /// </summary>
    public static (List<PlanException> Symptoms, List<ExceptionCause> Causes) Exceptions(
        IReadOnlyList<Peg> pegs, IReadOnlySet<string> exceptionIds, IReadOnlyDictionary<(string, string), long?> leads, DateOnly asOf)
    {
        bool InLead(Peg p) => leads.GetValueOrDefault((p.ITEMNUM, p.Warehouse)) is not long days || p.NeedDate!.Value <= asOf.AddDays((int)days);
        static string Id(Peg p) => p.ITEMNUM + "|" + p.Warehouse + "|" + PlanExceptions.ForecastNotReturned;
        string? Parent(Peg p, string symptom) => exceptionIds.Contains(p.ITEMNUM + "|" + p.Warehouse + "|" + symptom) ? p.ITEMNUM + "|" + p.Warehouse + "|" + symptom : null;
        List<Peg> missed = [.. pegs.Where(p => p.DemandKind == Pegging.Forecast && p.NeedDate != null && (p.SupplyKind == "" || p.DaysLate > 0) && InLead(p))];

        List<PlanException> symptoms =
        [
            .. missed.GroupBy(Id).Select(g => new PlanException(
                g.Key, g.First().ITEMNUM, g.First().Warehouse, g.Min(p => p.NeedDate!.Value), Math.Round(g.Sum(p => p.Quantity), 6),
                PlanExceptions.ForecastNotReturned)),
        ];
        List<ExceptionCause> causes =
        [
            .. missed.GroupBy(p => (Id: Id(p), p.SupplyKind, p.SupplyRef)).Select(g =>
            {
                Peg first = g.First();
                double quantity = g.Sum(p => p.Quantity);
                string from = g.Min(p => p.DemandRef)!, to = g.Max(p => p.DemandRef)!;
                string weeks = from == to ? from : from + ".." + to;
                return first.SupplyKind == ""
                    ? new ExceptionCause(g.Key.Id, PlanExceptions.NoSupply, g.Min(p => p.NeedDate!.Value), first.ITEMNUM, first.Warehouse, "", "",
                        Parent(first, PlanExceptions.Unsourced), FormattableString.Invariant($"{quantity:0.##} of the forecast {weeks} without planned supply"))
                    : new ExceptionCause(g.Key.Id, PlanExceptions.SupplyLate, first.AvailableDate!.Value, first.ITEMNUM, first.VendorCode,
                        first.SupplyKind == Pegging.PoLine ? PlanExceptions.PoLine : PlanExceptions.PlannedOrder, first.SupplyRef,
                        first.SupplyKind == Pegging.Planned ? Parent(first, PlanExceptions.Late) : null,
                        FormattableString.Invariant($"{quantity:0.##} of the forecast {weeks} available from {first.AvailableDate:yyyy-MM-dd}, up to {g.Max(p => p.DaysLate)} days after the required date"));
            }),
        ];
        return (symptoms, causes);
    }
}
