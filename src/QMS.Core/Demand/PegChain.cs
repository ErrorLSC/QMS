using QMS.Core.Network;

namespace QMS.Core.Demand;

/// <summary>
/// A link of PEGGING_CHAIN: <paramref name="Quantity"/> of a demand at warehouse <paramref name="Warehouse"/> (as in
/// <see cref="Peg"/>) met by a transfer from <paramref name="FromWarehouse"/>, <paramref name="Transfer"/> (its reference
/// there: "3|P1|2" a transfer order placed, "3|W00" one planned to leave now), and so by what meets that transfer there
/// (<paramref name="SupplyKind"/> <paramref name="SupplyRef"/>, there on <paramref name="AvailableDate"/>, bought from
/// <paramref name="VendorCode"/>): a PO line, stock on hand, a planned order; empty where nothing does. <paramref name="Arrives"/>:
/// when it is at the warehouse that needs it, the later of the transfer's own arrival there and of what the source has and the
/// truck leaving, its lane's days after; null where it does not come (held, or nothing meets it). <paramref name="DaysLate"/>
/// after the day needed (0 in time); null for safety stock and an excess, and where it does not come.
/// </summary>
public sealed record PegLink(
    string ITEMNUM, string Warehouse, string DemandKind, string DemandRef, DateOnly? NeedDate, string Transfer, string FromWarehouse,
    string SupplyKind, string SupplyRef, string VendorCode, DateOnly? AvailableDate, double Quantity, DateOnly? Arrives = null, long? DaysLate = null)
{
    /// <summary>While linking: when the transfer itself is at the warehouse that needs it, as its peg there has it. Not a column.</summary>
    [System.Text.Json.Serialization.JsonIgnore]
    internal DateOnly? ThereAvailable { get; init; }
}

/// <summary>
/// The pegging across the warehouses: what a warehouse's demand is met by where a transfer meets it, the supply at the
/// warehouse that sends it. PO line, transfer, demand: a chain of pegs, each warehouse pegged as before.
/// </summary>
/// <remarks>
/// <para>
/// A transfer has two ends in PEGGING: at the warehouse it goes to a supply (a transfer order placed is a PO line there,
/// from the source's internal vendor; one to place now a planned order), pegged to its demand; at the source a demand
/// (<see cref="Pegging.Transfer"/>), pegged to its supply. The chain lays both ends of one transfer end to end, the demand
/// it meets in the order it is needed and the supply in the order it is there, and cuts them where either ends.
/// </para>
/// <para>
/// A transfer planned to leave now is one order at the warehouse it goes to, of all the weeks due that leave now
/// (<see cref="Transfers"/>): its demand at the source is those weeks', in their order. Transfers planned later have no
/// supply at the warehouse they go to yet (a later run orders them), so they are no chain.
/// </para>
/// <para>C#: two ordered lists of each transfer walked side by side, a sequence; a few hundred transfers.</para>
/// </remarks>
public static class PegChain
{
    public const string Name = "PEGGING_CHAIN";

    public static readonly string[] Key = ["ITEMNUM", "Warehouse", "DemandKind", "DemandRef", "Transfer", "SupplyKind", "SupplyRef"];

    /// <summary>The chains of <paramref name="pegs"/> through the transfer orders placed and the transfers planned to leave now.</summary>
    /// <param name="leads">The days each item takes to the warehouse it is sent to (its route's lead time there); none: 0.</param>
    public static List<PegLink> Of(
        IReadOnlyList<Peg> pegs, IReadOnlyList<OpenTransfer> placed, IReadOnlyList<PlannedTransfer> planned, IReadOnlyList<SupplyLane> network,
        IReadOnlyDictionary<(string, string), long?>? leads = null, DateOnly? asOf = null)
    {
        long Lead(string item, string to) => leads?.GetValueOrDefault((item, to)) ?? 0;
        ILookup<(string, string, string), Peg> received = pegs.Where(p => p.SupplyKind != "").ToLookup(p => (p.ITEMNUM, p.Warehouse, p.SupplyRef));
        ILookup<(string, string, string), Peg> sent = pegs.Where(p => p.DemandKind == Pegging.Transfer).ToLookup(p => (p.ITEMNUM, p.Warehouse, p.DemandRef));
        List<PegLink> links = [];

        foreach (OpenTransfer o in placed)
        {
            IEnumerable<Peg> there = received[(o.ITEMNUM, o.ToWarehouse, o.PONUM + "|" + o.POLINE)].Where(p => p.SupplyKind == Pegging.PoLine);
            string transfer = Pegging.PlacedRef(o.ToWarehouse, o.PONUM, o.POLINE);
            // Held: it leaves on no truck, and so does not come.
            DateOnly? leaves = o.State == Transfers.Held ? null : Later(o.ShipWeekStart, asOf);
            links.AddRange(Dated(Linked(there, sent[(o.ITEMNUM, o.FromWarehouse, transfer)], transfer, o.FromWarehouse), leaves, Lead(o.ITEMNUM, o.ToWarehouse), o.State == Transfers.Held));
        }
        foreach (var now in planned.Where(t => t.ShipWeek == 0).GroupBy(t => (t.ITEMNUM, t.FromWarehouse, t.ToWarehouse)))
        {
            (string item, string from, string to) = now.Key;
            if (network.FirstOrDefault(l => l.FromWarehouse == from && l.ToWarehouse == to) is not SupplyLane lane) continue;
            IEnumerable<Peg> there = received[(item, to, lane.VendorCode + "|" + lane.TransportMode)].Where(p => p.SupplyKind == Pegging.Planned);
            // The weeks due that leave now, earliest first: one order at the end it goes to.
            List<(string Ref, Peg Peg)> source = [.. now.OrderBy(t => t.DueWeek).SelectMany(t => sent[(item, from, to + "|" + Pegging.WeekRef((int)t.DueWeek))].Select(p => (p.DemandRef, p)))];
            links.AddRange(Dated(Linked(there, source, from), Later(now.Min(t => t.ShipWeekStart), asOf), Lead(item, to), false));
        }
        return [.. links.OrderBy(l => l.ITEMNUM, StringComparer.Ordinal).ThenBy(l => l.Warehouse, StringComparer.Ordinal).ThenBy(l => l.NeedDate).ThenBy(l => l.DemandKind, StringComparer.Ordinal)
            .ThenBy(l => l.DemandRef, StringComparer.Ordinal).ThenBy(l => l.Transfer, StringComparer.Ordinal).ThenBy(l => l.AvailableDate).ThenBy(l => l.SupplyRef, StringComparer.Ordinal)];
    }

    private static DateOnly? Later(DateOnly? a, DateOnly? b) => a is DateOnly x && b is DateOnly y ? (x > y ? x : y) : a ?? b;

    /// <summary>The links with when what meets them arrives: not before the transfer's own arrival (its peg's), nor before what the source has leaves, the lane's days after.</summary>
    private static IEnumerable<PegLink> Dated(IEnumerable<PegLink> links, DateOnly? leaves, long lead, bool held) => links.Select(l =>
    {
        DateOnly? arrives = held || l.SupplyKind == "" || leaves == null ? null : Later(l.ThereAvailable, Later(l.AvailableDate, leaves)!.Value.AddDays((int)lead));
        bool dated = l.DemandKind is not (Pegging.Safety or "") && l.NeedDate != null;
        return l with { Arrives = arrives, DaysLate = dated && arrives is DateOnly a ? Math.Max(0, a.DayNumber - l.NeedDate!.Value.DayNumber) : null, ThereAvailable = null };
    });

    private static IEnumerable<PegLink> Linked(IEnumerable<Peg> there, IEnumerable<Peg> source, string transfer, string from) =>
        Linked(there, [.. source.Select(p => (transfer, p))], from);

    /// <summary>The demand met at the end a transfer goes to, laid against what meets it at the source, both in their order; what one has beyond the other is met by nothing, or meets nothing.</summary>
    private static IEnumerable<PegLink> Linked(IEnumerable<Peg> there, List<(string Ref, Peg Peg)> source, string from)
    {
        List<Peg> demand = [.. there.OrderBy(p => p.NeedDate ?? DateOnly.MaxValue).ThenBy(p => p.DemandKind == Pegging.Safety).ThenBy(p => p.DemandRef, StringComparer.Ordinal)];
        List<(string Ref, Peg Peg)> supply = [.. source.Where(s => s.Peg.SupplyKind != "").OrderBy(s => s.Peg.NeedDate).ThenBy(s => s.Peg.AvailableDate).ThenBy(s => s.Peg.SupplyRef, StringComparer.Ordinal)];
        Dictionary<(Peg, string, string, string), PegLink> links = [];
        void Add(Peg d, string transfer, Peg? s, double quantity)
        {
            (Peg, string, string, string) key = (d, transfer, s?.SupplyKind ?? "", s?.SupplyRef ?? "");
            links[key] = links.TryGetValue(key, out PegLink? had) ? had with { Quantity = had.Quantity + quantity }
                : new(d.ITEMNUM, d.Warehouse, d.DemandKind, d.DemandRef, d.NeedDate, transfer, from, s?.SupplyKind ?? "", s?.SupplyRef ?? "", s?.VendorCode ?? "", s?.AvailableDate, quantity)
                    { ThereAvailable = d.AvailableDate };
        }
        int i = 0, j = 0;
        double left = demand.Count > 0 ? demand[0].Quantity : 0, right = supply.Count > 0 ? supply[0].Peg.Quantity : 0;
        string last = supply.Count > 0 ? supply[0].Ref : source.FirstOrDefault().Ref ?? "";
        while (i < demand.Count)
        {
            if (j >= supply.Count) { Add(demand[i], last, null, left); if (++i < demand.Count) left = demand[i].Quantity; continue; }
            double take = Math.Min(left, right);
            last = supply[j].Ref;
            if (take > 1e-9) Add(demand[i], supply[j].Ref, supply[j].Peg, take);
            left -= take;
            right -= take;
            if (left <= 1e-9 && ++i < demand.Count) left = demand[i].Quantity;
            if (right <= 1e-9 && ++j < supply.Count) right = supply[j].Peg.Quantity;
        }
        return links.Values.Select(l => l with { Quantity = Math.Round(l.Quantity, 6) }).Where(l => l.Quantity > 0);
    }

    /// <summary>
    /// The known orders a transfer brings late though they looked in time where they are needed (<see cref="PlanExceptions.OrderLate"/>,
    /// as <see cref="Pegging.Exceptions"/> has the others), each caused at the warehouse that sends it: what meets the transfer
    /// there comes too late for it (<see cref="PlanExceptions.SupplyLate"/>), or nothing does (<see cref="PlanExceptions.NoSupply"/>).
    /// </summary>
    /// <param name="late">The exceptions already found of the orders, by id: those are not found again.</param>
    public static (List<PlanException> Symptoms, List<ExceptionCause> Causes) Exceptions(IReadOnlyList<PegLink> links, IReadOnlySet<string> late)
    {
        static string Id(PegLink l) => l.ITEMNUM + "|" + l.Warehouse + "|" + PlanExceptions.OrderLate + "|" + l.DemandRef;
        List<PegLink> behind = [.. links.Where(l => l.DemandKind == Pegging.Order && (l.DaysLate > 0 || l.Arrives == null)).Where(l => !late.Contains(Id(l)))];
        List<PlanException> symptoms =
        [
            .. behind.GroupBy(Id).Select(g => new PlanException(g.Key, g.First().ITEMNUM, g.First().Warehouse, g.First().NeedDate!.Value, Math.Round(g.Sum(l => l.Quantity), 6), PlanExceptions.OrderLate)),
        ];
        // One cause of a symptom for each thing that holds it: links of one order through the same supply are summed.
        List<PegLink> summed =
        [
            .. behind.GroupBy(l => (Id(l), l.SupplyKind, l.SupplyKind == Pegging.OnHandSupply || l.SupplyKind == "" ? l.Transfer : l.SupplyRef))
                .Select(g => g.OrderByDescending(l => l.DaysLate ?? long.MaxValue).First() with { Quantity = Math.Round(g.Sum(l => l.Quantity), 6) }),
        ];
        List<ExceptionCause> causes =
        [
            .. summed.Select(l => l.SupplyKind == ""
                ? new ExceptionCause(Id(l), PlanExceptions.NoSupply, l.NeedDate!.Value, l.ITEMNUM, l.FromWarehouse, PlanExceptions.Transfer, l.Transfer, null,
                    FormattableString.Invariant($"{l.Quantity:0.##} without supply at warehouse {l.FromWarehouse}, which sends it"))
                : new ExceptionCause(Id(l), PlanExceptions.SupplyLate, l.AvailableDate ?? l.NeedDate!.Value, l.ITEMNUM, l.SupplyKind == Pegging.OnHandSupply ? l.FromWarehouse : l.VendorCode,
                    l.SupplyKind == Pegging.PoLine ? PlanExceptions.PoLine : l.SupplyKind == Pegging.Planned ? PlanExceptions.PlannedOrder : PlanExceptions.Transfer,
                    l.SupplyKind == Pegging.OnHandSupply ? l.Transfer : l.SupplyRef, null,
                    l.Arrives is DateOnly a
                        ? FormattableString.Invariant($"{l.Quantity:0.##} available at warehouse {l.FromWarehouse} on {l.AvailableDate:yyyy-MM-dd}, so here on {a:yyyy-MM-dd}, {l.DaysLate} days after the required date")
                        : FormattableString.Invariant($"{l.Quantity:0.##} held at warehouse {l.FromWarehouse}: on no truck"))),
        ];
        return (symptoms, causes);
    }
}
