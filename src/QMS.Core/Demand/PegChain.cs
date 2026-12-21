using QMS.Core.Network;

namespace QMS.Core.Demand;

/// <summary>
/// A link of PEGGING_CHAIN: <paramref name="Quantity"/> of a demand at warehouse <paramref name="Warehouse"/> (as in
/// <see cref="Peg"/>) met by a transfer from <paramref name="FromWarehouse"/>, <paramref name="Transfer"/> (its reference
/// there: "3|P1|2" a transfer order placed, "3|W00" one planned to leave now), and so by what meets that transfer there
/// (<paramref name="SupplyKind"/> <paramref name="SupplyRef"/>, there on <paramref name="AvailableDate"/>, bought from
/// <paramref name="VendorCode"/>): a PO line, stock on hand, a planned order; empty where nothing does.
/// </summary>
public sealed record PegLink(
    string ITEMNUM, string Warehouse, string DemandKind, string DemandRef, DateOnly? NeedDate, string Transfer, string FromWarehouse,
    string SupplyKind, string SupplyRef, string VendorCode, DateOnly? AvailableDate, double Quantity);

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
    public static List<PegLink> Of(IReadOnlyList<Peg> pegs, IReadOnlyList<OpenTransfer> placed, IReadOnlyList<PlannedTransfer> planned, IReadOnlyList<SupplyLane> network)
    {
        ILookup<(string, string, string), Peg> received = pegs.Where(p => p.SupplyKind != "").ToLookup(p => (p.ITEMNUM, p.Warehouse, p.SupplyRef));
        ILookup<(string, string, string), Peg> sent = pegs.Where(p => p.DemandKind == Pegging.Transfer).ToLookup(p => (p.ITEMNUM, p.Warehouse, p.DemandRef));
        List<PegLink> links = [];

        foreach (OpenTransfer o in placed)
        {
            IEnumerable<Peg> there = received[(o.ITEMNUM, o.ToWarehouse, o.PONUM + "|" + o.POLINE)].Where(p => p.SupplyKind == Pegging.PoLine);
            string transfer = Pegging.PlacedRef(o.ToWarehouse, o.PONUM, o.POLINE);
            links.AddRange(Linked(there, sent[(o.ITEMNUM, o.FromWarehouse, transfer)], transfer, o.FromWarehouse));
        }
        foreach (var now in planned.Where(t => t.ShipWeek == 0).GroupBy(t => (t.ITEMNUM, t.FromWarehouse, t.ToWarehouse)))
        {
            (string item, string from, string to) = now.Key;
            if (network.FirstOrDefault(l => l.FromWarehouse == from && l.ToWarehouse == to) is not SupplyLane lane) continue;
            IEnumerable<Peg> there = received[(item, to, lane.VendorCode + "|" + lane.TransportMode)].Where(p => p.SupplyKind == Pegging.Planned);
            // The weeks due that leave now, earliest first: one order at the end it goes to.
            List<(string Ref, Peg Peg)> source = [.. now.OrderBy(t => t.DueWeek).SelectMany(t => sent[(item, from, to + "|" + Pegging.WeekRef((int)t.DueWeek))].Select(p => (p.DemandRef, p)))];
            links.AddRange(Linked(there, source, from));
        }
        return [.. links.OrderBy(l => l.ITEMNUM, StringComparer.Ordinal).ThenBy(l => l.Warehouse, StringComparer.Ordinal).ThenBy(l => l.NeedDate).ThenBy(l => l.DemandKind, StringComparer.Ordinal)
            .ThenBy(l => l.DemandRef, StringComparer.Ordinal).ThenBy(l => l.Transfer, StringComparer.Ordinal).ThenBy(l => l.AvailableDate).ThenBy(l => l.SupplyRef, StringComparer.Ordinal)];
    }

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
                : new(d.ITEMNUM, d.Warehouse, d.DemandKind, d.DemandRef, d.NeedDate, transfer, from, s?.SupplyKind ?? "", s?.SupplyRef ?? "", s?.VendorCode ?? "", s?.AvailableDate, quantity);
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
}
