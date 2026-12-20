using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Network;
using QMS.Core.Storage;

namespace QMS.Web;

/// <summary>A node of the network: a warehouse, a vendor, or the many small vendors together (<paramref name="Vendors"/> of them).</summary>
/// <param name="Level">0 for who sells to the network, then each warehouse after the one that supplies it.</param>
public sealed record NetworkNode(string Code, string Name, int Level, int Vendors, double StockValue, int Items, int Waiting);

/// <summary>What came from a node to another by a mode in <see cref="NetworkMap.WeeksBack"/> weeks.</summary>
public sealed record NetworkFlow(string From, string To, string Mode, long Lines, double Pieces, double Litres);

/// <summary>A line to load: what it is, where it waits, and whether the warehouse that sends it has it in time.</summary>
public sealed record TransferLine(PlannedTransfer Transfer, string? Name, double Late);

/// <summary>The supply network as it was used, and what the plan sends from warehouse to warehouse.</summary>
public sealed record NetworkMap(DateOnly Day, IReadOnlyList<NetworkNode> Nodes, IReadOnlyList<NetworkFlow> Flows, IReadOnlyList<SupplyLane> Lanes, IReadOnlyList<TransferLine> Transfers, QMS.Core.Freight.FreightBook Freight)
{
    public const int WeeksBack = 13;

    /// <summary>The vendors shown by name, those that sent most; the others together.</summary>
    private const int Named = 6;

    public const string Others = "others";

    private sealed record Moved(string VendorCode, string Warehouse, string TransportMode, long Lines, double Pieces, double Litres);

    private sealed record Seller(string VendorCode, string? VendorName);

    private sealed record Held(string Warehouse, double Value, long Items);

    private sealed record Priced(string Warehouse, string ITEMNUM, double? QTYOH, double? STOCKVAL);

    private sealed record Named2(string ITEMNUM, string? IDESC);

    /// <summary>What was received of each vendor, by warehouse and mode.</summary>
    private static IQueryable<Moved> Received(IQueryable<Delivery> deliveries, IQueryable<ItemVolume> volumes, DateOnly day) =>
        from d in deliveries
        where d.ActualDeliveryDate > day.AddDays(-7 * WeeksBack) && d.ActualDeliveryDate <= day
        join v in volumes on d.ITEMNUM equals v.ITEMNUM into sized
        from v in sized.DefaultIfEmpty()
        group new { Pieces = d.ReceivedQty ?? 0, Litres = (d.ReceivedQty ?? 0) * (v == null ? 0 : v.Litres) } by new { d.VendorCode, d.Warehouse, d.TransportMode } into g
        select new Moved(g.Key.VendorCode, g.Key.Warehouse, g.Key.TransportMode, g.LongCount(), g.Sum(x => x.Pieces), g.Sum(x => x.Litres));

    public static NetworkMap Of(ITableStore store, DateOnly day, IReadOnlyDictionary<string, string> names, IQueryable<ItemVolume> volumes, IReadOnlyList<PlannedTransfer> transfers, IReadOnlyList<Peg> pegs,
        IReadOnlyList<PlanException> exceptions)
    {
        using Sources source = new(store);
        IReadOnlyList<SupplyLane> lanes = source.Network;
        // The tariffs the plan was made by, as it kept them.
        QMS.Core.Freight.FreightBook freight = QMS.Core.Freight.FreightUse.Book(source.Table(QMS.Core.Freight.FreightUse.Name).AsQueryable<QMS.Core.Freight.FreightTariffRow>().ToList());
        Dictionary<string, SupplyLane> inside = lanes.ToDictionary(l => l.VendorCode);
        List<Moved> moved = [.. Received(source.Deliveries(), volumes, day)];
        Dictionary<string, string> sellers = source.Table("VENDOR_MASTER", "VendorCode", "VendorName").AsQueryable<Seller>().Distinct().ToList().DistinctBy(v => v.VendorCode).ToDictionary(v => v.VendorCode, v => v.VendorName ?? v.VendorCode);
        List<Held> held = [.. (
            from s in source.Table("STKOH_IWI_AVAIL", "Warehouse", "ITEMNUM", "QTYOH", "STOCKVAL").AsQueryable<Priced>()
            where s.QTYOH > 0
            group s by s.Warehouse into g
            select new Held(g.Key, g.Sum(s => s.STOCKVAL ?? 0), g.LongCount()))];

        string[] large = [.. moved.Where(m => !inside.ContainsKey(m.VendorCode)).GroupBy(m => m.VendorCode).OrderByDescending(g => g.Sum(m => m.Litres)).ThenBy(g => g.Key, StringComparer.Ordinal).Take(Named).Select(g => g.Key)];
        string Node(string vendor) => inside.TryGetValue(vendor, out SupplyLane? lane) ? lane.FromWarehouse : large.Contains(vendor) ? vendor : Others;
        List<NetworkFlow> flows =
        [
            .. moved.GroupBy(m => (From: Node(m.VendorCode), m.Warehouse, m.TransportMode))
                .Select(g => new NetworkFlow(g.Key.From, g.Key.Warehouse, g.Key.TransportMode, g.Sum(m => m.Lines), g.Sum(m => m.Pieces), g.Sum(m => m.Litres)))
                .OrderBy(f => f.From, StringComparer.Ordinal).ThenBy(f => f.To, StringComparer.Ordinal).ThenBy(f => f.Mode, StringComparer.Ordinal),
        ];
        // A lane nothing came by yet is there all the same.
        flows.AddRange(lanes.Where(l => !flows.Any(f => f.From == l.FromWarehouse && f.To == l.ToWarehouse)).Select(l => new NetworkFlow(l.FromWarehouse, l.ToWarehouse, l.TransportMode, 0, 0, 0)));

        ILookup<string, string> sources = lanes.ToLookup(l => l.ToWarehouse, l => l.FromWarehouse);
        int Level(string warehouse) => sources[warehouse].Select(Level).DefaultIfEmpty(0).Max() + 1;
        ILookup<string, string> waiting = exceptions.Where(e => e.Symptom is PlanExceptions.OrderLate or PlanExceptions.TransferLate).ToLookup(e => e.Warehouse, e => e.ITEMNUM);
        int small = moved.Select(m => m.VendorCode).Distinct().Count(v => Node(v) == Others);
        List<NetworkNode> nodes =
        [
            .. large.Select(v => new NetworkNode(v, sellers.GetValueOrDefault(v, v), 0, 1, 0, 0, 0)),
            .. small == 0 ? Array.Empty<NetworkNode>() : [new NetworkNode(Others, $"{small} other vendors", 0, small, 0, 0, 0)],
            .. held.Select(h => h.Warehouse).Union(flows.Select(f => f.To)).Union(lanes.SelectMany(l => new[] { l.FromWarehouse, l.ToWarehouse })).Order(StringComparer.Ordinal)
                .Select(w => new NetworkNode(w, names.GetValueOrDefault(w, $"Warehouse {w}"), Level(w), 0, held.Find(h => h.Warehouse == w)?.Value ?? 0, (int)(held.Find(h => h.Warehouse == w)?.Items ?? 0), waiting[w].Distinct().Count())),
        ];

        string[] items = [.. transfers.Select(t => t.ITEMNUM).Distinct()];
        Dictionary<string, string?> called = source.Table("IIM", "ITEMNUM", "IDESC").AsQueryable<Named2>().Where(i => items.Contains(i.ITEMNUM)).ToList().DistinctBy(i => i.ITEMNUM).ToDictionary(i => i.ITEMNUM, i => i.IDESC);
        Dictionary<(string, string), double> late = pegs.Where(p => p.DemandKind == Pegging.Transfer && (p.SupplyKind == "" || p.DaysLate > 0)).GroupBy(p => (p.ITEMNUM, p.DemandRef)).ToDictionary(g => g.Key, g => g.Sum(p => p.Quantity));
        return new(day, nodes, flows, lanes, [.. transfers.Select(t => new TransferLine(t, called.GetValueOrDefault(t.ITEMNUM), late.GetValueOrDefault((t.ITEMNUM, $"{t.ToWarehouse}|W{t.DueWeek:D2}"))))], freight);
    }
}
