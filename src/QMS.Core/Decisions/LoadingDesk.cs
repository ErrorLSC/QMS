using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Fcl;
using QMS.Core.Network;
using QMS.Core.Storage;

namespace QMS.Core.Decisions;

/// <summary>A day's cargo for the sailings as planners decided it, the charges of its vendors, the items' descriptions, and what was settled of each line, by its id.</summary>
/// <param name="DecidedItems">How many items to be ordered sail at another quantity than proposed, or not at all.</param>
public sealed record LoadingBook(DateOnly Day, IReadOnlyList<LoadLine> Lines, IReadOnlyDictionary<string, LaneRow> Lanes, IReadOnlyDictionary<string, string?> Names,
    IReadOnlyDictionary<string, LoadingAgreement> Agreed, int DecidedItems)
{
    /// <summary>The weeks a line of the vendor may sail in, from the plan's own, 0: those planned, and any one is in already.</summary>
    public int Weeks(string vendor) => Math.Max((int)(Lanes.GetValueOrDefault(vendor)?.Sailings ?? 0), Lines.Where(l => l.VendorCode == vendor)
        .Max(l => Math.Max(l.Planned ?? 0, Agreed.GetValueOrDefault(l.Id)?.ShipWeekStart is DateOnly start ? Consolidation.WeekOf(start, Day) : 0)) + 1);
}

/// <summary>
/// A week's trucks to a warehouse: their names ("10 t + 4 t") and count, all it is sent that week (by truck and parcel), the
/// freight, and how full the trucks are, the fuller of weight and volume; null without trucks.
/// </summary>
public sealed record TruckLoad(int Week, DateOnly Start, string Trucks, int Count, double Kg, double Litres, double Freight, double? Fill);

/// <summary>A day's transfers between the warehouses (PLANNED_TRANSFERS) and the items' descriptions.</summary>
public sealed record TransferBook(DateOnly Day, IReadOnlyList<PlannedTransfer> Lines, IReadOnlyDictionary<string, string?> Names)
{
    /// <summary>The warehouses sent to: each one's trucks are loaded from all its sources together.</summary>
    public IReadOnlyList<string> Destinations => [.. Lines.Select(l => l.ToWarehouse).Distinct().Order(StringComparer.Ordinal)];

    /// <summary>The weeks a warehouse is sent something in, within the weeks trucks are planned for.</summary>
    public List<TruckLoad> Weeks(string to) =>
    [
        .. from l in Lines
           where l.ToWarehouse == to && l.Carrier != null
           group l by l.ShipWeek into g
           orderby g.Key
           let first = g.First()
           let truck = g.Where(l => l.Carrier != Transfers.Parcel).ToList()
           select new TruckLoad(
               (int)g.Key, first.ShipWeekStart, first.Trucks ?? "", (int)(first.WeekTrucks ?? 0), first.WeekKg ?? 0, first.WeekLitres ?? 0, first.WeekFreight ?? 0,
               first.WeekTrucks > 0 && first.TrucksKg > 0 && first.TrucksLitres > 0
                   ? Math.Max(truck.Sum(l => l.Kg) / first.TrucksKg.Value, truck.Sum(l => l.Litres) / first.TrucksLitres.Value) : null),
    ];
}

/// <summary>A PO line and the week it was settled to sail in, counted from the plan's own, 0; null: held.</summary>
public sealed record SettledLine(string PONUM, string POLINE, int? Week);

/// <summary>A PO line not shipped yet.</summary>
public sealed record PoLine(string PONUM, string POLINE);

/// <summary>
/// The sailings of a published plan: what there is to load, and what was settled of it with the vendors. For the pages and
/// the API alike; whoever asks is checked here.
/// </summary>
public sealed class LoadingDesk(PlanLake lake, Worklist worklist, DecisionStore decisions, LoadingAgreements loadings)
{
    /// <summary>The ERP's open PO lines, as last imported.</summary>
    private const string OpenTable = "PO_INTRANSIT_RAW";

    private sealed record Name(string ITEMNUM, string? IDESC);

    private sealed record Waiting(string PONUM, string POLINE, string VendorCode, double RemainingQty, double InTransitQty, string TransportMode);

    /// <summary>The weeks after the plan's own a PO line may be settled to sail in, a year: the run keeps to any.</summary>
    public const int MostWeeks = 52;

    /// <summary>The day's sailings to load; null where its plan kept none, or was kept before it kept their charges.</summary>
    public LoadingBook? Open(DateOnly day)
    {
        using DataFrame? lanes = lake.Published(Loading.Lanes, day), lines = lake.Published(Consolidation.Name, day), open = lake.Published(Consolidation.OpenName, day);
        if (lanes == null || lanes.IsEmpty) return null;
        List<LoadLine> cargo = Loading.Of(lines?.AsQueryable<ConsolidationLine>().ToList() ?? [], open?.AsQueryable<OpenCargoLine>().ToList() ?? [], day);
        // Only what was decided on this version of the plan, as the buyers are told.
        using DataFrame current = decisions.Decisions(day);
        long? version = worklist.Version(day);
        Dictionary<(string, string, string), long> decided = current.AsQueryable<LineDecision>().Where(d => d.TransportMode == "Vessel").ToList()
            .Where(d => d.Snapshot == version).ToDictionary(d => (d.ITEMNUM, d.Warehouse, d.VendorCode), d => d.DecidedQty);
        int changed = cargo.Where(l => l.PONUM == null && l.Planned == l.Ready).GroupBy(l => (l.ITEMNUM, l.Warehouse, l.VendorCode))
            .Count(g => decided.TryGetValue(g.Key, out long quantity) && quantity != g.Sum(l => l.Quantity));
        cargo = Loading.Decided(cargo, decided);
        string[] items = [.. cargo.Select(l => l.ITEMNUM).Distinct()];
        using DataFrame masters = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "IDESC");
        return new(day, cargo, lanes.AsQueryable<LaneRow>().ToList().ToDictionary(l => l.VendorCode),
            masters.AsQueryable<Name>().Where(n => items.Contains(n.ITEMNUM)).ToList().DistinctBy(n => n.ITEMNUM).ToDictionary(n => n.ITEMNUM, n => n.IDESC),
            loadings.Now().ToDictionary(a => $"{a.PONUM}|{a.POLINE}"), changed);
    }

    /// <summary>The day's transfers between the warehouses; null where its plan kept none.</summary>
    public TransferBook? Transfers(DateOnly day)
    {
        using DataFrame? rows = lake.Published(Network.Transfers.Name, day);
        if (rows == null || rows.IsEmpty) return null;
        List<PlannedTransfer> lines = rows.AsQueryable<PlannedTransfer>().ToList();
        string[] items = [.. lines.Select(l => l.ITEMNUM).Distinct()];
        using DataFrame masters = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "IDESC");
        return new(day, lines, masters.AsQueryable<Name>().Where(n => items.Contains(n.ITEMNUM)).ToList().DistinctBy(n => n.ITEMNUM).ToDictionary(n => n.ITEMNUM, n => n.IDESC));
    }

    /// <summary>Records the PO lines' weeks as settled with the vendor, null to hold one: every run keeps to them.</summary>
    /// <param name="seen">The plan version looked at; null: whatever is published now.</param>
    public (DecisionRefusal? Refusal, string? Message) Settle(Person by, DateOnly day, IReadOnlyList<SettledLine> lines, long? seen = null)
    {
        (LoadingBook? book, DecisionRefusal? refusal, string? message) = Loaded(by, day, [.. lines.Select(l => new PoLine(l.PONUM, l.POLINE))], seen);
        if (book == null) return (refusal, message);
        foreach (SettledLine l in lines)
            if (l.Week is int week && (week < 0 || week > MostWeeks))
                return (DecisionRefusal.Invalid, $"PO line {l.PONUM}-{l.POLINE}: the week must be between 0 and {MostWeeks}, counted from the week of the plan, not {week}.");
        loadings.Settle(lines.Select(l => (l.PONUM, l.POLINE, l.Week is int w ? Loading.Monday(day, w) : (DateOnly?)null)), by.Login);
        return (null, null);
    }

    /// <summary>Leaves the PO lines to the plan again.</summary>
    /// <param name="seen">The plan version looked at; null: whatever is published now.</param>
    public (DecisionRefusal? Refusal, string? Message) Release(Person by, DateOnly day, IReadOnlyList<PoLine> lines, long? seen = null)
    {
        (LoadingBook? book, DecisionRefusal? refusal, string? message) = Loaded(by, day, lines, seen);
        if (book == null) return (refusal, message);
        loadings.Release(lines.Select(l => (l.PONUM, l.POLINE)), by.Login);
        return (null, null);
    }

    /// <summary>
    /// The day's loading, where these are PO lines that may be settled, each once, and the asker may settle them; else why not.
    /// A line may be settled that is in the day's loading, or that the latest import has open by sea, not shipped, from a vendor
    /// with sailings: the plan's data may be older than the vendor's word, and the next run keeps to it.
    /// </summary>
    private (LoadingBook? Book, DecisionRefusal? Refusal, string? Message) Loaded(Person by, DateOnly day, IReadOnlyList<PoLine> lines, long? seen)
    {
        if (by.Lacks(Right.Orders) is string no) return (null, DecisionRefusal.Invalid, no);
        if (lines.Count == 0) return (null, DecisionRefusal.Invalid, "Select at least one PO line.");
        if (lines.Distinct().Count() < lines.Count) return (null, DecisionRefusal.Invalid, "The request contains duplicate PO lines.");
        if (worklist.Version(day) is not long version || Open(day) is not LoadingBook book) return (null, DecisionRefusal.NotPublished, $"No published loading plan exists for {day:yyyy-MM-dd}.");
        if (seen is long s && s != version) return (null, DecisionRefusal.Republished, $"The plan of {day:yyyy-MM-dd} has been republished. Reload it and try again.");
        HashSet<PoLine> there = [.. book.Lines.Where(l => l.PONUM != null).Select(l => new PoLine(l.PONUM!, l.POLINE!))];
        PoLine[] others = [.. lines.Where(l => !there.Contains(l))];
        if (others.Length > 0)
        {
            HashSet<PoLine> open = [];
            if (lake.Has(OpenTable))
            {
                using DataFrame rows = new LakeWarehouse(lake).Read(OpenTable, "PONUM", "POLINE", "VendorCode", "RemainingQty", "InTransitQty", "TransportMode");
                string[] wanted = [.. others.Select(l => l.PONUM).Distinct()];
                open = [.. rows.AsQueryable<Waiting>().Where(w => wanted.Contains(w.PONUM) && w.TransportMode == LeadTime.TransportModes.Vessel && w.InTransitQty == 0 && w.RemainingQty > 0).ToList()
                    .Where(w => book.Lanes.ContainsKey(w.VendorCode)).Select(w => new PoLine(w.PONUM, w.POLINE))];
            }
            if (others.FirstOrDefault(l => !open.Contains(l)) is PoLine other)
                return (null, DecisionRefusal.NoSuchLine,
                    $"PO line {other.PONUM}-{other.POLINE} is neither in the loading plan of {day:yyyy-MM-dd} nor open by sea, not shipped, from a vendor with sailings in the latest data import.");
        }
        return (book, null, null);
    }
}
