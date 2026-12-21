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

/// <summary>A day's transfers between the warehouses (PLANNED_TRANSFERS), the transfer orders placed and not sent (TRANSFER_OPEN_ORDERS), and the items' descriptions.</summary>
/// <param name="Lanes">What each warehouse's trucks are loaded by, as the plan took it; <paramref name="Cargo"/> the lines to try them with, by warehouse.</param>
public sealed record TransferBook(DateOnly Day, IReadOnlyList<PlannedTransfer> Lines, IReadOnlyDictionary<string, string?> Names, IReadOnlyList<OpenTransfer>? Open = null,
    IReadOnlyDictionary<string, TransferLane>? Lanes = null, IReadOnlyDictionary<string, List<TruckLine>>? Cargo = null, IReadOnlyDictionary<string, LoadingAgreement>? Agreed = null)
{
    /// <summary>The warehouses sent to: each one's trucks are loaded from all its sources together.</summary>
    public IReadOnlyList<string> Destinations => [.. Lines.Select(l => l.ToWarehouse).Concat((Open ?? []).Select(o => o.ToWarehouse)).Distinct().Order(StringComparer.Ordinal)];

    /// <summary>The weeks a warehouse is sent something in, within the weeks trucks are planned for.</summary>
    public List<TruckLoad> Weeks(string to)
    {
        // The week's figures are in each of its lines; a week of orders placed alone takes its trucks' size from the order's.
        var week = (
            from l in Lines
            where l.ToWarehouse == to && l.Carrier != null
            select (Week: l.ShipWeek, Start: l.ShipWeekStart, l.Trucks, l.WeekTrucks, l.WeekKg, l.WeekLitres, l.WeekFreight, l.TrucksKg, l.TrucksLitres, l.Kg, l.Litres, OnTruck: l.Carrier != Transfers.Parcel))
            .Concat(
                from o in Open ?? []
                where o.ToWarehouse == to && o.Carrier != null
                select (Week: o.ShipWeek!.Value, Start: o.ShipWeekStart!.Value, o.Trucks, o.WeekTrucks, o.WeekKg, WeekLitres: (double?)null, o.WeekFreight, TrucksKg: (double?)null,
                    TrucksLitres: (double?)null, o.Kg, o.Litres, OnTruck: o.Carrier != Transfers.Parcel))
            .ToList();
        return
        [
            .. from l in week
               group l by l.Week into g
               orderby g.Key
               let first = g.First()
               let capacity = g.FirstOrDefault(l => l.TrucksKg != null)
               let truck = g.Where(l => l.OnTruck).ToList()
               select new TruckLoad(
                   (int)g.Key, first.Start, first.Trucks ?? "", (int)(first.WeekTrucks ?? 0), first.WeekKg ?? 0, capacity.WeekLitres ?? truck.Sum(l => l.Litres), first.WeekFreight ?? 0,
                   first.WeekTrucks > 0 && capacity.TrucksKg > 0 && capacity.TrucksLitres > 0
                       ? Math.Max(truck.Sum(l => l.Kg) / capacity.TrucksKg!.Value, truck.Sum(l => l.Litres) / capacity.TrucksLitres!.Value) : null),
        ];
    }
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

    private sealed record Costed(string ITEMNUM, string? IDESC, double? ISCST);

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
        using DataFrame? rows = lake.Published(Network.Transfers.Name, day), placed = lake.Published(Network.Transfers.OpenName, day);
        if ((rows == null || rows.IsEmpty) && (placed == null || placed.IsEmpty)) return null;
        List<PlannedTransfer> lines = rows?.AsQueryable<PlannedTransfer>().ToList() ?? [];
        List<OpenTransfer> open = placed?.AsQueryable<OpenTransfer>().ToList() ?? [];
        string[] items = [.. lines.Select(l => l.ITEMNUM).Concat(open.Select(o => o.ITEMNUM)).Distinct()];
        LakeWarehouse warehouse = new(lake);
        List<Costed> masters;
        using (DataFrame rows2 = warehouse.Read("IIM", "ITEMNUM", "IDESC", "ISCST")) masters = rows2.AsQueryable<Costed>().Where(n => items.Contains(n.ITEMNUM)).ToList().DistinctBy(n => n.ITEMNUM).ToList();
        Dictionary<string, double> cost = masters.ToDictionary(m => m.ITEMNUM, m => m.ISCST ?? 0);

        // What the trucks were loaded by: the plan's tariffs and holding, the lanes as imported.
        List<SupplyLane> network = [];
        if (lake.Has(SupplyLanes.Table))
            using (DataFrame n = warehouse.Read(SupplyLanes.Table, SupplyLane.Columns)) network = n.AsQueryable<SupplyLane>().Where(l => l.IS_ACTIVE == "Y").ToList();
        Freight.FreightBook book = Freight.FreightBook.Empty;
        using (DataFrame? tariffs = lake.Published(Freight.FreightUse.Name, day))
            if (tariffs != null) book = Freight.FreightUse.Book(tariffs.AsQueryable<Freight.FreightTariffRow>().ToList());
        Holding holding = new();
        using (DataFrame? kept = lake.Published(Runs.PlanParameters.Name, day))
            if (kept != null)
            {
                List<Runs.PlanParameter> said = Runs.PlanParameters.Kept(kept);
                double? Of(string name) => said.FirstOrDefault(p => p.Name == name && p.Value != "") is { } p ? double.Parse(p.Value, System.Globalization.CultureInfo.InvariantCulture) : null;
                holding = new(Of("holding.storage_per_m3_week") ?? holding.StoragePerM3Week, Of("holding.capital_per_year") ?? holding.CapitalPerYear, Network.Transfers.MostEarly);
            }
        Dictionary<string, TransferLane> lanes = [];
        Dictionary<string, List<TruckLine>> cargo = [];
        foreach (string to in lines.Select(l => l.ToWarehouse).Concat(open.Select(o => o.ToWarehouse)).Distinct().Order(StringComparer.Ordinal))
        {
            SupplyLane[] sources = [.. network.Where(l => l.ToWarehouse == to)];
            if (sources.Length == 0) continue;
            lanes[to] = new(to, sources, Network.Transfers.TrucksTo(to, book), [.. sources.Select(l => Network.Transfers.Parcels(l, book))], holding with { MaxEarlyWeeks = Network.Transfers.MostEarly },
                Network.Transfers.TruckWeeks);
            List<TruckLine> here = cargo[to] = [];
            int Source(string from) => Array.FindIndex(sources, s => s.FromWarehouse == from);
            static bool IsLong(string? carrier) => carrier is Network.Transfers.TruckOnly or Network.Transfers.TooLong;
            here.AddRange(lines.Where(l => l.ToWarehouse == to && l.Carrier != null && Source(l.FromWarehouse) >= 0).Select(l => new TruckLine(
                $"new|{l.ITEMNUM}|{l.DueWeek}", l.ITEMNUM, l.FromWarehouse, null, null, l.Quantity, l.Kg, l.Litres, l.Quantity * cost.GetValueOrDefault(l.ITEMNUM), (int)l.DueWeek, (int)l.ShipWeek,
                IsLong(l.Carrier), l.LengthM, Source(l.FromWarehouse), l.ShipWeek == 0 ? "New order" : "Planned order")));
            here.AddRange(open.Where(o => o.ToWarehouse == to && Source(o.FromWarehouse) >= 0).Select(o => new TruckLine(
                $"{o.PONUM}|{o.POLINE}", o.ITEMNUM, o.FromWarehouse, o.PONUM, o.POLINE, o.Quantity, o.Kg, o.Litres, o.Quantity * cost.GetValueOrDefault(o.ITEMNUM), (int)(o.ShipWeek ?? 0),
                o.Carrier == null ? null : (int?)o.ShipWeek, IsLong(o.Carrier), IsLong(o.Carrier) ? Fcl.Cargo.LengthOf(masters.FirstOrDefault(m => m.ITEMNUM == o.ITEMNUM)?.IDESC) : null,
                Source(o.FromWarehouse), o.State)));
        }
        return new(day, lines, masters.ToDictionary(n => n.ITEMNUM, n => n.IDESC), open, lanes, cargo, loadings.Now().ToDictionary(a => $"{a.PONUM}|{a.POLINE}"));
    }

    /// <summary>Records the PO lines' weeks as settled with the vendor, null to hold one: every run keeps to them.</summary>
    /// <param name="seen">The plan version looked at; null: whatever is published now.</param>
    public (DecisionRefusal? Refusal, string? Message) Settle(Person by, DateOnly day, IReadOnlyList<SettledLine> lines, long? seen = null)
    {
        (DecisionRefusal? refusal, string? message) = Loaded(by, day, [.. lines.Select(l => new PoLine(l.PONUM, l.POLINE))], seen);
        if (message != null) return (refusal, message);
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
        (DecisionRefusal? refusal, string? message) = Loaded(by, day, lines, seen);
        if (message != null) return (refusal, message);
        loadings.Release(lines.Select(l => (l.PONUM, l.POLINE)), by.Login);
        return (null, null);
    }

    /// <summary>
    /// Null where these are PO lines that may be settled, each once, and the asker may settle them; else why not. A line may be
    /// settled that is in the day's loading (a sailing's or a truck's), or that the latest import has open and not shipped: by
    /// sea from a vendor with sailings, or a transfer order of a lane between the warehouses. The plan's data may be older than
    /// the vendor's word, and the next run keeps to it.
    /// </summary>
    private (DecisionRefusal? Refusal, string? Message) Loaded(Person by, DateOnly day, IReadOnlyList<PoLine> lines, long? seen)
    {
        if (by.Lacks(Right.Orders) is string no) return (DecisionRefusal.Invalid, no);
        if (lines.Count == 0) return (DecisionRefusal.Invalid, "Select at least one PO line.");
        if (lines.Distinct().Count() < lines.Count) return (DecisionRefusal.Invalid, "The request contains duplicate PO lines.");
        LoadingBook? book = worklist.Version(day) == null ? null : Open(day);
        TransferBook? transfers = worklist.Version(day) == null ? null : Transfers(day);
        if (worklist.Version(day) is not long version || (book == null && transfers == null)) return (DecisionRefusal.NotPublished, $"No published loading plan exists for {day:yyyy-MM-dd}.");
        if (seen is long s && s != version) return (DecisionRefusal.Republished, $"The plan of {day:yyyy-MM-dd} has been republished. Reload it and try again.");
        HashSet<PoLine> there =
        [
            .. (book?.Lines ?? []).Where(l => l.PONUM != null).Select(l => new PoLine(l.PONUM!, l.POLINE!)),
            .. (transfers?.Open ?? []).Select(o => new PoLine(o.PONUM, o.POLINE)),
        ];
        PoLine[] others = [.. lines.Where(l => !there.Contains(l))];
        if (others.Length > 0)
        {
            HashSet<PoLine> open = [];
            if (lake.Has(OpenTable))
            {
                LakeWarehouse warehouse = new(lake);
                HashSet<string> internals = [];
                if (lake.Has(SupplyLanes.Table))
                {
                    using DataFrame network = warehouse.Read(SupplyLanes.Table, SupplyLane.Columns);
                    internals = [.. network.AsQueryable<SupplyLane>().Where(l => l.IS_ACTIVE == "Y").ToList().Select(l => l.VendorCode)];
                }
                using DataFrame rows = warehouse.Read(OpenTable, "PONUM", "POLINE", "VendorCode", "RemainingQty", "InTransitQty", "TransportMode");
                string[] wanted = [.. others.Select(l => l.PONUM).Distinct()];
                open = [.. rows.AsQueryable<Waiting>().Where(w => wanted.Contains(w.PONUM) && w.InTransitQty == 0 && w.RemainingQty > 0).ToList()
                    .Where(w => internals.Contains(w.VendorCode) || w.TransportMode == LeadTime.TransportModes.Vessel && book?.Lanes.ContainsKey(w.VendorCode) == true)
                    .Select(w => new PoLine(w.PONUM, w.POLINE))];
            }
            if (others.FirstOrDefault(l => !open.Contains(l)) is PoLine other)
                return (DecisionRefusal.NoSuchLine,
                    $"PO line {other.PONUM}-{other.POLINE} is neither in the loading plan of {day:yyyy-MM-dd} nor open and not shipped in the latest data import, by sea from a vendor with sailings or as a transfer order.");
        }
        return (null, null);
    }
}
