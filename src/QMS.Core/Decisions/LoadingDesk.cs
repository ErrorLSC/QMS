using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Fcl;
using QMS.Core.Storage;

namespace QMS.Core.Decisions;

/// <summary>A day's cargo for the sailings as planners decided it, the charges of its vendors, the items' descriptions, and what was settled of each line, by its id.</summary>
/// <param name="DecidedItems">How many items to be ordered sail at another quantity than proposed, or not at all.</param>
public sealed record LoadingBook(DateOnly Day, IReadOnlyList<LoadLine> Lines, IReadOnlyDictionary<string, LaneRow> Lanes, IReadOnlyDictionary<string, string?> Names,
    IReadOnlyDictionary<string, LoadingAgreement> Agreed, int DecidedItems);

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
    private sealed record Name(string ITEMNUM, string? IDESC);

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

    /// <summary>Records the PO lines' weeks as settled with the vendor, null to hold one: every run keeps to them.</summary>
    public string? Settle(Person by, DateOnly day, IReadOnlyList<SettledLine> lines) => by.Lacks(Right.Orders) ?? Asked.Try(() =>
        loadings.Settle(lines.Select(l => (l.PONUM, l.POLINE, l.Week is int w ? Loading.Monday(day, w) : (DateOnly?)null)), by.Login));

    /// <summary>Leaves the PO lines to the plan again.</summary>
    public string? Release(Person by, IReadOnlyList<PoLine> lines) => by.Lacks(Right.Orders) ?? Asked.Try(() => loadings.Release(lines.Select(l => (l.PONUM, l.POLINE)), by.Login));
}
