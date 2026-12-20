using Polars.CSharp;
using QMS.Core.Accounts;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Core.Decisions;

/// <summary>What an export would tell the buyers now, and what is held back.</summary>
public sealed record PurchasingBook(DateOnly Day, IReadOnlyList<BuyerLine> Lines, HeldBack Held);

/// <summary>
/// The decided lines handed to the buyers: seen, exported (an act that is recorded, each line once), and an export handed
/// out again as it was, as often as it is asked for. For the pages and the API alike; whoever asks is checked here.
/// </summary>
public sealed class PurchasingDesk(PlanLake lake, BuyerOrders orders)
{
    /// <summary>The days with a published plan, the newest first.</summary>
    public List<DateOnly> Days() => lake.PublishedDays(MrpTable.Name);

    /// <summary>The lines new, changed or cancelled since the last export; those sent already too with <paramref name="all"/>. Null where the day is not published.</summary>
    public PurchasingBook? Open(DateOnly day, bool all = false) => orders.Open(day, all) is var (lines, held) ? new(day, lines, held) : null;

    /// <summary>Records the lines as told to the buyers.</summary>
    /// <param name="seen">The decisions looked at (<see cref="BuyerLine.DecisionId"/>); others since are not sent unseen. Null: whatever they are.</param>
    public (BuyerExport? Export, string? Refusal) Export(Person by, DateOnly day, bool all = false, IReadOnlyCollection<long>? seen = null)
    {
        if (by.Lacks(Right.Orders) is string no) return (null, no);
        BuyerExport? done = null;
        string? refusal = Asked.Try(() => done = (orders.Record(day, by.Login, all, seen) ?? throw new ArgumentException($"No published plan exists for {day:yyyy-MM-dd}.")).Export
            ?? throw new InvalidOperationException("There are no new, changed or cancelled orders since the last export."));
        return (done, refusal);
    }

    /// <summary>The exports, the newest first; of a day, or every one's.</summary>
    public List<ExportRecord> Exports(DateOnly? day = null) => orders.Exports(day);

    /// <summary>An export's lines as they were told; null where there is none, or it was made before they were kept.</summary>
    public (ExportRecord Export, List<BuyerLine> Lines)? Find(long id) => orders.Find(id);

    public static DataFrame Frame(IReadOnlyList<BuyerLine> lines) => DataFrame.From<BuyerLine>(lines);
}
