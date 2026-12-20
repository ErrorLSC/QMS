using QMS.Core.Demand;

namespace QMS.Web;

/// <summary>A week of demand to draw, and whether it is one of those the alerts are about.</summary>
public sealed record WeekValue(DateOnly WeekStart, double Value, bool Recent);

/// <summary>An item's weeks, counted back from the plan's day, and its orders of the last four.</summary>
public sealed record ItemDemand(IReadOnlyList<WeekValue> Weeks, IReadOnlyList<AskedLine> Orders);

/// <summary>A published day's demand: what was ordered week by week, and the alerts.</summary>
public sealed record DemandBook(DateOnly Day, IReadOnlyList<DemandPulse> Weeks, IReadOnlyList<DemandAlert> Alerts)
{
    public const string ByLines = "lines", ByPieces = "pieces", ByValue = "value";

    /// <summary>What is wrong with the history itself.</summary>
    public IEnumerable<DemandAlert> Doubts => Alerts.Where(a => a.Kind is DemandAlerts.DataGap or DemandAlerts.HistoryLost or DemandAlerts.LinesMissing);

    /// <summary>The items' alerts asked for: a kind, a warehouse, a business line (null or empty: all), a text in number or description, worth this much at least.</summary>
    public IEnumerable<DemandAlert> Of(string kind, string? warehouse, string? line, string? text, double worth) =>
        from a in Alerts
        where a.Kind == kind && Math.Abs(a.ChangeValue) >= worth
        where string.IsNullOrEmpty(warehouse) || a.Warehouse == warehouse
        where string.IsNullOrEmpty(line) || a.Line == line
        where string.IsNullOrWhiteSpace(text) || $"{a.ITEMNUM} {a.ITEMDESC}".Contains(text.Trim(), StringComparison.OrdinalIgnoreCase)
        select a;

    /// <summary>The last year's weeks of a warehouse and a business line (null or empty: all), none left out; the last four and the one begun are recent.</summary>
    public IReadOnlyList<WeekValue> Trend(string measure, string? warehouse, string? line)
    {
        if (Weeks.Count == 0) return [];
        ILookup<DateOnly, DemandPulse> weeks = Weeks.Where(w => (string.IsNullOrEmpty(warehouse) || w.Warehouse == warehouse) && (string.IsNullOrEmpty(line) || w.Line == line)).ToLookup(w => w.WeekStart);
        (DateOnly first, DateOnly last) = (Weeks.Min(w => w.WeekStart), Day.AddDays(-(((int)Day.DayOfWeek + 6) % 7)));
        return [.. Enumerable.Range(0, 53).Select(ago => last.AddDays(-7 * ago)).Where(w => w >= first).Reverse().Select(w => new WeekValue(
            w, weeks[w].Sum(p => measure switch { ByLines => p.Lines, ByPieces => p.Pieces, _ => p.Value }), w > Day.AddDays(-DemandAlerts.Days)))];
    }

    /// <summary>What an alert means for the stock, in a few words; null where nothing is to be done at once.</summary>
    public static string? Consequence(DemandAlert a) => a.Kind switch
    {
        DemandAlerts.Surge when a.Available < 0 => "Already on backorder",
        DemandAlerts.Surge when a.CoverDays is double days && a.LeadDays is long lead && days < lead => $"Stockout in {days:N0} days, lead time {lead} days",
        DemandAlerts.Drop when a.OnOrder > 0 && a.Available + a.OnOrder > a.Recent => $"{a.OnOrder:N0} still on order",
        DemandAlerts.Drop when a.Available > 0 => a.CoverDays is double days ? days > 730 ? "More than two years of supply" : $"{days / 30:N0} months of supply" : $"{a.Available:N0} in stock, no demand",
        _ => null,
    };
}
