using System.Globalization;
using QMS.Core.Demand;

namespace QMS.Web;

/// <summary>What there is to know of an item before its forecast is entered: its forecast now, whether it is new (it has no safety stock by its own demand yet), what to see to, and why it cannot be planned, if it cannot.</summary>
public sealed record ForecastCase(List<MonthOutlook> Outlook, bool New, IReadOnlyList<string> Checks, string? Refusal);

/// <summary>A forecast as a planner entered it, whatever rows it is kept in: an item's months one after another, of one origin and for one reason.</summary>
public sealed record ForecastEntry(IReadOnlyList<ForecastAdjustment> Rows)
{
    private ForecastAdjustment Any => Rows[0];

    public string Item => Any.ITEMNUM;
    public string Warehouse => Any.Warehouse;
    public DateOnly From => Rows[0].From;
    public DateOnly To => Rows[^1].To;
    public ForecastBasis? Basis => Any.Basis;
    public double? Safety => Any.Safety;
    public string Why => Any.Why;
    public string? Reason => Any.ReasonCode;

    public string Subject => $"item {Item}, warehouse {Warehouse}, {InputKinds.Months(From, To)}";

    /// <summary>"80 pieces per month"; "10 to 45 pieces a month, 300 in total".</summary>
    public string Pieces
    {
        get
        {
            (double least, double most) = (Rows.Min(r => r.Quantity), Rows.Max(r => r.Quantity));
            return least == most ? FormattableString.Invariant($"{least:#,0.##} pieces per month")
                : FormattableString.Invariant($"{least:#,0.##} to {most:#,0.##} pieces per month, {Rows.Sum(r => r.Quantity * Months(r)):#,0.##} in total");
        }
    }

    /// <summary>"safety stock 12"; null where none was given.</summary>
    public string? Stock => Safety is double pieces ? FormattableString.Invariant($"safety stock {pieces:#,0.##}") : null;

    private static int Months(ForecastAdjustment r) => (r.To.Year - r.From.Year) * 12 + r.To.Month - r.From.Month + 1;

    /// <summary>The pieces of the days from <paramref name="first"/> to <paramref name="last"/>.</summary>
    public double Over(DateOnly first, DateOnly last) => Rows.Sum(r =>
    {
        double pieces = 0;
        for (DateOnly day = r.From < first ? first : r.From; day <= last && day <= r.To; day = day.AddDays(1)) pieces += r.Quantity / DateTime.DaysInMonth(day.Year, day.Month);
        return pieces;
    });

    /// <summary>The rows put together again, in the order first given.</summary>
    public static List<ForecastEntry> Of(IEnumerable<ForecastAdjustment> rows)
    {
        List<ForecastEntry> entries = [];
        foreach (var same in rows.GroupBy(r => (r.ITEMNUM, r.Warehouse, r.Basis, r.Safety, r.Why, r.ReasonCode)))
        {
            List<ForecastAdjustment> run = [];
            foreach (ForecastAdjustment r in same.OrderBy(r => r.From))
            {
                if (run.Count > 0 && run[^1].To.AddDays(1) != r.From) { entries.Add(new([.. run])); run.Clear(); }
                run.Add(r);
            }
            entries.Add(new([.. run]));
        }
        return entries;
    }
}

/// <summary>How a forecast does: the orders since, counted as its score will count them (<see cref="Core.Scenarios.ForecastScores.Demand"/>), and what the item's own history says now, in four weeks (null: nothing yet).</summary>
public sealed record ForecastFollow(IReadOnlyList<DemandLine> Orders, double? Statistic)
{
    /// <summary>The days before its end from which what comes after is said.</summary>
    public const int Near = 45;

    /// <summary>"Ordered 12 of 30 foreseen so far. Over in 20 days: …"; null where there is nothing to say yet.</summary>
    /// <param name="since">The day from which plans take it.</param>
    public string? Said(ForecastEntry entry, DateOnly since, DateOnly day)
    {
        DateOnly first = entry.From > since ? entry.From : since;
        List<string> said = [];
        if (day > first)
            said.Add(FormattableString.Invariant($"Ordered {Orders.Where(o => o.Date > first && o.Date <= day).Sum(o => o.LQORD):#,0.##} of {entry.Over(first.AddDays(1), day):#,0.#} forecast since {first:yyyy-MM-dd}."));
        if (entry.To.DayNumber - day.DayNumber is int left && left <= Near)
            said.Add(FormattableString.Invariant($"Expires in {left} days; ") + (Statistic is double own ? FormattableString.Invariant($"the statistical forecast of {own:#,0.#} per four weeks applies afterwards.")
                : Orders.Count == 0 ? "no orders have been received, and the item will no longer be planned." : "the order history is insufficient, and no forecast will be available."));
        return said.Count == 0 ? null : string.Join(" ", said);
    }
}
