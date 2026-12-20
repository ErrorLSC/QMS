using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>
/// A planner's own forecast of an item at a warehouse: <paramref name="Quantity"/> pieces in each whole month from
/// <paramref name="From"/> (its first day) to <paramref name="To"/> (its last), in place of the statistical one, and why.
/// </summary>
public sealed record ForecastAdjustment(string ITEMNUM, string Warehouse, DateOnly From, DateOnly To, double Quantity, string Why, string? ReasonCode = null);

/// <summary>
/// The planners' adjustments of the forecast, laid over the statistical one, which is never overwritten: ITEM_FORECAST keeps
/// both. A month's pieces are spread evenly over its days, and a week takes those of its days; the days no adjustment covers
/// keep a seventh of the week's statistical forecast each. Of adjustments that cover the same day, the first given counts.
/// </summary>
public static class ForecastAdjustments
{
    /// <summary>What becomes of a week: the share of its statistical forecast left, and the planners' pieces.</summary>
    private sealed record Part(string ITEMNUM, string Warehouse, int Step, double Share, double Quantity);

    private sealed record Known(string ITEMNUM, string Warehouse, string ForecastModel);

    /// <summary><paramref name="statistic"/> with the adjustments in its weeks; as it is where none reaches the horizon.</summary>
    public static IQueryable<ForecastWeek> Apply(IQueryable<ForecastWeek> statistic, IReadOnlyList<ForecastAdjustment> adjustments, DateOnly asOf, int horizonWeeks)
    {
        List<Part> parts = Parts(adjustments, asOf, horizonWeeks);
        if (parts.Count == 0) return statistic;
        IQueryable<Part> adjusted = parts.AsPolarsQueryable();
        return
            from f in statistic
            join a in adjusted on new { f.ITEMNUM, f.Warehouse, f.Step } equals new { a.ITEMNUM, a.Warehouse, a.Step } into found
            from a in found.DefaultIfEmpty()
            select new ForecastWeek(f.ITEMNUM, f.Warehouse, f.ForecastModel, f.Step, a == null ? f.Quantity : (f.Quantity ?? 0) * a.Share + a.Quantity);
    }

    private static List<Part> Parts(IReadOnlyList<ForecastAdjustment> adjustments, DateOnly asOf, int horizonWeeks)
    {
        DateOnly monday = WeeklyDemand.MondayOf(asOf);
        List<Part> parts = [];
        foreach (var item in adjustments.GroupBy(a => (a.ITEMNUM, a.Warehouse)))
            for (int step = 1; step <= horizonWeeks; step++)
            {
                int covered = 0;
                double pieces = 0;
                foreach (DateOnly day in Enumerable.Range(0, 7).Select(d => monday.AddDays(7 * step + d)))
                    if (item.FirstOrDefault(a => a.From <= day && day <= a.To) is ForecastAdjustment a)
                    {
                        covered++;
                        pieces += a.Quantity / DateTime.DaysInMonth(day.Year, day.Month);
                    }
                if (covered > 0) parts.Add(new(item.Key.ITEMNUM, item.Key.Warehouse, step, (7 - covered) / 7.0, pieces));
            }
        return parts;
    }

    /// <summary>The items whose forecast the adjustments change within the horizon, and why, each reason once.</summary>
    public static Dictionary<(string ITEMNUM, string Warehouse), string> Reasons(IReadOnlyList<ForecastAdjustment> adjustments, DateOnly asOf, int horizonWeeks)
    {
        DateOnly first = WeeklyDemand.MondayOf(asOf).AddDays(7), last = first.AddDays(7 * horizonWeeks - 1);
        return adjustments.Where(a => a.From <= last && a.To >= first).GroupBy(a => (a.ITEMNUM, a.Warehouse)).ToDictionary(g => g.Key, g => string.Join("; ", g.Select(a => a.Why).Distinct()));
    }

    /// <summary>Why the forecast of an item cannot be adjusted on the plan now published; null where it can.</summary>
    public static string? Refusal(PlanLake lake, string item, string warehouse, DateOnly to)
    {
        if (!lake.Has(ForecastTable.Name) || lake.LatestDay(ForecastTable.Name, DateOnly.MaxValue, PlanLake.Main) is not DateOnly day) return "No plan is published yet: there is no forecast to adjust.";
        if (to < day) return $"The months are over: the plan is of {day:yyyy-MM-dd}.";
        using DataFrame rows = lake.ReadDay(ForecastTable.Name, day, PlanLake.Main);
        return rows.AsQueryable<Known>().Where(f => f.ITEMNUM == item && f.Warehouse == warehouse).ToList().FirstOrDefault() switch
        {
            null => $"Item {item} has no forecast at warehouse {warehouse}: it was never ordered there.",
            { ForecastModel: DemandForecast.Empty } => $"Item {item} has no demand of its own at warehouse {warehouse}: another item replaced it, and its orders count there.",
            _ => null,
        };
    }
}
