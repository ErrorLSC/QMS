using Polars.CSharp;
using QMS.Core.Demand;
using static Polars.CSharp.Polars;

namespace QMS.Core.Planning;

/// <summary>The buckets a plan is shown in: a day, a week (starting on <see cref="CalendarSettings.WeekStart"/>) or a calendar month.</summary>
public static class Buckets
{
    public const string Day = "day", Week = "week", Month = "month";

    public static readonly IReadOnlyList<string> All = [Day, Week, Month];
}

/// <summary>How the plan's calendar is cut: into <see cref="Bucket"/>s, weeks beginning on <see cref="WeekStart"/>.</summary>
public sealed record CalendarSettings
{
    /// <summary>The bucket's kind (<see cref="Buckets"/>).</summary>
    public string Bucket { get; init; } = Buckets.Week;

    /// <summary>The day a week begins on: Monday as the ISO week, or another where Mondays are often holidays.</summary>
    public DayOfWeek WeekStart { get; init; } = DayOfWeek.Monday;
}

/// <summary>
/// A day of the plan's calendar (PLAN_CALENDAR): the bucket it falls in (numbered from 0, with its first and last day),
/// whether the plan holds only part of that bucket (<see cref="Partial"/>: it began before the as-of, or runs past the
/// planning horizon), whether it is a business day, and the
/// planning week it is in (<see cref="Step"/>: 0 the as-of's week, 1 the next, as the forecast counts them).
/// </summary>
public sealed record CalendarDay(
    DateOnly Date, long Bucket, DateOnly BucketStart, DateOnly BucketEnd, string Granularity, bool Partial, bool IsBusinessDay, long Step);

/// <summary>
/// The plan's calendar: every day from the as-of to the end of the planning horizon, each in its bucket. Plans are kept
/// by bucket, while the statistics stay weekly (Monday weeks): what is dated lands in its day's bucket, and a week's
/// quantity is spread over its seven days (<see cref="InventoryPlan"/>), so that buckets of any kind take their share.
/// </summary>
/// <remarks>
/// Business days are Monday to Friday for now; holidays are to come (<see cref="DtOps.IsBusinessDay"/> takes them). A
/// planning month (4-4-5, a fiscal calendar) is to be another kind of bucket made here.
/// </remarks>
public static class PlanCalendar
{
    public const string Name = "PLAN_CALENDAR";

    /// <summary>The columns that identify a row: a day.</summary>
    public static readonly string[] Key = ["Date"];

    /// <summary>The last day of the planning horizon: the Sunday that ends its last week.</summary>
    public static DateOnly HorizonEnd(DateOnly asOf, int horizonWeeks) => WeeklyDemand.MondayOf(asOf).AddDays(7 * (horizonWeeks + 1) - 1);

    /// <summary>The calendar from <paramref name="asOf"/> to the end of a horizon of <paramref name="horizonWeeks"/> weeks, a row a day.</summary>
    /// <exception cref="ArgumentException">The bucket is not one of <see cref="Buckets.All"/>.</exception>
    public static DataFrame Of(DateOnly asOf, int horizonWeeks, CalendarSettings? settings = null)
    {
        CalendarSettings s = settings ?? new();
        if (!Buckets.All.Contains(s.Bucket))
            throw new ArgumentException($"There is no bucket {s.Bucket}: {string.Join(", ", Buckets.All)}.", nameof(settings));
        DateOnly end = HorizonEnd(asOf, horizonWeeks);
        int monday = WeeklyDemand.MondayOf(asOf).DayNumber - Epoch;

        // Days since 1970-01-01, a Thursday: + 3 makes Monday 0.
        Expr days = Col("Date").Cast(DataType.Int32);
        int start = ((int)s.WeekStart + 6) % 7;
        Expr bucketStart = s.Bucket switch
        {
            Buckets.Day => Col("Date"),
            Buckets.Week => (days - (days + Lit(3) - Lit(start) + Lit(7)) % Lit(7)).Cast(DataType.Date),
            _ => Col("Date").Dt.MonthStart(),
        };
        Expr bucketEnd = s.Bucket switch
        {
            Buckets.Day => Col("BucketStart"),
            Buckets.Week => (Col("BucketStart").Cast(DataType.Int32) + Lit(6)).Cast(DataType.Date),
            _ => Col("Date").Dt.MonthEnd(),
        };

        using DataFrame range = DataFrame.FromColumns(DateRangeAsSeries(Lit(asOf), Lit(end), "1d", ClosedInterval.Both, "Date"));
        using DataFrame bucketed = range.WithColumns(bucketStart.Alias("BucketStart"));
        return bucketed.Select(
            Col("Date"),
            (Col("BucketStart").Rank(RankMethod.Dense) - Lit(1)).Cast(DataType.Int64).Alias("Bucket"),
            Col("BucketStart"),
            bucketEnd.Alias("BucketEnd"),
            Lit(s.Bucket).Alias("Granularity"),
            ((Col("BucketStart") < Lit(asOf)) | (bucketEnd > Lit(end))).Alias("Partial"),
            Col("Date").Dt.IsBusinessDay().Alias("IsBusinessDay"),
            (days - Lit(monday)).FloorDiv(Lit(7)).Cast(DataType.Int64).Alias("Step"));
    }

    private static readonly int Epoch = new DateOnly(1970, 1, 1).DayNumber;
}
