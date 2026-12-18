using Polars.CSharp;
using QMS.Core.Demand;
using static Polars.CSharp.Polars;

namespace QMS.Core.Planning;

/// <summary>
/// The buckets of a plan. Plans are kept by <see cref="PartialWeek"/>: a week (from <see cref="CalendarSettings.WeekStart"/>)
/// cut where a calendar month ends, so that each lies in one week and one month and both add up from it. A plan is shown
/// by any of them (<see cref="InventoryPlan.InBuckets"/>).
/// </summary>
public static class Buckets
{
    public const string PartialWeek = "partial-week", Week = "week", Month = "month";

    /// <summary>What a plan is shown by.</summary>
    public static readonly IReadOnlyList<string> All = [PartialWeek, Week, Month];
}

/// <summary>How the plan's calendar is cut: weeks beginning on <see cref="WeekStart"/>.</summary>
public sealed record CalendarSettings
{
    /// <summary>The day a week begins on: Monday as the ISO week, or another where Mondays are often holidays.</summary>
    public DayOfWeek WeekStart { get; init; } = DayOfWeek.Monday;
}

/// <summary>
/// A day of the plan's calendar (PLAN_CALENDAR): the bucket a plan keeps it in (numbered from 0, with its first and last
/// day, of the <see cref="Granularity"/> kept), its week and calendar month, whether the plan holds all of that week and
/// month (<see cref="WeekIncomplete"/>: begun before the as-of or ending past the planning horizon), whether it is a
/// business day, and the planning week it is in (<see cref="Step"/>: 0 the as-of's, 1 the next, as the forecast counts).
/// </summary>
public sealed record CalendarDay(
    DateOnly Date, long Bucket, DateOnly BucketStart, DateOnly BucketEnd, string Granularity, DateOnly WeekStart, DateOnly WeekEnd, bool? WeekIncomplete,
    DateOnly MonthStart, DateOnly MonthEnd, bool? MonthIncomplete, bool IsBusinessDay, long Step);

/// <summary>
/// The plan's calendar: every day from the as-of to the end of the planning horizon, in its partial week, week and
/// month. The statistics stay weekly (Monday weeks): what is dated lands in its day's bucket, and a week's quantity is
/// spread over its seven days (<see cref="InventoryPlan"/>), so that every bucket takes its share.
/// </summary>
/// <remarks>
/// Business days are Monday to Friday for now; holidays are to come (<see cref="DtOps.IsBusinessDay"/> takes them). A
/// planning month (4-4-5, a fiscal calendar) is to be another level made here; one of whole weeks cuts none.
/// </remarks>
public static class PlanCalendar
{
    public const string Name = "PLAN_CALENDAR";

    /// <summary>The columns that identify a row: a day.</summary>
    public static readonly string[] Key = ["Date"];

    /// <summary>The last day of the planning horizon: the Sunday that ends its last week.</summary>
    public static DateOnly HorizonEnd(DateOnly asOf, int horizonWeeks) => WeeklyDemand.MondayOf(asOf).AddDays(7 * (horizonWeeks + 1) - 1);

    /// <summary>The first day of the week a day is in, weeks beginning on <paramref name="start"/>, from the day's date.</summary>
    internal static Expr WeekStartOf(Expr date, DayOfWeek start)
    {
        // Days since 1970-01-01, a Thursday: + 3 makes Monday 0.
        Expr days = date.Cast(DataType.Int32);
        int first = ((int)start + 6) % 7;
        return (days - (days + Lit(3) - Lit(first) + Lit(7)) % Lit(7)).Cast(DataType.Date);
    }

    internal static Expr Plus(Expr date, int days) => (date.Cast(DataType.Int32) + Lit(days)).Cast(DataType.Date);

    /// <summary>The calendar from <paramref name="asOf"/> to the end of a horizon of <paramref name="horizonWeeks"/> weeks, a row a day.</summary>
    public static DataFrame Of(DateOnly asOf, int horizonWeeks, CalendarSettings? settings = null)
    {
        CalendarSettings s = settings ?? new();
        DateOnly end = HorizonEnd(asOf, horizonWeeks);
        int monday = WeeklyDemand.MondayOf(asOf).DayNumber - Epoch;

        using DataFrame range = DataFrame.FromColumns(DateRangeAsSeries(Lit(asOf), Lit(end), "1d", ClosedInterval.Both, "Date"));
        using DataFrame levels = range.WithColumns(
            WeekStartOf(Col("Date"), s.WeekStart).Alias("WeekStart"),
            Col("Date").Dt.MonthStart().Alias("MonthStart"),
            Col("Date").Dt.MonthEnd().Alias("MonthEnd"));
        using DataFrame cut = levels.WithColumns(
            Plus(Col("WeekStart"), 6).Alias("WeekEnd"),
            MaxHorizontal(Col("WeekStart"), Col("MonthStart")).Alias("BucketStart"));
        return cut.Select(
            Col("Date"),
            (Col("BucketStart").Rank(RankMethod.Dense) - Lit(1)).Cast(DataType.Int64).Alias("Bucket"),
            Col("BucketStart"),
            MinHorizontal(Col("WeekEnd"), Col("MonthEnd")).Alias("BucketEnd"),
            Lit(Buckets.PartialWeek).Alias("Granularity"),
            Col("WeekStart"),
            Col("WeekEnd"),
            ((Col("WeekStart") < Lit(asOf)) | (Col("WeekEnd") > Lit(end))).Alias("WeekIncomplete"),
            Col("MonthStart"),
            Col("MonthEnd"),
            ((Col("MonthStart") < Lit(asOf)) | (Col("MonthEnd") > Lit(end))).Alias("MonthIncomplete"),
            Col("Date").Dt.IsBusinessDay().Alias("IsBusinessDay"),
            (Col("Date").Cast(DataType.Int32) - Lit(monday)).FloorDiv(Lit(7)).Cast(DataType.Int64).Alias("Step"));
    }

    private static readonly int Epoch = new DateOnly(1970, 1, 1).DayNumber;
}
