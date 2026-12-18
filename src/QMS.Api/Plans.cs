using System.Text.RegularExpressions;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Planning;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Api;

/// <summary>The plans in the lake, read by table, day and reference.</summary>
public static partial class Plans
{
    [GeneratedRegex(@"^plan-\d{4}-\d{2}-\d{2}$")]
    private static partial Regex TagName();

    [GeneratedRegex(@"^scenario-\d+$")]
    private static partial Regex ScenarioBranch();

    private sealed record Kept(string Granularity);

    /// <summary>
    /// GET /api/plans/{table}?day=yyyy-MM-dd&amp;ref=main|draft|plan-yyyy-MM-dd|scenario-{id}&amp;bucket=partial-week|week|month: a
    /// table of the lake as an Arrow stream, the day's rows (every day's without one) as published (main), in the draft, as a
    /// tagged day was published, or as a scenario's run left it (main's where the run wrote no such table). The table is one the lake keeps (<see cref="PlanTables"/>, any case); its ETag is the
    /// snapshot read, the day and the bucket. With a bucket, INVENTORY_PLAN of one day in the buckets of that level
    /// (<see cref="InventoryPlan.InBuckets(IQueryable{InventoryMove}, IQueryable{CalendarDay}, string)"/>), by the calendar
    /// of the same day and reference.
    /// </summary>
    public static IResult Get(string table, DateOnly? day, string? @ref, string? bucket, PlanLake lake, HttpRequest request)
    {
        if (PlanTables.All.FirstOrDefault(t => string.Equals(t.Name, table, StringComparison.OrdinalIgnoreCase)) is not PlanTable plan)
            return Results.Problem($"The lake keeps no table {table}: {string.Join(", ", PlanTables.All.Select(t => t.Name))}.", statusCode: 404);
        string reference = @ref ?? PlanLake.Main;
        bool scenario = ScenarioBranch().IsMatch(reference);
        if (reference != PlanLake.Main && reference != PlanLake.Draft && !TagName().IsMatch(reference) && !scenario)
            return Results.Problem($"ref is {PlanLake.Main}, {PlanLake.Draft}, a day's tag plan-yyyy-MM-dd or a scenario's branch scenario-{{id}}, not {reference}.", statusCode: 400);
        if (bucket != null)
        {
            if (plan.Name != InventoryPlan.Name) return Results.Problem($"Only {InventoryPlan.Name} is shown by bucket.", statusCode: 400);
            if (!Buckets.All.Contains(bucket)) return Results.Problem($"bucket is {string.Join(", ", Buckets.All)}, not {bucket}.", statusCode: 400);
            if (day == null) return Results.Problem("A plan is shown by bucket a day at a time: give day.", statusCode: 400);
        }
        if (!lake.Has(plan.Name))
            return Results.Problem($"{plan.Name} is not in the lake yet: the chain writes it.", statusCode: 404);
        if (scenario && !ScenarioLake.Tables.Any(t => lake.SnapshotOf(t, reference) != null))
            return Results.Problem($"No scenario's run is kept as {reference}: it has not run, or was discarded.", statusCode: 404);
        // A scenario's run reads main where it wrote no table of its own: so is it shown.
        if (scenario) reference = lake.Current(plan.Name, reference);

        long? snapshot = lake.SnapshotOf(plan.Name, reference);
        if (snapshot == null && reference != PlanLake.Main)
            return Results.Problem($"{plan.Name} has no {reference}.", statusCode: 404);
        long? calendar = bucket == null ? null : lake.SnapshotOf(PlanCalendar.Name, scenario ? lake.Current(PlanCalendar.Name, @ref!) : reference);
        string etag = $"\"{snapshot ?? 0}-{(day is DateOnly d ? d.ToString("yyyyMMdd") : "all")}{(bucket == null ? "" : $"-{calendar ?? 0}-{bucket}")}\"";
        if (ArrowResult.NotModified(request, etag)) return Results.StatusCode(StatusCodes.Status304NotModified);
        if (bucket == null) return new ArrowResult(lake.Read(plan.Name, day, reference), etag);

        if (calendar == null) return Results.Problem($"{PlanCalendar.Name} has no {reference}: the inventory step writes it.", statusCode: 404);
        using DataFrame days = lake.Read(PlanCalendar.Name, day, scenario ? lake.Current(PlanCalendar.Name, @ref!) : reference);
        if (days.IsEmpty) return Results.Problem($"No calendar was kept for {day:yyyy-MM-dd}: its plan is shown as kept only.", statusCode: 409);
        string[] kept = [.. days.AsQueryable<Kept>().Select(k => k.Granularity).Distinct().ToList()];
        // Kept by partial week, any level adds up from it; kept by another (before partial weeks), only that one.
        bool byPartialWeek = kept is [Buckets.PartialWeek], asKept = kept.Length == 1 && kept[0] == bucket;
        if (!byPartialWeek && !asKept)
            return Results.Problem($"The plan of {day:yyyy-MM-dd} was kept by {string.Join(", ", kept)}: it is shown by that, not by {bucket}.", statusCode: 409);
        using DataFrame moves = lake.Read(plan.Name, day, reference);
        return new ArrowResult(InventoryPlan.InBuckets(moves.AsQueryable<InventoryMove>(), days.AsQueryable<CalendarDay>(), bucket!).ToDataFrame(), etag);
    }
}
