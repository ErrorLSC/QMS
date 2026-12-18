using System.Text.RegularExpressions;
using QMS.Core.Storage;

namespace QMS.Api;

/// <summary>The plans in the lake, read by table, day and reference.</summary>
public static partial class Plans
{
    [GeneratedRegex(@"^plan-\d{4}-\d{2}-\d{2}$")]
    private static partial Regex TagName();

    /// <summary>
    /// GET /api/plans/{table}?day=yyyy-MM-dd&amp;ref=main|draft|plan-yyyy-MM-dd: a table of the lake as an Arrow stream,
    /// the day's rows (every day's without one) as published (main), in the draft, or as a tagged day was published. The
    /// table is one the lake keeps (<see cref="PlanTables"/>, any case); its ETag is the snapshot read and the day.
    /// </summary>
    public static IResult Get(string table, DateOnly? day, string? @ref, PlanLake lake, HttpRequest request)
    {
        if (PlanTables.All.FirstOrDefault(t => string.Equals(t.Name, table, StringComparison.OrdinalIgnoreCase)) is not PlanTable plan)
            return Results.Problem($"The lake keeps no table {table}: {string.Join(", ", PlanTables.All.Select(t => t.Name))}.", statusCode: 404);
        string reference = @ref ?? PlanLake.Main;
        if (reference != PlanLake.Main && reference != PlanLake.Draft && !TagName().IsMatch(reference))
            return Results.Problem($"ref is {PlanLake.Main}, {PlanLake.Draft} or a day's tag plan-yyyy-MM-dd, not {reference}.", statusCode: 400);
        if (!lake.Has(plan.Name))
            return Results.Problem($"{plan.Name} is not in the lake yet: the chain writes it.", statusCode: 404);

        long? snapshot = lake.SnapshotOf(plan.Name, reference);
        if (snapshot == null && reference != PlanLake.Main)
            return Results.Problem($"{plan.Name} has no {reference}.", statusCode: 404);
        string etag = $"\"{snapshot ?? 0}-{(day is DateOnly d ? d.ToString("yyyyMMdd") : "all")}\"";
        if (ArrowResult.NotModified(request, etag)) return Results.StatusCode(StatusCodes.Status304NotModified);
        return new ArrowResult(lake.Read(plan.Name, day, reference), etag);
    }
}
