using QMS.Core.Decisions;

namespace QMS.Api;

/// <summary>How the routes say what was refused, and which plan a request was made on.</summary>
internal static class Answers
{
    /// <summary>
    /// The version of a day's plan as it is sent (<c>version</c>) and asked for again (<c>seen</c>), the first part of the
    /// worklist's ETag too: text, as the number is too long for some readers.
    /// </summary>
    public static string Token(long version, DateOnly day) => $"{version}-{day:yyyyMMdd}";

    /// <summary>The plan version a request was made on, for the desks to compare: -1, which none has, where it is not the one published.</summary>
    public static long Seen(string seen, long? version, DateOnly day) => version is long v && seen.Trim().Trim('"').Split('+')[0] == Token(v, day) ? v : -1;

    /// <summary>204 where nothing was refused; 409 where the plan is another since, 404 where there is no such plan or line, 400 where a rule is broken.</summary>
    public static IResult Of(DecisionRefusal? refusal, string? message) => refusal == null && message == null ? Results.NoContent() : Results.Problem(message, statusCode: refusal switch
    {
        DecisionRefusal.Republished => 409,
        DecisionRefusal.NotPublished or DecisionRefusal.NoSuchLine => 404,
        _ => 400,
    });

    public static IResult Wrong(string? why) => Results.Problem(why, statusCode: 400);

    public static IResult None(string what) => Results.Problem(what, statusCode: 404);

    public static IResult Unpublished(DateOnly day) => None($"No published plan exists for {day:yyyy-MM-dd}.");

    /// <summary>What a request left out, named; null where all is there. JSON leaves a field it was not given null, whatever the record says.</summary>
    public static IResult? Missing(params (string Name, object? Value)[] fields)
    {
        string[] missing = [.. fields.Where(f => f.Value is null or "" || f.Value is string s && string.IsNullOrWhiteSpace(s)).Select(f => f.Name)];
        return missing.Length == 0 ? null : Wrong($"Required fields missing: {string.Join(", ", missing)}.");
    }

    public static string? Blank(string? value) => string.IsNullOrWhiteSpace(value) ? null : value.Trim();
}
