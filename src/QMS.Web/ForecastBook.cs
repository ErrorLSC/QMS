using QMS.Core.Scenarios;

namespace QMS.Web;

/// <summary>A planner's forecast with how it did: its months that are over, what a piece costs, and whether more are to come.</summary>
/// <param name="Reason">Why it was entered, as the list of reasons has it.</param>
public sealed record ScoredForecast(long Id, ForecastEntry Entry, string Scenario, string Why, string Reason, ForecastScore Score, double? Cost, bool Running)
{
    /// <summary>What the pieces nearer or farther than the history are worth; null where the ERP has no cost.</summary>
    public double? Worth => Cost * Score.Gain;

    /// <summary>Where its numbers come from.</summary>
    public string Source => Entry.Basis?.Method switch
    {
        Core.Demand.ForecastBasis.Like => "Based on a similar item",
        Core.Demand.ForecastBasis.Total => "Total quantity, distributed",
        Core.Demand.ForecastBasis.ByMethod => "Alternative statistical model",
        _ => "Manual entry",
    };
}

/// <summary>Forecasts of one kind together.</summary>
public sealed record ScoreLine(string Of, int Forecasts, int Better, int Same, int Worse, double Worth);

/// <summary>The planners' forecasts that have a month over, and what they say together.</summary>
public sealed record ForecastBook(IReadOnlyList<ScoredForecast> Forecasts, int Waiting)
{
    /// <summary>With fewer compared, what they say together is chance.</summary>
    public const int Few = 10;

    /// <summary>Those there is a history's forecast to compare with.</summary>
    public IReadOnlyList<ScoredForecast> Compared { get; } = [.. Forecasts.Where(f => f.Score.Verdict is ForecastVerdict.Better or ForecastVerdict.Same or ForecastVerdict.Worse)];

    public static string Named(ForecastVerdict verdict) => verdict switch
    {
        ForecastVerdict.Better => "Better",
        ForecastVerdict.Same => "Neutral",
        ForecastVerdict.Worse => "Worse",
        ForecastVerdict.New => "New product",
        _ => "Not comparable",
    };

    public List<ScoreLine> By(Func<ScoredForecast, string> kind) =>
        [.. Compared.GroupBy(kind).Select(g => Line(g.Key, [.. g])).OrderByDescending(l => l.Forecasts).ThenBy(l => l.Of, StringComparer.Ordinal)];

    public ScoreLine All => Line("All", Compared);

    private static ScoreLine Line(string of, IReadOnlyCollection<ScoredForecast> f)
    {
        int Of(ForecastVerdict v) => f.Count(x => x.Score.Verdict == v);
        return new(of, f.Count, Of(ForecastVerdict.Better), Of(ForecastVerdict.Same), Of(ForecastVerdict.Worse), f.Sum(x => x.Worth ?? 0));
    }
}
