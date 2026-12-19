namespace QMS.Mock;

/// <summary>
/// What to make: the days the tables cover, how many items (1: a spare-parts warehouse of some 4,000 items in use), and the
/// seed. The same settings make the same data, whatever the day they are made on.
/// </summary>
/// <param name="AsOf">The last day: the tables are as the ERP would have them that evening.</param>
public sealed record MockSettings(DateOnly From, DateOnly AsOf, double Scale = 1, int Seed = 2026)
{
    public static readonly MockSettings Default = new(new(2025, 1, 1), new(2026, 12, 31));

    /// <summary>The business runs this long before the first day, for orders to be on their way and stock to have settled.</summary>
    internal const int WarmUpDays = 184;

    internal DateOnly Start => From.AddDays(-WarmUpDays);

    internal int Count(int whole) => Math.Max(1, (int)Math.Round(whole * Scale));
}
