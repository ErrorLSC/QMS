namespace QMS.Core.Demand;

/// <summary>
/// A customer order line's priorities: its own (<paramref name="Priority"/>, the ERP's order priority, 1 the most urgent) and
/// its customer's type (<paramref name="CustomerType"/>, CUSTOMER_MASTER.CustomerType), which the planners rank
/// (<see cref="CustomerTypeRank"/>). <paramref name="Ref"/> is the line as pegging names it, "LORD|LLINE". Null where the ERP gives none.
/// </summary>
public sealed record OrderPriority(string Warehouse, string Ref, long? Priority, string? CustomerType);

/// <summary>A customer type's rank, 1 the first served; the planners keep it (<see cref="Decisions.CustomerTypeRanks"/>).</summary>
public sealed record CustomerTypeRank(string CustomerType, long Rank);

/// <summary>A customer order line served after demand of higher priority, though supply would have met it in time by date (<see cref="Pegging.ByPriority"/>).</summary>
public sealed record Preempted(string ITEMNUM, string Warehouse, string Ref);

/// <summary>
/// The Demand Priority settings ([demand_priority]): by what demand within the lead time is served first where supply falls
/// short, key after key (<see cref="Sequence"/>); then the earliest needed. The keys:
/// <list type="bullet">
/// <item><see cref="Commitment"/>: the demand's netting class (<see cref="NettingParams.Priority"/>): what the plan before committed, new orders, the forecast.</item>
/// <item><see cref="Order"/>: the order line's own priority from the ERP, the lowest number first.</item>
/// <item><see cref="Customer"/>: the rank of its customer's type, kept by the planners.</item>
/// </list>
/// A demand without a value at a key (an order line without a priority, a customer type not ranked, the forecast and the
/// transfers, which have neither) comes after all that have one there, and the next key decides between them: where no
/// demand has a value, the key changes nothing. The stock allocated in the ERP is always served first, as it is anonymous
/// (whose orders it holds is not known), and so is a transfer order's allocated part.
/// </summary>
public sealed record DemandPriorityParams
{
    public const string Commitment = "commitment", Order = "order", Customer = "customer";

    public static readonly IReadOnlyList<string> Keys = [Commitment, Order, Customer];

    /// <summary>The keys in the order they decide; by default the netting class alone, as pegging was before the module.</summary>
    public IReadOnlyList<string> Sequence { get; init; } = [Commitment];

    /// <summary>The planners' ranks of the customer types; read from the planners' file, not the settings.</summary>
    public IReadOnlyList<CustomerTypeRank> CustomerRanks { get; init; } = [];

    /// <summary>Refuses a sequence that cannot be used, in the words of the settings.</summary>
    public DemandPriorityParams Checked()
    {
        string[] unknown = [.. Sequence.Where(k => !Keys.Contains(k))];
        if (unknown.Length > 0)
            throw new InvalidDataException($"demand_priority.sequence names {string.Join(", ", unknown.Select(k => $"\"{k}\""))}; the keys: {string.Join(", ", Keys.Select(k => $"\"{k}\""))}.");
        if (Sequence.Distinct().Count() != Sequence.Count) throw new InvalidDataException("demand_priority.sequence names a key twice.");
        if (Sequence.Count == 0) throw new InvalidDataException("demand_priority.sequence needs at least one key.");
        return this;
    }

    /// <summary>
    /// The sort key of a demand by the sequence: one value a key, the lower first, none the last. <paramref name="commitment"/>
    /// is its netting class's place; <paramref name="order"/> and <paramref name="customer"/> its line's priority and its
    /// customer type's rank, null where it has none.
    /// </summary>
    public long[] Rank(long commitment, long? order, long? customer) =>
        [.. Sequence.Select(k => k switch { Commitment => commitment, Order => order ?? long.MaxValue, _ => customer ?? long.MaxValue })];

    /// <summary>Two keys of <see cref="Rank"/> compared key after key.</summary>
    public static readonly IComparer<long[]> ByKeys = Comparer<long[]>.Create((a, b) =>
    {
        for (int i = 0; i < Math.Min(a.Length, b.Length); i++)
            if (a[i] != b[i]) return a[i].CompareTo(b[i]);
        return a.Length.CompareTo(b.Length);
    });
}
