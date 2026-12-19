namespace QMS.Core.Bins;

/// <summary>
/// An item in use with no home bin: in stock somewhere, ordered by customers within the year or on its way; what a piece
/// weighs (null: not known), its business line and product group.
/// </summary>
/// <param name="Lies">The code it is at home at where that stands for the floor; null: nowhere.</param>
public sealed record PlacelessItem(string ITEMNUM, string? IDESC, double? Kg, string? Line, string? Pgc, double Quantity, double OnOrder, long OrdersYear,
    string? Lies = null);

/// <summary>
/// A bin an item may go to: its kind (<see cref="Slotting.Kinds"/>), the items there already, the share of the goods alike
/// that lie in bins of its kind, and how far it is from the most alike, in metres.
/// </summary>
/// <param name="Full">How full the bin is with it, of what it holds; null where the volume is not known.</param>
/// <param name="Fits">It takes all the pieces.</param>
public sealed record BinChoice(string WLOC, string Kind, int Residents, double Share, double Metres, double? Full = null, bool Fits = true);

/// <summary>Where an item may go, the best first, and the items most like it that say so.</summary>
public sealed record Placing(PlacelessItem Item, IReadOnlyList<BinChoice> Choices, IReadOnlyList<HomedItem> Alike);

/// <summary>
/// Where goods without a bin may go: near what is like them. No measure of goods is on file, but the storekeepers put
/// goods where they fit: the bins of the items alike by business line, product group, name and weight say what kind of
/// bin suits, and where it is.
/// </summary>
/// <remarks>
/// Light goods go where no forklift is needed (<see cref="Slotting"/>); heavy ones into the tall racks whatever the goods
/// alike do, the shelves being for small goods, and there above the first level where as much lies already. An item of
/// which nothing is on file gets no advice. A bin takes another item while it holds fewer than the fuller tenth of its kind do, and
/// while there is room (<see cref="BinSizes"/>): the pieces in stock and on order, as big for their weight as the goods
/// alike. Goods too big for the bins of those alike go into the racks; where no bin takes all, the roomiest are named.
/// Both sizes are estimates, to be seen on the spot: so several bins are named.
/// </remarks>
public sealed class PutAway
{
    /// <summary>How many of the items alike say what kind of bin suits, how many of them where, and the bins named.</summary>
    private const int Kindred = 15, Nearest = 5, Named = 3;

    /// <summary>A kind of bin is named from this share of the items alike on.</summary>
    private const double Enough = 0.2;

    private readonly double _lift;
    private readonly IReadOnlyList<HomedItem> _homes;
    private readonly Dictionary<string, Bin> _bins;
    private readonly Dictionary<string, string> _kinds;
    private readonly Dictionary<string, List<string?>> _lines;
    private readonly Dictionary<string, int> _limits;
    private readonly Dictionary<double, double> _borne;
    private readonly HashSet<string> _taken;
    private readonly Bin? _pick;
    private readonly Room _room;

    /// <param name="taken">Bins promised to others (<see cref="SlotPlan.Moves"/>), which are not named.</param>
    public PutAway(BinMap map, double liftKg = Slotting.LiftKg, IEnumerable<string>? taken = null)
    {
        _lift = liftKg;
        _pick = map.Bins.FirstOrDefault(b => b.WLTYP == BinMap.PickingPoint);
        _bins = map.Bins.Where(b => b != _pick).ToDictionary(b => b.WLOC);
        _kinds = map.Kinds();
        _room = new(map);
        _homes = [.. map.Homes.Where(h => _bins.ContainsKey(h.WLOC))];
        _taken = [.. taken ?? []];
        _lines = _bins.Keys.ToDictionary(b => b, _ => new List<string?>());
        foreach (var (bin, _, line) in _homes.Select(h => (h.WLOC, h.ITEMNUM, h.Line)).Union(map.Stock.Where(s => _bins.ContainsKey(s.LOCATION)).Select(s => (s.LOCATION, s.ITEMNUM, s.Line))).DistinctBy(x => (x.Item1, x.Item2)))
            _lines[bin].Add(line);
        _limits = Slotting.Limits(_kinds, _lines.ToDictionary(x => x.Key, x => x.Value.Count));
        _borne = Slotting.Borne(_homes, _bins, _kinds);
    }

    /// <summary>The choices for one item, as the warehouse is.</summary>
    public Placing Of(PlacelessItem item) => Find(item).Placing;

    private (Placing Placing, double Litres) Find(PlacelessItem item)
    {
        if (item.Kg is not > 0 && string.IsNullOrWhiteSpace(item.IDESC) && string.IsNullOrWhiteSpace(item.Line)) return (new(item, [], []), 0);
        bool light = item.Kg is not > 0 || item.Kg <= _lift;
        List<(HomedItem Home, double Unlike)> alike = [.. _homes.Where(h => h.ITEMNUM != item.ITEMNUM).Select(h => (h, Unlike(item, h))).OrderBy(x => x.Item2).ThenBy(x => x.h.ITEMNUM, StringComparer.Ordinal).Take(Kindred)];
        if (alike.Count == 0) return (new(item, [], []), 0);
        double Weight(double unlike) => 1 / (0.3 + unlike);
        double all = alike.Sum(a => Weight(a.Unlike));
        // The racks' level is the rules' to say, not the likes'.
        Dictionary<string, double> shares = alike.GroupBy(a => _kinds[a.Home.WLOC] is Slotting.Rack or Slotting.Above ? (light ? Slotting.Rack : Slotting.Above) : _kinds[a.Home.WLOC])
            .ToDictionary(g => g.Key, g => g.Sum(a => Weight(a.Unlike)) / all);
        if (!light) shares = new() { [Slotting.Above] = 1, [Slotting.Rack] = 0.5 }; // below where nothing above takes them
        var near = alike.Take(Nearest).Select(a => (Bin: _bins[a.Home.WLOC], Weight: Weight(a.Unlike))).ToList();
        double nearAll = near.Sum(n => n.Weight), load = (item.Kg ?? 0) * Math.Max(item.Quantity + item.OnOrder, 1);
        // As big for its weight as those alike, by the middle one; its own estimate where they have none.
        List<double> perKg = [.. alike.Where(a => a.Home.Kg > 0 && _room.Of(a.Home.ITEMNUM) > 0).Select(a => _room.Of(a.Home.ITEMNUM) / a.Home.Kg!.Value).Order()];
        double litres = (item.Kg > 0 && perKg.Count > 0 ? item.Kg.Value * perKg[perKg.Count / 2] : _room.Of(item.ITEMNUM)) * Math.Max(item.Quantity + item.OnOrder, 1);
        List<BinChoice> ranked = Ranked(shares, fit: true);
        if (ranked.Count == 0 && light) ranked = Ranked(new() { [Slotting.Rack] = 1 }, fit: true);
        if (ranked.Count == 0)
            ranked = [.. new[] { shares, new() { [Slotting.Rack] = 1 } }.SelectMany(s => Ranked(s, fit: false)).DistinctBy(c => c.WLOC).OrderBy(c => c.Full ?? 0).ThenBy(c => c.WLOC, StringComparer.Ordinal)];

        List<BinChoice> Ranked(Dictionary<string, double> shares, bool fit) => [.. (
            from b in _bins.Values
            let kind = _kinds[b.WLOC]
            where shares.GetValueOrDefault(kind) >= Enough && !_taken.Contains(b.WLOC)
            let there = _lines[b.WLOC]
            where there.Count < _limits[kind] && (kind != Slotting.Above || load <= _borne.GetValueOrDefault(b.Z, -1))
            let fits = _room.Fits(b.WLOC, litres, alone: there.Count == 0)
            where fits || !fit
            let metres = near.Sum(n => n.Weight * Slotting.Apart(b, n.Bin)) / nearAll
            // In metres all: a less likely kind, goods of other lines only, each item there already, and the way for what is picked often.
            let cost = metres + 10 * (1 - shares[kind]) + (there.Count > 0 && !there.Contains(item.Line) ? 4 : 0) + 2.0 * there.Count / _limits[kind]
                + (_pick != null && item.OrdersYear >= Slotting.Often ? 0.2 * Slotting.Apart(b, _pick) : 0)
            orderby cost, b.WLOC
            select new BinChoice(b.WLOC, kind, there.Count, shares[kind], Math.Round(metres, 1),
                litres > 0 && _room.Holds(b.WLOC) is double holds ? (_room.Used(b.WLOC) + litres) / holds : null, fits))];
        // The last is of another kind where one is likely: the kind is the surest to be wrong.
        List<BinChoice> named = [.. ranked.Take(Named)];
        if (named.Count == Named && named[0].Fits && named.Select(c => c.Kind).Distinct().Count() == 1 && ranked.FirstOrDefault(c => c.Kind != named[0].Kind) is BinChoice other) named[^1] = other;
        return (new(item, named, [.. alike.Take(Nearest).Select(a => a.Home)]), litres);
    }

    /// <summary>The choices for several, one after another: each first choice is taken as made for those after it.</summary>
    public List<Placing> All(IEnumerable<PlacelessItem> items)
    {
        List<Placing> placed = [];
        foreach (PlacelessItem item in items)
        {
            (Placing found, double litres) = Find(item);
            placed.Add(found);
            if (found.Choices.Count == 0) continue;
            _lines[found.Choices[0].WLOC].Add(item.Line);
            _room.Put(found.Choices[0].WLOC, litres);
        }
        return placed;
    }

    /// <summary>How unlike two items are: weight by its ratio, then the line, the group and the first word of the name. A weight not known counts as one like any other.</summary>
    private static double Unlike(PlacelessItem a, HomedItem b) =>
        (a.Kg > 0 && b.Kg > 0 ? Math.Abs(Math.Log(a.Kg.Value / b.Kg.Value)) : 1) + (a.Line == b.Line ? 0 : 2) + (a.Pgc == b.Pgc ? 0 : 1) + (Word(a.IDESC) == Word(b.IDESC) ? 0 : 1);

    private static string Word(string? name) => name?.Split([' ', ',', '.', '-', '/'], StringSplitOptions.RemoveEmptyEntries).FirstOrDefault()?.ToUpperInvariant() ?? "";
}
