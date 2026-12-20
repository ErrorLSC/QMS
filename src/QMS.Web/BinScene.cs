using QMS.Core.Bins;

namespace QMS.Web;

/// <summary>A place on the map: the bins of a drawer share one.</summary>
/// <param name="Wide">How far it reaches along X, along Y and up, metres.</param>
public sealed record BinPlace(double X, double Y, double Z, IReadOnlyList<string> Bins, double Wide, double Deep, double High);

/// <summary>The bins of a kind: how many, how many of them empty, what they hold and what lies in them, litres.</summary>
public sealed record KindRow(string Kind, int Bins, int Free, double Litres, double Used);

/// <summary>Items ordered together.</summary>
/// <param name="Spread">How far they lie from their middle on average, metres.</param>
public sealed record ItemGroup(int Id, string Name, IReadOnlyList<PickedItem> Items, double Spread);

/// <summary>A business line: what it has in stock, where, and its picks. The name is empty where the item has none.</summary>
public sealed record LineRow(string Name, int Items, IReadOnlyList<int> Places, double Value, long Picks);

/// <summary>A warehouse's map as the page draws it: the bins as places, by their number, and what lies and is picked in each.</summary>
public sealed class BinScene
{
    /// <summary>The lines told apart by colour, those worth most in stock: more than three cannot be by everyone.</summary>
    public const int Told = 3;

    private readonly Dictionary<string, string?> _names;

    public BinScene(BinMap map)
    {
        Map = map;
        // Bins of a drawer share a place: one box for all.
        Places = [.. Map.Bins.GroupBy(b => (b.X, b.Y, b.Z)).Select(g =>
        {
            // The picking point has no size: a small box.
            BinSize? s = Map.Sizes?.GetValueOrDefault(g.First().WLOC);
            return new BinPlace(g.Key.X, g.Key.Y, g.Key.Z, [.. g.Select(b => b.WLOC)], s == null ? 0.5 : s.AlongY ? s.Depth : s.Width, s == null ? 0.5 : s.AlongY ? s.Width : s.Depth, s?.Height ?? 0.5);
        })];
        LitresIn = Map.Stock.GroupBy(s => s.LOCATION).ToDictionary(g => g.Key, g => g.Sum(s => (Map.Litres?.GetValueOrDefault(s.ITEMNUM) ?? 0) * s.QTYOH));
        Kinds =
        [
            .. from s in Map.Sizes?.Values ?? []
               group s by s.Kind into g
               orderby g.Sum(s => s.Litres) descending
               select new KindRow(g.Key, g.Count(), g.Count(s => !Map.Stock.Any(i => i.LOCATION == s.WLOC)), g.Sum(s => s.Litres), g.Sum(s => LitresIn.GetValueOrDefault(s.WLOC))),
        ];
        At = Places.SelectMany((p, i) => p.Bins.Select(b => (b, i))).ToDictionary(x => x.b, x => x.i);
        Used = [.. Map.Stock.Select(s => s.LOCATION)];
        StockAt = Map.Stock.ToLookup(s => At[s.LOCATION]);
        HomeAt = Map.Items.Where(i => i.WLOC != null).ToLookup(i => At[i.WLOC!]);
        Items = Map.Items.ToDictionary(i => i.ITEMNUM);
        _names = Map.Stock.Select(s => (s.ITEMNUM, Name: s.ITEMDESC)).Concat(Map.Items.Select(i => (i.ITEMNUM, Name: i.IDESC))).Concat(Map.Homes.Select(h => (h.ITEMNUM, Name: h.IDESC)))
            .Concat(Map.Placeless.Select(p => (p.ITEMNUM, Name: p.IDESC))).Where(n => n.Name != null).DistinctBy(n => n.ITEMNUM).ToDictionary(n => n.ITEMNUM, n => n.Name);
        Lines =
        [
            .. from name in Map.Stock.Select(s => s.Line ?? "").Union(Map.Items.Select(i => i.Line ?? ""))
               let stock = Map.Stock.Where(s => (s.Line ?? "") == name).ToList()
               let value = stock.Sum(s => s.STOCKVAL)
               orderby value descending, name
               select new LineRow(name, stock.Select(s => s.ITEMNUM).Distinct().Count(), [.. stock.Select(s => At[s.LOCATION]).Distinct()], value,
                   Map.Items.Where(i => (i.Line ?? "") == name).Sum(i => i.Picks)),
        ];
        Groups =
        [
            .. from i in Map.Items
               where i.Group != null
               group i by i.Group!.Value into g
               orderby g.Key
               let items = g.ToList()
               let spots = items.Where(i => i.WLOC != null).Select(i => Places[At[i.WLOC!]]).ToList()
               let x = spots.Select(p => p.X).DefaultIfEmpty().Average()
               let y = spots.Select(p => p.Y).DefaultIfEmpty().Average()
               select new ItemGroup(g.Key, string.Join(", ", items.Take(3).Select(i => i.IDESC ?? i.ITEMNUM)), items,
                   spots.Select(p => Math.Sqrt((p.X - x) * (p.X - x) + (p.Y - y) * (p.Y - y))).DefaultIfEmpty().Average()),
        ];
    }

    public BinMap Map { get; }

    public IReadOnlyList<BinPlace> Places { get; }

    /// <summary>The place of each bin.</summary>
    public Dictionary<string, int> At { get; }

    /// <summary>The bins with stock.</summary>
    public HashSet<string> Used { get; }

    /// <summary>The litres in each bin.</summary>
    public Dictionary<string, double> LitresIn { get; }

    public IReadOnlyList<KindRow> Kinds { get; }

    /// <summary>By place, what lies there, and the items at home there.</summary>
    public ILookup<int, BinStock> StockAt { get; }

    public ILookup<int, PickedItem> HomeAt { get; }

    public Dictionary<string, PickedItem> Items { get; }

    public List<LineRow> Lines { get; }

    public IReadOnlyList<ItemGroup> Groups { get; }

    public string? NameOf(string item) => _names.GetValueOrDefault(item);

    public string Name(string item) => Items.GetValueOrDefault(item)?.IDESC ?? "";

    /// <summary>The colour a line is told by, the last for all the others.</summary>
    public int Slot(string line) => Math.Min(Lines.FindIndex(l => l.Name == line), Told);

    /// <summary>What the bins of a place hold, litres.</summary>
    public double Room(int p) => Places[p].Bins.Sum(b => Map.Sizes?.GetValueOrDefault(b)?.Litres ?? 0);

    /// <summary>How full the bins of a place are, all together.</summary>
    public double Full(int p) => Places[p].Bins.Sum(b => LitresIn.GetValueOrDefault(b)) / Math.Max(Room(p), 1e-9);

    /// <summary>The lines with stock in a place, the one worth most first.</summary>
    public List<string> Here(int p) => [.. StockAt[p].GroupBy(s => s.Line ?? "").OrderByDescending(g => g.Sum(s => s.STOCKVAL)).ThenBy(g => g.Key, StringComparer.Ordinal).Select(g => g.Key)];

    /// <summary>The places with stock of more than one line.</summary>
    public List<int> Shared() => [.. StockAt.Where(p => p.Select(s => s.Line ?? "").Distinct().Count() > 1).Select(p => p.Key)];

    /// <summary>Picked often, and out of reach without a forklift.</summary>
    public List<PickedItem> High() => [.. Map.Items.Where(i => i.Class == "A" && i.WLOC != null && Places[At[i.WLOC]].Z > Slotting.TruckFrom).Take(12)];

    /// <summary>Where an item is: its home bin, and every bin it lies in.</summary>
    public IEnumerable<int> Of(string item) => Map.Stock.Where(s => s.ITEMNUM == item).Select(s => At[s.LOCATION])
        .Concat(Items.TryGetValue(item, out PickedItem? i) && i.WLOC != null ? [At[i.WLOC]] : []);

    /// <summary>The places of the items and bins a text finds: in an item's number or description, or as a bin's beginning.</summary>
    public IEnumerable<int> Find(string text)
    {
        bool Has(string? s) => s?.Contains(text, StringComparison.OrdinalIgnoreCase) == true;
        return Map.Stock.Where(s => Has(s.ITEMNUM) || Has(s.ITEMDESC)).Select(s => At[s.LOCATION])
            .Concat(Map.Items.Where(i => i.WLOC != null && (Has(i.ITEMNUM) || Has(i.IDESC))).Select(i => At[i.WLOC!]))
            .Concat(Map.Bins.Where(b => b.WLOC.StartsWith(text, StringComparison.OrdinalIgnoreCase)).Select(b => At[b.WLOC]));
    }
}
