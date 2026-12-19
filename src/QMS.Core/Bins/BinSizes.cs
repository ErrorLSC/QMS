namespace QMS.Core.Bins;

/// <summary>
/// What a bin holds: its kind (<see cref="Slotting.Kinds"/>) and the cuboid it is or is a part of, in metres.
/// </summary>
/// <param name="AlongY">The rack runs along Y: the width is measured there, and the depth along X.</param>
/// <param name="Share">The bins that divide the cuboid between them: the slots of a drawer cabinet, the boxes on a shelf.</param>
/// <param name="Measured">Somebody measured it; else it is guessed from where the bins are.</param>
public sealed record BinSize(string WLOC, string Kind, double Width, double Depth, double Height, bool AlongY, int Share, bool Measured)
{
    public double Litres => Width * Depth * Height * 1000 / Share;
}

/// <summary>An item's volume a piece, gross, as ITEM_CARGO estimates it.</summary>
public sealed record PieceVolume(string ITEMNUM, double Litres);

/// <summary>
/// The sizes of a warehouse's bins, guessed from their places: a place is the middle of its bin, so from one to the next is
/// a bin's width, depth or height. What somebody measured or corrected comes before the guess.
/// </summary>
public static class BinSizes
{
    /// <summary>
    /// Metres. No rack's bay is wider than <see cref="Bay"/>: what lies further along is another rack. No bin is deeper
    /// than a pallet, nor wider than a shelf. A drawer cabinet is as high as one reaches into from above.
    /// </summary>
    private const double Bay = 3, Deepest = 1, Widest = 1.8, Cabinet = 1;

    public static Dictionary<string, BinSize> Of(IReadOnlyList<Bin> bins, IReadOnlyList<Decisions.BinMeasure>? measures = null)
    {
        Dictionary<string, Decisions.BinMeasure> known = (measures ?? []).Where(m => bins.Count > 0 && m.Warehouse == bins[0].Warehouse).ToDictionary(m => m.Code);
        Dictionary<string, string> kinds = Slotting.Kinds(bins);
        foreach (Bin b in bins)
            if (known.TryGetValue(b.WLOC, out Decisions.BinMeasure? m) && m.Kind != null)
                kinds[b.WLOC] = m.Kind == Slotting.Rack && b.Z > Slotting.TruckFrom ? Slotting.Above : m.Kind;
        Dictionary<(double, double, double), int> share = bins.GroupBy(b => (b.X, b.Y, b.Z)).ToDictionary(g => g.Key, g => g.Count());
        ILookup<(double, double), double> levels = bins.Select(b => (b.X, b.Y, b.Z)).Distinct().ToLookup(b => (b.X, b.Y), b => b.Z);
        ILookup<double, double> inRow = bins.Select(b => (b.X, b.Y)).Distinct().ToLookup(b => b.Y, b => b.X), inLine = bins.Select(b => (b.X, b.Y)).Distinct().ToLookup(b => b.X, b => b.Y);
        static double? Next(double at, IEnumerable<double> others) => others.Where(o => o != at).Select(o => (double?)Math.Abs(o - at)).Min();

        return bins.ToDictionary(b => b.WLOC, b =>
        {
            string kind = kinds[b.WLOC];
            bool tall = kind is Slotting.Rack or Slotting.Above;
            double? x = Next(b.X, inRow[b.Y]), y = Next(b.Y, inLine[b.X]);
            bool alongY = x is null or > Bay && y != null;
            double? along = alongY ? y : x, across = alongY ? x : y;
            double width = Math.Min(along ?? Widest, Widest), depth = across <= Deepest ? across.Value : tall ? Deepest : Deepest / 2;
            // From the floor to the middle and as much again, unless the next level is nearer.
            double height = Math.Min(2 * b.Z, Next(b.Z, levels[(b.X, b.Y)]) ?? double.MaxValue);
            if (kind == Slotting.Drawer) height = Math.Min(height, Cabinet);
            return known.TryGetValue(b.WLOC, out Decisions.BinMeasure? m) && m is { Width: double w, Depth: double d, Height: double h }
                ? new BinSize(b.WLOC, kind, w, d, h, alongY, 1, true)
                : new(b.WLOC, kind, Math.Round(width, 2), Math.Round(depth, 2), Math.Round(height, 2), alongY, share[(b.X, b.Y, b.Z)], false);
        });
    }

    /// <summary>
    /// Each item's litres a piece, put right by where it lies: what lies in a bin fits it, so where the estimates come to
    /// more than the bin holds (solid parts, heavier for their size than most) they are that much less.
    /// </summary>
    public static Dictionary<string, double> Fitted(IEnumerable<BinStock> stock, IReadOnlyDictionary<string, BinSize> sizes, IReadOnlyDictionary<string, double> litres)
    {
        Dictionary<string, double> less = stock.Where(s => sizes.ContainsKey(s.LOCATION) && litres.ContainsKey(s.ITEMNUM)).GroupBy(s => s.LOCATION)
            .SelectMany(g =>
            {
                double held = g.Sum(s => litres[s.ITEMNUM] * s.QTYOH), part = held > 0 ? Math.Min(sizes[g.Key].Litres / held, 1) : 1;
                return g.Select(s => (s.ITEMNUM, Part: part));
            })
            .GroupBy(x => x.ITEMNUM).ToDictionary(g => g.Key, g => g.Min(x => x.Part));
        return litres.ToDictionary(l => l.Key, l => l.Value * less.GetValueOrDefault(l.Key, 1));
    }
}

/// <summary>The room in the bins, as goods go in and out. What has no volume on file takes none, and fits anywhere.</summary>
internal sealed class Room
{
    /// <summary>Of a bin shared by several items, the part that can be filled and still be picked from; goods alone may fill theirs.</summary>
    private const double Usable = 0.8;

    private readonly IReadOnlyDictionary<string, BinSize> _sizes;
    private readonly IReadOnlyDictionary<string, double> _litres;
    private readonly Dictionary<string, double> _used;

    public Room(BinMap map)
    {
        _sizes = map.Sizes ?? new Dictionary<string, BinSize>();
        _litres = map.Litres ?? new Dictionary<string, double>();
        _used = map.Stock.GroupBy(s => s.LOCATION).ToDictionary(g => g.Key, g => g.Sum(s => Of(s.ITEMNUM) * s.QTYOH));
    }

    public double Of(string item) => _litres.GetValueOrDefault(item);

    public double Of(HomedItem item) => Of(item.ITEMNUM) * Math.Max(item.Quantity, 1);

    public double Used(string bin) => _used.GetValueOrDefault(bin);

    public void Put(string bin, double litres) => _used[bin] = Math.Max(Used(bin) + litres, 0);

    public double? Holds(string bin) => _sizes.TryGetValue(bin, out BinSize? size) ? size.Litres : null;

    /// <summary>Whether a bin takes so many litres more, with <paramref name="alone"/> nothing else in it, once <paramref name="leaving"/> litres have gone.</summary>
    public bool Fits(string bin, double litres, bool alone, double leaving = 0) =>
        litres <= 0 || Holds(bin) is not double holds || (alone ? litres <= holds : Math.Max(Used(bin) - leaving, 0) + litres <= Usable * holds);
}
