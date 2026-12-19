using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Core.Bins;

/// <summary>A bin of a warehouse (ILM) and where it is, in metres; its kind (<see cref="BinMap.PickingPoint"/>, or nothing).</summary>
public sealed record Bin(string Warehouse, string WLOC, double X, double Y, double Z, string? WLTYP = null);

/// <summary>An item at home in a bin, in stock or picked within the year: what a piece weighs (null: not known), the pieces in the warehouse, and the orders of the year it was on; its business line (IIM.CXPPLC) and product group (PGC).</summary>
public sealed record HomedItem(string ITEMNUM, string? IDESC, string WLOC, double? Kg, double Quantity, long OrdersYear,
    string? Line = null, string? Pgc = null);

/// <summary>An item's home bin (IWI.WLOC), where it is picked from.</summary>
public sealed record HomeBin(string ITEMNUM, string WLOC, double X, double Y, double Z);

/// <summary>What lies in a bin (STKOH), and the item's business line (IIM.CXPPLC).</summary>
public sealed record BinStock(string LOCATION, string ITEMNUM, string? ITEMDESC, double QTYOH, double STOCKVAL, string? Line = null);

/// <summary>An item picked: its home bin (IWI.WLOC; null where it has none on the map), the order lines it was picked for, and its class by them.</summary>
/// <param name="Class">A: the items that make up the first 80 in 100 of the picks; B: to 95; C: the rest.</param>
/// <param name="Group">The items it is ordered with (<see cref="Communities"/>), the largest group 0; null: in none.</param>
public sealed record PickedItem(string ITEMNUM, string? IDESC, string? WLOC, long Picks, string Class, int? Group, string? Line = null);

/// <summary>Two items on the same orders, how often, and the metres between their home bins on the floor (null: one has none).</summary>
public sealed record ItemPair(string A, string B, long Orders, double? Metres);

/// <summary>
/// A warehouse by its bins: what lies in each, how often each item is picked, and which items are ordered together, for
/// the stock to be seen where it is and what goes together to be put together.
/// </summary>
/// <remarks>
/// A pick is an order line of a positive quantity (<see cref="Sources.Orders"/>: no kit receipts, a changed line once) of
/// the <see cref="PickMonths"/> months to the day; a pair counts the orders of the <see cref="PairMonths"/> months that
/// hold both items, from <see cref="PairOrders"/> on.
/// </remarks>
/// <param name="Placeless">The items in use without a home bin, what is in stock first, then what is on its way, the most ordered before.</param>
/// <param name="OffTheMap">The items in use at home in a bin whose place is not known: not on the map, but not without a place.</param>
/// <param name="Sizes">What each bin holds (<see cref="BinSizes"/>), but for the picking point; null: not asked.</param>
/// <param name="Litres">What a piece of each item takes up, put right by the bins it lies in (<see cref="BinSizes.Fitted"/>); null: not known.</param>
/// <param name="HomeOf">The home bin of every item that has one on the map, in use or not.</param>
public sealed record BinMap(DateOnly Day, string Warehouse, IReadOnlyList<Bin> Bins, IReadOnlyList<BinStock> Stock, IReadOnlyList<PickedItem> Items, IReadOnlyList<ItemPair> Pairs,
    IReadOnlyList<HomedItem> Homes, IReadOnlyList<BinMap.OnOrder> Orders, IReadOnlyList<PlacelessItem> Placeless, int OffTheMap,
    IReadOnlyDictionary<string, BinSize>? Sizes = null, IReadOnlyDictionary<string, double>? Litres = null, IReadOnlyDictionary<string, string>? HomeOf = null)
{
    /// <summary>The kind (ILM.WLTYP) of the place orders are picked from and brought to.</summary>
    public const string PickingPoint = "P";

    public const int PickMonths = 6, PairMonths = 12, PairOrders = 5;

    private sealed record Home(string ITEMNUM, string Warehouse, string? WLOC);

    private sealed record Located(string Warehouse, string LOCATION, string ITEMNUM, string? ITEMDESC, double? QTYOH, double? STOCKVAL);

    private sealed record Coming(string ITEMNUM, string Warehouse, double? RemainingQty);

    private sealed record Awaited(string ITEMNUM, double Quantity);

    /// <summary>An item on an order.</summary>
    public sealed record OnOrder(string Order, string ITEMNUM);

    public sealed record Together(string A, string B, long Orders);

    public sealed record Picks(string ITEMNUM, string? IDESC, string? WLOC, long Count, string? Line);

    /// <summary>Each bin's kind, as measured or guessed, but for the picking point's.</summary>
    internal Dictionary<string, string> Kinds() => Sizes?.ToDictionary(s => s.Key, s => s.Value.Kind) ?? Slotting.Kinds([.. Bins.Where(b => b.WLTYP != PickingPoint)]);

    /// <summary>The warehouses with bins of known places.</summary>
    public static List<string> Warehouses(ITableStore store)
    {
        using DataFrame bins = store.Read("ILM", "Warehouse", "WLOC", "X", "Y", "Z", "WLTYP");
        return [.. bins.AsQueryable<Bin>().Select(b => b.Warehouse).Distinct().ToList().Order(StringComparer.Ordinal)];
    }

    /// <param name="codes">The bin codes that are no bins (<see cref="Decisions.BinCodes"/>): goods at home there are without a place.</param>
    /// <param name="measures">What somebody measured of the bins.</param>
    /// <param name="litres">What a piece of each item takes up, estimated (ITEM_CARGO); null: not known.</param>
    public static BinMap Of(ITableStore store, string warehouse, DateOnly day, IReadOnlyList<Decisions.BinCode>? codes = null,
        IReadOnlyList<Decisions.BinMeasure>? measures = null, IReadOnlyDictionary<string, double>? litres = null)
    {
        using Sources source = new(store);
        IQueryable<Bin> places = source.Table("ILM", "Warehouse", "WLOC", "X", "Y", "Z", "WLTYP").AsQueryable<Bin>().Where(b => b.Warehouse == warehouse);
        List<Bin> bins = places.OrderBy(b => b.WLOC).ToList();
        List<BinStock> stock = (
            from s in source.Table("STKOH", "Warehouse", "LOCATION", "ITEMNUM", "ITEMDESC", "QTYOH", "STOCKVAL").AsQueryable<Located>()
            where s.Warehouse == warehouse && s.QTYOH > 0
            join b in places on s.LOCATION equals b.WLOC
            join n in source.Descriptions() on s.ITEMNUM equals n.ITEMNUM into named
            from n in named.DefaultIfEmpty()
            orderby s.LOCATION, s.ITEMNUM
            select new BinStock(s.LOCATION, s.ITEMNUM, s.ITEMDESC, s.QTYOH ?? 0, s.STOCKVAL ?? 0, n == null ? null : n.CXPPLC)).ToList();

        IQueryable<OrderLine> lines = source.Orders().Where(l => l.Warehouse == warehouse && l.LQORD > 0 && l.Ordered <= day);
        IQueryable<HomeBin> home =
            from h in source.Table("IWI", "ITEMNUM", "Warehouse", "WLOC").AsQueryable<Home>()
            where h.Warehouse == warehouse
            join b in places on h.WLOC equals b.WLOC
            select new HomeBin(h.ITEMNUM, b.WLOC, b.X, b.Y, b.Z);
        List<Picks> picks = Picked(lines.Where(l => l.Ordered > day.AddMonths(-PickMonths)), home, source.Descriptions()).ToList();

        // Read twice by the join: materialized once.
        using DataFrame onOrders = lines.Where(l => l.Ordered > day.AddMonths(-PairMonths)).Select(l => new OnOrder(l.LORD, l.ITEMNUM)).Distinct().ToDataFrame();
        // Each pair comes both ways round: one is kept.
        List<Together> together = [.. Pairings(onOrders.AsQueryable<OnOrder>()).ToList().Where(p => string.CompareOrdinal(p.A, p.B) < 0)];
        Dictionary<string, int> groups = Communities.Of(together.Select(p => (p.A, p.B, (double)p.Orders)));
        Dictionary<string, HomeBin> at = home.ToList().DistinctBy(h => h.ITEMNUM).ToDictionary(h => h.ITEMNUM);

        List<OnOrder> orders = onOrders.AsQueryable<OnOrder>().ToList();
        Dictionary<string, long> year = orders.GroupBy(o => o.ITEMNUM).ToDictionary(g => g.Key, g => g.LongCount());
        Dictionary<string, double> held = stock.GroupBy(s => s.ITEMNUM).ToDictionary(g => g.Key, g => g.Sum(s => s.QTYOH));
        Dictionary<string, Fcl.ItemGoods> goods = source.Goods().ToList().DistinctBy(n => n.ITEMNUM).ToDictionary(n => n.ITEMNUM);
        Dictionary<string, double> coming = (
            from p in source.Table("PO_INTRANSIT_RAW", "ITEMNUM", "Warehouse", "RemainingQty").AsQueryable<Coming>()
            where p.Warehouse == warehouse && p.RemainingQty > 0
            group p by p.ITEMNUM into g
            select new Awaited(g.Key, g.Sum(p => p.RemainingQty ?? 0))).ToList().ToDictionary(p => p.ITEMNUM, p => p.Quantity);
        // The bin the ERP names for each, on the map or not.
        Dictionary<string, string> assigned = source.Table("IWI", "ITEMNUM", "Warehouse", "WLOC").AsQueryable<Home>().Where(h => h.Warehouse == warehouse).ToList()
            .Where(h => !string.IsNullOrWhiteSpace(h.WLOC)).DistinctBy(h => h.ITEMNUM).ToDictionary(h => h.ITEMNUM, h => h.WLOC!);
        Dictionary<string, string> noBins = (codes ?? []).Where(c => c.Warehouse == warehouse).ToDictionary(c => c.Code, c => c.Meaning);
        bool Placed(string item) => assigned.TryGetValue(item, out string? bin) && !noBins.ContainsKey(bin.Trim());
        // All of it, what lies off the map too.
        Dictionary<string, double> everywhere = (
            from s in source.Table("STKOH", "Warehouse", "LOCATION", "ITEMNUM", "ITEMDESC", "QTYOH", "STOCKVAL").AsQueryable<Located>()
            where s.Warehouse == warehouse && s.QTYOH > 0
            group s by s.ITEMNUM into g
            select new Awaited(g.Key, g.Sum(s => s.QTYOH ?? 0))).ToList().ToDictionary(s => s.ITEMNUM, s => s.Quantity);
        List<string> elsewhere = [.. everywhere.Keys.Union(year.Keys).Union(coming.Keys).Where(i => !at.ContainsKey(i))];

        Dictionary<string, BinSize> sizes = BinSizes.Of([.. bins.Where(b => b.WLTYP != PickingPoint)], measures);

        List<PickedItem> items = [];
        double all = picks.Sum(p => p.Count), before = 0; // a running share: a sequence
        foreach (Picks p in picks)
        {
            items.Add(new(p.ITEMNUM, p.IDESC, p.WLOC, p.Count, before < 0.8 * all ? "A" : before < 0.95 * all ? "B" : "C", groups.TryGetValue(p.ITEMNUM, out int g) ? g : null, p.Line));
            before += p.Count;
        }
        return new(day, warehouse, bins, stock, items,
        [
            .. from p in together
               let metres = at.TryGetValue(p.A, out HomeBin? a) && at.TryGetValue(p.B, out HomeBin? b) ? Math.Round(Math.Sqrt((a.X - b.X) * (a.X - b.X) + (a.Y - b.Y) * (a.Y - b.Y)), 1) : (double?)null
               orderby p.Orders * (metres ?? 0) descending, p.Orders descending, p.A, p.B
               select new ItemPair(p.A, p.B, p.Orders, metres),
        ],
        [
            .. from h in at.Values
               let pieces = held.GetValueOrDefault(h.ITEMNUM)
               let picked = year.GetValueOrDefault(h.ITEMNUM)
               where pieces > 0 || picked > 0
               orderby h.ITEMNUM
               let g = goods.GetValueOrDefault(h.ITEMNUM)
               select new HomedItem(h.ITEMNUM, g?.IDESC, h.WLOC, g?.NETWEIGHT_KG, pieces, picked, g?.CXPPLC, g?.PGC),
        ], orders,
        [
            .. from i in elsewhere
               where !Placed(i)
               let g = goods.GetValueOrDefault(i)
               let pieces = everywhere.GetValueOrDefault(i)
               let lies = assigned.GetValueOrDefault(i)?.Trim()
               let awaited = coming.GetValueOrDefault(i)
               orderby pieces > 0 ? 0 : awaited > 0 ? 1 : 2, year.GetValueOrDefault(i) descending, i
               select new PlacelessItem(i, g?.IDESC, g?.NETWEIGHT_KG, g?.CXPPLC, g?.PGC, pieces, awaited, year.GetValueOrDefault(i),
                   lies != null && noBins[lies] == Decisions.BinCodes.Floor ? lies : null),
        ], elsewhere.Count(Placed), sizes, litres == null ? null : BinSizes.Fitted(stock, sizes, litres),
        at.ToDictionary(h => h.Key, h => h.Value.WLOC));
    }

    /// <summary>The items of the order lines, the most picked first.</summary>
    public static IQueryable<Picks> Picked(IQueryable<OrderLine> lines, IQueryable<HomeBin> home, IQueryable<ItemDescription> names) =>
        from l in lines
        group l by l.ITEMNUM into g
        select new { ITEMNUM = g.Key, Count = g.LongCount() } into p
        join h in home on p.ITEMNUM equals h.ITEMNUM into homes
        from h in homes.DefaultIfEmpty()
        join n in names on p.ITEMNUM equals n.ITEMNUM into named
        from n in named.DefaultIfEmpty()
        orderby p.Count descending, p.ITEMNUM
        select new Picks(p.ITEMNUM, n == null ? null : n.IDESC, h == null ? null : h.WLOC, p.Count, n == null ? null : n.CXPPLC);

    /// <summary>The items on the same order, both ways round, on <see cref="PairOrders"/> orders or more.</summary>
    public static IQueryable<Together> Pairings(IQueryable<OnOrder> lines) =>
        from a in lines
        join b in lines on a.Order equals b.Order
        where a.ITEMNUM != b.ITEMNUM
        group a by new { A = a.ITEMNUM, B = b.ITEMNUM } into g
        where g.LongCount() >= PairOrders
        select new Together(g.Key.A, g.Key.B, g.LongCount());
}
