using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Bins;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Planning;
using QMS.Core.Storage;

namespace QMS.Web;

/// <summary>What the warehouse page reads: the bins and what lies in them, week by week, and the lists to hand out.</summary>
public sealed class BinDesk(PlanLake lake, Worklist worklist, InactiveItems inactive, BinCodes codes, BinMeasures measures)
{
    /// <summary>What the warehouses are called, where they are called anything.</summary>
    public Dictionary<string, string> Names() => lake.WarehouseNames();

    /// <summary>The warehouses whose bins have known places.</summary>
    public List<string> Warehouses() => lake.Has("ILM") ? BinMap.Warehouses(new LakeWarehouse(lake)) : [];

    /// <summary>A warehouse's bins, their stock as last imported and the orders to the newest day planned, the items planning leaves out aside.</summary>
    public BinMap Map(string warehouse)
    {
        DateOnly day = lake.PublishedDays(MrpTable.Name) is [DateOnly newest, ..] ? newest : DateOnly.FromDateTime(DateTime.Today);
        using DataFrame? volumes = lake.Published(Cargo.Name, day);
        return BinMap.Of(Store(day), warehouse, day, codes.Now(), measures.Now(),
            volumes?.AsQueryable<ItemVolume>().Select(v => new PieceVolume(v.ITEMNUM, v.Litres)).ToList().ToDictionary(v => v.ITEMNUM, v => v.Litres));
    }

    /// <summary>
    /// The warehouse of <paramref name="map"/> week by week, the quarter gone by and its day's inventory plan, with the orders
    /// proposed as the planners decided them where <paramref name="proposed"/>; null where the day was published without an
    /// inventory plan, its calendar or its pegs.
    /// </summary>
    public StockWeeks? Weeks(BinMap map, bool proposed)
    {
        using DataFrame? plan = lake.Published(InventoryPlan.Name, map.Day), calendar = lake.Published(PlanCalendar.Name, map.Day), pegs = lake.Published(Pegging.Name, map.Day);
        if (plan == null || pegs == null || calendar == null || calendar.IsEmpty) return null;
        using DataFrame? lines = proposed ? worklist.Of(map.Day) : null;
        // A decision on an earlier version of the plan does not count, as for the sailings.
        using DataFrame orders = lines == null ? DataFrame.From<ProposedArrival>([]) : (
            from l in lines.AsQueryable<Proposed>()
            select new ProposedArrival(l.ITEMNUM, l.Warehouse, l.ArrivalDate, l.DecidedQty == null || l.Stale ? l.OrderQty : l.DecidedQty.Value)).ToDataFrame();
        using Sources source = new(Store(map.Day));
        IQueryable<CalendarDay> days = calendar.AsQueryable<CalendarDay>();
        IQueryable<Peg> pegged = pegs.AsQueryable<Peg>();
        using DataFrame gone = StockWeeks.CalendarBack(map.Day, days.Select(d => d.WeekStart).First().DayOfWeek);
        IQueryable<CalendarDay> past = gone.AsQueryable<CalendarDay>();
        return StockWeeks.Of(map, StockWeeks.Opening(source.OnHand(), map.Warehouse).ToList(),
            StockWeeks.BucketsOf(past).ToList(), StockWeeks.Back(source.Deliveries(), source.Orders(), pegged, past, map.Warehouse, map.Day).ToList(),
            StockWeeks.BucketsOf(days).ToList(), StockWeeks.Ahead(plan.AsQueryable<InventoryMove>(), pegged, orders.AsQueryable<ProposedArrival>(), days, map.Warehouse, map.Day).ToList());
    }

    private sealed record Proposed(string ITEMNUM, string Warehouse, DateOnly ArrivalDate, long OrderQty, long? DecidedQty, bool Stale);

    private sealed record BinLine(
        string Bin, string Kind, double X, double Y, double Z, double WidthM, double DepthM, double HeightM, long SharedBy, double Litres, string Source, long Items, double? LitresInIt);

    private sealed record MoveLine(
        long Step, string Item, string? Description, double? KgEach, double Pieces, string From, string? To, string Why, long? ForkliftPicksLessAYear, double? MetresLessAYear);

    private sealed record PlaceLine(
        string Item, string? Description, string? Line, double? KgEach, double Pieces, string? LiesOnTheFloor, double OnOrder, long OrdersAYear, string? Bin, string? Or, string? OrElse);

    /// <summary>The bins with their kind and size, guessed or measured, and how full they are, to hand out.</summary>
    public DataFrame SizeRows(string warehouse)
    {
        BinMap map = Map(warehouse);
        ILookup<string, BinStock> stock = map.Stock.ToLookup(s => s.LOCATION);
        List<BinLine> rows = [];
        foreach (Bin b in map.Bins.Where(b => map.Sizes!.ContainsKey(b.WLOC)))
        {
            BinSize s = map.Sizes![b.WLOC];
            rows.Add(new(b.WLOC, s.Kind == Slotting.Above ? Slotting.Rack : s.Kind, b.X, b.Y, b.Z, s.Width, s.Depth, s.Height, s.Share, Math.Round(s.Litres, 1), s.Measured ? "measured" : "guessed",
                stock[b.WLOC].Count(), map.Litres == null ? null : Math.Round(stock[b.WLOC].Sum(i => map.Litres.GetValueOrDefault(i.ITEMNUM) * i.QTYOH), 1)));
        }
        return DataFrame.From<BinLine>(rows);
    }

    /// <summary>What to move in a warehouse, a row a step, for who moves it: what makes room goes first.</summary>
    public DataFrame MoveRows(string warehouse, double liftKg)
    {
        List<MoveLine> rows = [];
        int step = 0;
        foreach (SlotMove m in Slotting.Of(Map(warehouse), liftKg).Moves)
        {
            if (m.Other is HomedItem o) rows.Add(new(++step, o.ITEMNUM, o.IDESC, o.Kg, o.Quantity, o.WLOC, m.OtherTo, $"clears space for {m.Item.ITEMNUM}", null, null));
            rows.Add(new(++step, m.Item.ITEMNUM, m.Item.IDESC, m.Item.Kg, m.Item.Quantity, m.From, m.To, m.Why == Slotting.Lift ? m.Residents > 0 ? $"light item, no forklift needed at floor level; shares the bin with {m.Residents} other items" : "light item, no forklift needed at floor level" : "shorter walking distance", m.Trucks, m.Metres));
        }
        return DataFrame.From<MoveLine>(rows);
    }

    private sealed record Master(string ITEMNUM, string? IDESC, string? CXPPLC, string? PGC, double? NETWEIGHT_KG);

    /// <summary>An item of the item master, to ask where it may go; null where there is none of that number.</summary>
    public PlacelessItem? ToPlace(string item)
    {
        using DataFrame masters = new LakeWarehouse(lake).Read("IIM", "ITEMNUM", "IDESC", "CXPPLC", "PGC", "NETWEIGHT_KG");
        return masters.AsQueryable<Master>().Where(m => m.ITEMNUM == item).ToList().Select(m => new PlacelessItem(m.ITEMNUM, m.IDESC, m.NETWEIGHT_KG, m.CXPPLC, m.PGC, 0, 0, 0)).FirstOrDefault();
    }

    /// <summary>Where the goods without a bin may go, to hand out.</summary>
    public DataFrame PlaceRows(string warehouse, double liftKg)
    {
        BinMap map = Map(warehouse);
        PutAway away = new(map, liftKg, Slotting.Of(map, liftKg).Moves.Select(m => m.To));
        List<PlaceLine> rows = [];
        foreach (Placing p in away.All(map.Placeless))
            rows.Add(new(p.Item.ITEMNUM, p.Item.IDESC, p.Item.Line, p.Item.Kg, p.Item.Quantity, p.Item.Lies, p.Item.OnOrder, p.Item.OrdersYear,
                p.Choices.ElementAtOrDefault(0)?.WLOC, p.Choices.ElementAtOrDefault(1)?.WLOC, p.Choices.ElementAtOrDefault(2)?.WLOC));
        return DataFrame.From<PlaceLine>(rows);
    }

    private LakeStore Store(DateOnly day) => new(lake, new LakeWarehouse(lake), day) { Inactive = inactive.Now() };
}
