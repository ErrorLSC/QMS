using System.Globalization;
using QMS.Core.Bins;

namespace QMS.Mock;

/// <summary>How an item is asked for.</summary>
internal enum Demand
{
    /// <summary>Master data only.</summary>
    None,
    Steady,
    /// <summary>Steady, until the machines it is for went.</summary>
    Fading,
    /// <summary>Two weeks of every four: what the demand types call seasonal.</summary>
    Monthly,
    /// <summary>New this year, and wanted by everyone in the last weeks.</summary>
    Burst,
    Active,
    Slow,
    Once,
    New,
}

internal sealed record Vendor(string Code, string Name, string Type, string? GlobalCode, string Currency, double PrepareDays, (string Mode, int MasterDays, int Least, int Most)[] Modes)
{
    public const string Internal = "INTERNAL";

    public bool Active { get; init; } = true;

    /// <summary>Yen a shipment and a kilogram, by mode.</summary>
    public static (double Base, double PerKg) Freight(string mode) => mode switch { "Vessel" => (38_000, 75), "Air" => (9_000, 560), _ => (2_500, 2_300) };
}

internal sealed class Item
{
    public required string Number { get; init; }
    public required string Name { get; init; }
    public required string Line { get; init; }
    public required string Group { get; init; }
    public required Vendor? Vendor { get; init; }
    public required string Mode { get; init; }
    public required string Warehouse { get; init; }
    public required double Kg { get; init; }
    public required double Cost { get; init; }
    public required Demand Kind { get; init; }

    /// <summary>Order lines a week when it is asked for, and the mean pieces of one.</summary>
    public double Rate { get; set; }
    public double Size { get; set; } = 1;

    /// <summary>What the buyer takes its demand for, against what it is: below 1 it runs short, above it piles up.</summary>
    public double Belief { get; set; } = 1;

    /// <summary>The first day of demand and the last.</summary>
    public DateOnly From { get; set; }
    public DateOnly To { get; set; }

    /// <summary>The day the buyer forgot it.</summary>
    public DateOnly Forgotten { get; set; } = DateOnly.MaxValue;
    public int Moq { get; init; } = 1;
    public bool WeightKnown { get; init; } = true;
    public string Bin { get; set; } = "";
    public string? SecondBin { get; set; }
    public Item? Successor { get; set; }

    /// <summary>A kit: the parts it is packed from, and how many of each. No vendor sells it.</summary>
    public (Item Part, int Each)[]? Parts { get; set; }

    /// <summary>Its share of the lines its vendor ships in batches.</summary>
    public double Splits { get; init; }

    /// <summary>The same item where it is sent from; null: a vendor sells it here.</summary>
    public Item? Source { get; init; }

    /// <summary>The pieces a week another warehouse takes of it.</summary>
    public double PassedOn { get; set; }

    public double PiecesAWeek => Rate * Size;

    public double Litres => Kg * 1.15 / (Line == MockWorld.Drill ? Group.StartsWith("LR", StringComparison.Ordinal) ? 1400 : 2000 : 250) * 1000;
}

/// <summary>The business before anything happens: vendors, items, customers, bins. Every name and number is made up here.</summary>
internal sealed class MockWorld
{
    public const string InternalVendor = "W01", YardVendor = "W02", Parts = "PARTS", Drill = "DRILL", Shop = "SHOP", Main = "1", Long = "2", Branch = "3";

    /// <summary>The code the branch orders under at the main warehouse; and codes of places the map does not show: the yard next door, and the floor.</summary>
    public const string BranchCustomer = "BR3", NextDoor = "ANNEX", Floor = "FLOOR", Nowhere = "DEFAULT";

    public IReadOnlyList<Vendor> Vendors { get; }
    public IReadOnlyList<Item> Items { get; }

    /// <summary>What the regional branch keeps: items of the main warehouse, under their numbers, with a demand and a home bin of their own.</summary>
    public IReadOnlyList<Item> BranchItems { get; }
    public IReadOnlyList<Item[]> Together { get; }
    public IReadOnlyList<Item[]> BranchTogether { get; }
    public IReadOnlyList<Bin> Bins { get; }
    public string[] Customers { get; }
    public string[] BranchCustomers { get; }

    private static readonly string[] Makers = ["Amberg", "Birchwood", "Coralline", "Dunmore", "Eastfield", "Fennel", "Greystone", "Hazelton", "Ivybridge", "Juniper", "Kestrel", "Larkspur"];

    /// <summary>What parts are called: the name, its group, kilograms and yen of a common one, and what it comes in.</summary>
    private static readonly (string Name, string Group, double Kg, double Yen, string[] Kinds)[] PartNames =
    [
        ("SEAL", "HY10", 0.03, 900, ["NBR", "FKM", "ROD SIDE", "DUST", "LIP"]), ("O-RING", "HY10", 0.01, 250, ["20X2", "45X3", "80X4", "120X5"]),
        ("SEAL KIT", "HY11", 0.4, 14_000, ["CYLINDER", "PUMP", "SWIVEL"]), ("HOSE", "HY20", 1.8, 9_000, ["1/4", "3/8", "1/2", "3/4"]), ("HOSE FITTING", "HY21", 0.2, 1_600, ["STRAIGHT", "45 DEG", "90 DEG"]),
        ("VALVE", "HY30", 2.5, 48_000, ["CHECK", "RELIEF", "SOLENOID", "PILOT"]), ("PUMP", "HY40", 24, 290_000, ["GEAR", "PISTON"]), ("CYLINDER", "HY50", 46, 330_000, ["LIFT", "TILT", "STEER"]),
        ("FILTER ELEMENT", "EN10", 0.9, 5_200, ["OIL", "FUEL", "AIR INNER", "AIR OUTER"]), ("BELT", "EN20", 0.4, 4_000, ["V", "RIBBED"]), ("RADIATOR", "EN30", 38, 260_000, ["WATER", "OIL"]),
        ("INJECTOR", "EN40", 0.7, 62_000, ["FUEL"]), ("SWITCH", "EL10", 0.15, 8_500, ["PRESSURE", "LIMIT", "TOGGLE"]), ("SENSOR", "EL20", 0.12, 21_000, ["SPEED", "LEVEL", "TEMP"]),
        ("LAMP", "EL30", 0.8, 12_000, ["WORK", "BEACON"]), ("CABLE", "EL40", 1.1, 7_800, ["MAIN", "CONTROL"]), ("BOLT", "ME10", 0.12, 320, ["M8", "M12", "M16", "M24"]), ("NUT", "ME10", 0.05, 120, ["M8", "M12", "M16", "M24"]),
        ("WASHER", "ME10", 0.02, 80, ["FLAT", "SPRING"]), ("BUSHING", "ME20", 0.6, 5_600, ["BRONZE", "STEEL"]), ("PIN", "ME21", 1.9, 9_800, ["PIVOT", "LOCK"]), ("BEARING", "ME30", 1.2, 13_500, ["BALL", "ROLLER", "TAPER"]),
        ("GEAR", "ME40", 7, 72_000, ["RING", "SUN", "PLANET"]), ("BRACKET", "ME50", 3.2, 11_000, ["LEFT", "RIGHT"]), ("COVER", "ME51", 2.1, 12_500, ["FRONT", "SIDE"]), ("TRACK LINK", "ME60", 17, 41_000, ["WIDE", "NARROW"]),
    ];

    private static readonly (string Name, string Group, double Kg, double Yen, string[] Kinds)[] DrillNames =
    [
        ("BUTTON BIT", "BT10", 0.9, 11_000, ["45MM", "51MM", "64MM", "76MM"]), ("HAMMER BIT", "BT20", 14, 92_000, ["115MM", "140MM"]), ("SHANK ADAPTER", "BT30", 6, 52_000, ["R32", "T38", "T45"]),
        ("COUPLING", "BT31", 1.6, 9_500, ["R32", "T38"]), ("DRIFTER ROD", "LR10", 19, 38_000, ["R32 3.0M", "T38 3.7M", "T38 4.3M", "T45 6.4M"]), ("EXTENSION ROD", "LR20", 23, 41_000, ["T38 3.0M", "T45 3.7M", "T51 3.7M"]),
    ];

    private static readonly (string Name, string Group, double Kg, double Yen, string[] Kinds)[] ShopNames =
    [
        ("IMPACT WRENCH", "SH10", 3.4, 56_000, ["1/2", "3/4"]), ("CHISEL", "SH20", 8, 15_000, ["FLAT", "MOIL"]), ("GREASE", "SH30", 0.5, 1_100, ["LITHIUM", "MOLY"]), ("TOOL CASE", "SH40", 5, 18_000, ["SMALL", "LARGE"]),
    ];

    public MockWorld(MockSettings settings, Random random)
    {
        Vendor hub = new("H01", "Harbour Regional Hub", "OVERSEA_DC", "HUB", "JPY", 5, [("Air", 8, 4, 9), ("Courier", 4, 2, 5), ("Vessel", 25, 17, 27)]);
        Vendor north = new("F01", "Nordlys Works", "OVERSEA_DC", "NLW", "JPY", 16, [("Air", 10, 5, 11), ("Vessel", 62, 48, 66)]);
        Vendor jade = new("F02", "Jade Plain Factory", "OVERSEA_DC", "JPF", "USD", 24, [("Vessel", 24, 16, 26), ("Air", 8, 4, 9)]);
        // Closed down in the autumn: what only it made has no route left.
        Vendor gone = new("X09", "Old Mill Trading", "OVERSEA_EXTERNAL", null, "JPY", 12, [("Air", 10, 5, 11), ("Vessel", 40, 30, 44)]) { Active = false };
        // Only flies, and sold a few rods once: what never flies has no way from it.
        Vendor swift = new("X12", "Swiftlet Air Supply", "OVERSEA_EXTERNAL", null, "JPY", 6, [("Air", 7, 4, 9)]);
        Vendor[] domestic = [.. Enumerable.Range(0, 24).Select(i => new Vendor($"D{i + 10}", $"{Makers[i % Makers.Length]} {(i < 12 ? "Seisakusho" : "Shoji")}", "DOMESTIC_EXTERNAL", null, "JPY", 12 + i, [("Truck", 3, 0, 2)]))];
        // The main warehouse, as the branch's orders name it.
        Vendor house = new(InternalVendor, "Mock Main Warehouse", Vendor.Internal, null, "JPY", 1, [("Truck", 2, 1, 2)]);
        // The long goods yard is run with it, and its goods are loaded on the same trucks.
        Vendor yard = new(YardVendor, "Mock Long Goods Yard", Vendor.Internal, null, "JPY", 1, [("Truck", 2, 1, 2)]);
        Vendors = [hub, north, jade, gone, swift, house, yard, .. domestic];
        Customers = [.. Enumerable.Range(1, settings.Count(220)).Select(i => $"C{i:D4}")];

        DateOnly end = settings.AsOf;
        List<Item> items = [];
        int numbers = 0;
        Item Make(Demand kind, bool drill = false, bool shop = false, Vendor? only = null, bool kit = false)
        {
            var (name, group, kg, yen, kinds) = drill ? DrillNames[random.Next(DrillNames.Length)] : shop ? ShopNames[random.Next(ShopNames.Length)] : PartNames[random.Next(PartNames.Length)];
            bool rod = group.StartsWith("LR", StringComparison.Ordinal);
            double big = Spread(0.55);
            Vendor? vendor = kit ? null : only ?? (drill ? random.NextDouble() < 0.7 ? hub : random.NextDouble() < 0.5 ? north : jade
                : random.NextDouble() < (shop ? 0.5 : 0.82) ? hub : random.NextDouble() < 0.3 ? north : domestic[random.Next(domestic.Length)]);
            string mode = vendor == null ? "" : vendor.Type == "DOMESTIC_EXTERNAL" ? "Truck" : vendor == swift ? "Air" : drill ? rod || random.NextDouble() < 0.9 ? "Vessel" : "Air" : vendor == hub && random.NextDouble() < 0.07 ? "Courier" : random.NextDouble() < 0.03 && vendor != gone ? "Vessel" : "Air";
            if (kit) (name, group, kg, yen, kinds) = ("SERVICE KIT", "KT10", 4, 42_000, ["250H", "500H", "1000H"]);
            Item item = new()
            {
                Number = $"MK{100_000 + ++numbers * 7 + random.Next(7)}", Name = $"{name} {kinds[random.Next(kinds.Length)]}", Line = drill ? Drill : shop ? Shop : Parts, Group = group,
                Vendor = vendor, Mode = mode, Warehouse = rod ? Long : Main, Kg = Math.Round(Math.Max(kg * big, 0.002), 3), Cost = Math.Round(yen * big * Spread(0.3)), Kind = kind,
                From = settings.Start, To = end, Moq = yen < 2_000 ? random.Next(4) * 5 + 5 : random.NextDouble() < 0.04 ? 5 : 1, WeightKnown = random.NextDouble() < 0.9,
                Belief = random.NextDouble() < 0.12 ? 0.35 : 0.8 + random.NextDouble() * 1.3, Splits = random.NextDouble() < 0.08 ? 0.75 : 0.02,
            };
            bool cheap = item.Cost < 3_000;
            (item.Rate, item.Size) = kind switch
            {
                Demand.Steady => (2 + random.NextDouble() * 2, cheap ? 8 : 2.5),
                Demand.Fading => (3, 22),
                Demand.Monthly => (2, 5),
                Demand.Burst => (1.1, 1),
                Demand.Active => (0.2 + random.NextDouble() * 0.55, cheap ? 6 : 1.8),
                Demand.Slow => (0.02 + random.NextDouble() * 0.08, cheap ? 5 : 1.5),
                Demand.New => (0.6, 2),
                _ => (0, 1.3),
            };
            if (kind == Demand.Burst) item.From = end.AddDays(-7 * 42);
            if (kind == Demand.New) item.From = end.AddDays(-random.Next(14, 50));
            if (random.NextDouble() < 0.03) item.Forgotten = end.AddDays(-random.Next(60, 120));
            items.Add(item);
            return item;
        }
        double Spread(double sigma) => Math.Exp(sigma * Draw.Normal(random));

        foreach (var (kind, many) in new[] { (Demand.Steady, 22), (Demand.Fading, 8), (Demand.Monthly, 14), (Demand.Burst, 5), (Demand.Active, 330), (Demand.Slow, 1500), (Demand.Once, 1500), (Demand.New, 110), (Demand.None, 4000) })
            for (int i = 0; i < settings.Count(many); i++)
            {
                double what = random.NextDouble();
                Make(kind, drill: what < 0.12, shop: what > 0.95);
            }
        // Rods enough to fill containers; what only the closed vendor made; kits packed here.
        for (int i = 0; i < settings.Count(26); i++) { Item rod = Make(Demand.Active, drill: true, only: random.NextDouble() < 0.6 ? hub : jade); rod.Size = 6; }
        for (int i = 0; i < settings.Count(12); i++) Make(Demand.Active, only: gone);
        for (int made = 0; made < Math.Max(2, settings.Count(5));)
        {
            Item item = Make(Demand.Active, drill: true, only: swift);
            if (item.Warehouse != Long) { items.Remove(item); continue; }
            (item.Rate, item.Forgotten) = (0.6, end.AddDays(-80));
            made++;
        }
        Item[] used = [.. items.Where(i => i.Kind is Demand.Active or Demand.Slow && i.Warehouse == Main && i.Vendor is { Active: true })];
        for (int i = 0; i < settings.Count(14); i++)
        {
            Item kit = Make(Demand.Active, kit: true);
            (kit.Rate, kit.Size) = (0.35, 1.5);
            kit.Parts = [.. Enumerable.Range(0, random.Next(3, 6)).Select(_ => used[random.Next(used.Length)]).Distinct().Select(p => (p, random.Next(1, 4)))];
        }
        // Replaced at some day: the old number is asked for until then, the new one from then.
        Item[] active = [.. used.Where(i => i.Kind == Demand.Active)];
        for (int i = 0; i < settings.Count(60); i++)
        {
            Item old = active[random.Next(active.Length)];
            if (old.Successor != null || items.Any(x => x.Successor == old) || old.Parts != null) continue;
            DateOnly day = end.AddDays(-random.Next(60, 500));
            Item heir = new()
            {
                Number = $"{old.Number}A", Name = old.Name, Line = old.Line, Group = old.Group, Vendor = old.Vendor, Mode = old.Mode, Warehouse = old.Warehouse, Kg = old.Kg, Cost = Math.Round(old.Cost * 1.08),
                Kind = old.Kind, Rate = old.Rate, Size = old.Size, Belief = old.Belief, From = day, To = end, Moq = old.Moq, WeightKnown = old.WeightKnown,
            };
            (old.Successor, old.To) = (heir, day.AddDays(-1));
            items.Add(heir);
        }
        // Wanted together, on one order.
        Together = [.. Enumerable.Range(0, settings.Count(70)).Select(_ => (Item[])[.. Enumerable.Range(0, random.Next(2, 6)).Select(_ => used[random.Next(used.Length)]).Distinct()]).Where(g => g.Length > 1 && g.All(i => i.Successor == null))];
        Items = items;
        List<Bin> main = ReadBins(), branch = BranchBins();
        Bins = [.. main, .. branch];
        Shelve([.. Items.Where(i => i.Warehouse == Main)], main, random);

        // Drawn apart, so that the main warehouse is the same with it or without.
        Random apart = new(settings.Seed + 1);
        // Parts and shop goods the main warehouse sells too, fewer of each, sent from there: it buys nothing itself.
        Item[] common = [.. used.Where(i => i.Line != Drill && i.Successor == null && i.Vendor != gone && i.Mode != "Vessel")];
        BranchCustomers = [.. Enumerable.Range(1, settings.Count(45)).Select(i => $"C{5000 + i}")];
        BranchItems =
        [
            .. common.Where(i => i.Kind == Demand.Active).Take(settings.Count(130)).Concat(common.Where(i => i.Kind == Demand.Slow).Take(settings.Count(270))).Select(i => new Item
            {
                Number = i.Number, Name = i.Name, Line = i.Line, Group = i.Group, Vendor = house, Mode = "Truck", Source = i, Warehouse = Branch, Kg = i.Kg, Cost = i.Cost, Kind = i.Kind, From = settings.Start, To = end,
                WeightKnown = i.WeightKnown, Rate = i.Rate * 0.6, Size = i.Size, Belief = 0.7 + apart.NextDouble(),
            }),
        ];
        foreach (Item i in BranchItems) i.Source!.PassedOn = i.PiecesAWeek;
        Item[] kept = [.. BranchItems];
        BranchTogether = [.. Enumerable.Range(0, settings.Count(14)).Select(_ => (Item[])[.. Enumerable.Range(0, apart.Next(2, 5)).Select(_ => kept[apart.Next(kept.Length)]).Distinct()]).Where(g => g.Length > 1)];
        Shelve(BranchItems, branch, apart, shelves: 0.75);

        // And rods from the yard, of every length there is, by the ton: the branch is in mining country, and its buyer behind the boom. They are too long for parcels, and for the bins (no place of their own).
        Random lengths = new(settings.Seed + 3);
        Item[] rods = [.. Items.Where(i => i.Warehouse == Long && i.Kind is (Demand.Active or Demand.Slow) && i.Successor == null && i.Vendor is { Active: true } && i.Vendor != swift)
            .GroupBy(i => i.Name[^4..]).OrderBy(g => g.Key, StringComparer.Ordinal).SelectMany(g => g.Take(Math.Max(settings.Count(4), 1)))];
        Item[] branchRods = [.. rods.Select(i => new Item
        {
            Number = i.Number, Name = i.Name, Line = i.Line, Group = i.Group, Vendor = yard, Mode = "Truck", Source = i, Warehouse = Branch, Kg = i.Kg, Cost = i.Cost, Kind = Demand.Active, From = settings.Start, To = end,
            WeightKnown = i.WeightKnown, Rate = 1 + lengths.NextDouble(), Size = 30, Belief = 0.4 + lengths.NextDouble() * 0.3,
        })];
        foreach (Item i in branchRods) i.Source!.PassedOn = i.PiecesAWeek;
        BranchItems = [.. BranchItems, .. branchRods];
    }

    /// <summary>The bins of a warehouse that was: where each was, in metres. Their codes are made here, by row, bay and level.</summary>
    private static List<Bin> ReadBins()
    {
        using StreamReader reader = new(typeof(MockWorld).Assembly.GetManifestResourceStream("bins.csv")!);
        List<(double X, double Y, double Z, bool Picking)> places = [.. reader.ReadToEnd().Split('\n', StringSplitOptions.RemoveEmptyEntries).Skip(1).Select(l => l.Split(','))
            .Select(c => (Number(c[0]), Number(c[1]), Number(c[2]), c[3].Trim() == "1"))];
        return Coded(Main, places);

        static double Number(string text) => double.Parse(text, CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// The bins of the regional branch, a floor of 12 by 17 m, a fifth of the main warehouse's, and nothing like it but in
    /// being a warehouse: pallet racks along one wall only, shelves back to back with a metre to walk between, boxes of
    /// small parts along the other wall, two drawer cabinets and the picking point by the door.
    /// </summary>
    private static List<Bin> BranchBins()
    {
        List<(double X, double Y, double Z, bool Picking)> places = [(6, 1.2, 1, true)];
        void Row(double x, double stepX, double y, double stepY, int bays, double[] levels, int share = 1) =>
            places.AddRange(from bay in Enumerable.Range(0, bays) from z in levels from _ in Enumerable.Range(0, share) select (Math.Round(x + bay * stepX, 2), Math.Round(y + bay * stepY, 2), z, false));
        Row(0.6, 0, 2, 1.3, 11, [0.7, 2.1, 3.5]);
        for (int pair = 0; pair < 6; pair++)
            foreach (double back in new[] { 0, 0.45 }) Row(3, 0.9, 4 + 2 * pair + back, 0, 8, [0.3, 0.75, 1.2, 1.65]);
        Row(11.4, 0, 3.65, 0.9, 11, [0.4, 0.8, 1.2, 1.6], share: 4);
        Row(9.8, 0.9, 1, 0, 2, [0.5], share: 24);
        return Coded(Branch, places);
    }

    /// <summary>The bins at these places, with codes by row, bay and level; those that share a place numbered.</summary>
    private static List<Bin> Coded(string warehouse, List<(double X, double Y, double Z, bool Picking)> places)
    {
        List<double> rows = [.. places.Select(p => p.Y).Distinct().Order()], bays = [.. places.Select(p => p.X).Distinct().Order()];
        Dictionary<(double, double), List<double>> levels = places.GroupBy(p => (p.X, p.Y)).ToDictionary(g => g.Key, g => g.Select(p => p.Z).Distinct().Order().ToList());
        List<Bin> bins = [];
        foreach (var place in places.Where(p => !p.Picking).GroupBy(p => (p.X, p.Y, p.Z)))
        {
            string at = $"{rows.IndexOf(place.Key.Y) + 1:D2}-{bays.IndexOf(place.Key.X) + 1:D2}-{levels[(place.Key.X, place.Key.Y)].IndexOf(place.Key.Z) + 1}";
            int many = place.Count();
            for (int i = 1; i <= many; i++) bins.Add(new(warehouse, many == 1 ? at : $"{at}.{i:D2}", place.Key.X, place.Key.Y, place.Key.Z, ""));
        }
        foreach (var p in places.Where(p => p.Picking)) bins.Add(new(warehouse, "PICK", p.X, p.Y, p.Z, BinMap.PickingPoint));
        return bins;
    }

    /// <param name="shelves">The share of small goods put on the shelves though a drawer or a box would do.</param>
    /// <summary>A home bin for what is in use, as storekeepers would: where it fits, heavy goods into the tall racks; with the mistakes they make.</summary>
    private static void Shelve(IReadOnlyList<Item> items, IReadOnlyList<Bin> bins, Random random, double shelves = 0)
    {
        Bin[] real = [.. bins.Where(b => b.WLTYP != BinMap.PickingPoint)];
        Dictionary<string, BinSize> sizes = BinSizes.Of(real);
        Dictionary<string, double> free = sizes.ToDictionary(s => s.Key, s => s.Value.Litres);
        ILookup<string, string> byKind = real.ToLookup(b => sizes[b.WLOC].Kind, b => b.WLOC);
        foreach (Item item in items)
        {
            if (item.Kind == Demand.None) { if (random.NextDouble() < 0.7) continue; }
            double what = random.NextDouble();
            if (what < 0.03) continue;
            if (what < 0.05) { item.Bin = NextDoor; continue; }
            if (what < 0.056) { item.Bin = Floor; continue; }
            double wanted = item.Litres * (Math.Max(item.Moq, 2 * item.Size) + item.PiecesAWeek * (item.Mode == "Vessel" ? 22 : 12));
            string[] kinds = item.Kg > 10 ? random.NextDouble() < 0.6 ? [Slotting.Rack, Slotting.Above] : [Slotting.Above, Slotting.Rack]
                : random.NextDouble() < 0.06 ? [Slotting.Above] : shelves > 0 && random.NextDouble() < shelves ? [Slotting.Shelf] : wanted < 6 ? [Slotting.Drawer, Slotting.Box, Slotting.Shelf] : wanted < 60 ? [Slotting.Box, Slotting.Shelf] : [Slotting.Shelf, Slotting.Rack];
            string? bin = null, roomiest = null;
            foreach (string kind in kinds)
            {
                string[] there = [.. byKind[kind]];
                for (int i = 0; i < 40 && bin == null && there.Length > 0; i++)
                {
                    string at = there[random.Next(there.Length)];
                    if (free[at] >= wanted) bin = at;
                    else if (roomiest == null || free[at] > free[roomiest]) roomiest = at;
                }
                if (bin != null) break;
            }
            item.Bin = bin ?? roomiest ?? "";
            if (item.Bin.Length > 0) free[item.Bin] -= wanted;
            if (item.Kind == Demand.Active && random.NextDouble() < 0.02) item.SecondBin = real[random.Next(real.Length)].WLOC;
        }
    }
}

/// <summary>Draws from the distributions the business needs.</summary>
internal static class Draw
{
    public static double Normal(Random random) => Math.Sqrt(-2 * Math.Log(1 - random.NextDouble())) * Math.Cos(2 * Math.PI * random.NextDouble());

    public static int Poisson(Random random, double mean)
    {
        double limit = Math.Exp(-mean), product = random.NextDouble();
        int count = 0;
        while (product > limit) { product *= random.NextDouble(); count++; }
        return count;
    }

    /// <summary>Pieces of an order line: one at least, few most often, seldom many.</summary>
    public static int Pieces(Random random, double mean) => mean <= 1 ? 1 : 1 + (int)Math.Floor(Math.Log(1 - random.NextDouble()) / Math.Log(1 - 1 / mean));
}
