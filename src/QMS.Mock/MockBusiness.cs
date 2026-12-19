namespace QMS.Mock;

/// <summary>A customer's order line. Returned goods and kits packed are below 0.</summary>
internal sealed class OrderLine
{
    public required string Order { get; init; }
    public required int Number { get; init; }
    public required Item Item { get; init; }
    public required string Customer { get; init; }
    public required string Type { get; init; }
    public string? Work { get; init; }
    public required DateOnly Ordered { get; init; }
    public required DateOnly Wanted { get; init; }
    public required int Quantity { get; init; }

    /// <summary>What it asked for before it was changed, and when that was.</summary>
    public int? Before { get; init; }
    public DateOnly? Changed { get; init; }
    public DateOnly? Shipped { get; set; }

    /// <summary>Sales hold stock by it: it is never shipped.</summary>
    public bool Holds { get; init; }
}

/// <summary>A part of a PO line the vendor ships at once.</summary>
internal sealed record Batch(int Quantity, DateOnly Invoiced, DateOnly Arrives, string Mode);

internal sealed class PurchaseLine
{
    public required string Order { get; set; }
    public required int Number { get; set; }
    public required Item Item { get; init; }
    public required DateOnly Entered { get; init; }
    public required int Quantity { get; init; }
    public required string Mode { get; init; }

    /// <summary>What was or will be shipped, as far as it is known: of a transfer, what left the main warehouse.</summary>
    public required List<Batch> Batches { get; init; }

    public int Arrived(DateOnly day) => Batches.Where(b => b.Arrives <= day).Sum(b => b.Quantity);
}

/// <summary>A movement of the stock: the ledger the ERP keeps.</summary>
internal sealed record LedgerRow(DateOnly Day, Item Item, string Type, int Quantity, int Balance, string Reference);

/// <summary>
/// The business from day to day, of the main warehouse and the branch it supplies: customers order, the warehouse ships what it has, a buyer reorders once a week by rules of
/// thumb (not by QMS's own), vendors ship and goods arrive. Everything the ERP's tables say is taken from here, so they
/// agree.
/// </summary>
internal sealed class MockBusiness
{
    private readonly MockSettings _settings;
    private readonly IReadOnlyList<Item> _items;
    private readonly Random _random;
    private readonly Dictionary<Item, int> _stock = [], _onOrder = [];
    private readonly Dictionary<DateOnly, List<(PurchaseLine Line, Batch Batch)>> _arriving = [];
    private readonly Dictionary<Item, List<OrderLine>> _waiting = [];
    private readonly Dictionary<OrderLine, PurchaseLine> _transfers = [];
    private readonly Dictionary<DateOnly, List<OrderLine>> _sending = [];
    private int _purchases = 500_000, _moved = 300_000;

    public List<OrderLine> Orders { get; } = [];
    public List<PurchaseLine> Purchases { get; } = [];
    public List<LedgerRow> Ledger { get; } = [];
    public IReadOnlyDictionary<Item, int> Stock => _stock;

    /// <param name="apart">For what the branch's customers order, so that the main warehouse's order the same with it or without.</param>
    public MockBusiness(MockSettings settings, MockWorld world, Random random, Random apart)
    {
        (_settings, _random, _items) = (settings, random, [.. world.Items, .. world.BranchItems]);
        TakeOrders(world.Items, world.Together, world.Customers, random, 100_000);
        TakeOrders(world.BranchItems, world.BranchTogether, world.BranchCustomers, apart, 5_100_000);
        Run();
    }

    private static bool Works(DateOnly day) => day.DayOfWeek is not (DayOfWeek.Saturday or DayOfWeek.Sunday);

    private static DateOnly Workday(DateOnly day)
    {
        while (!Works(day)) day = day.AddDays(1);
        return day;
    }

    /// <summary>The lines a week expected of an item that week, and their pieces.</summary>
    private (double Lines, double Size) Wanted(Item item, DateOnly monday)
    {
        int left = (_settings.AsOf.DayNumber - monday.DayNumber) / 7, place = monday.DayNumber / 7 % 4;
        return item.Kind switch
        {
            Demand.Fading when left < 20 => (0.4, 1.5),
            Demand.Monthly => place == 0 ? (item.Rate * 2, item.Size * 1.4) : place == 1 ? (item.Rate, 1.3) : (0, 1),
            Demand.Burst when left < 3 => (9, 5),
            _ => (item.Rate, item.Size),
        };
    }

    private void TakeOrders(IReadOnlyList<Item> items, IReadOnlyList<Item[]> together, string[] customers, Random random, int number)
    {
        List<(DateOnly Day, Item Item, int Quantity, string Customer)> asked = [];
        string Customer() => customers[(int)(customers.Length * Math.Pow(random.NextDouble(), 2.4))];
        DateOnly first = Monday(_settings.Start);
        foreach (Item item in items)
        {
            if (item.Kind == Demand.None) continue;
            string[] regulars = [Customer(), Customer(), Customer()];
            if (item.Kind == Demand.Once)
            {
                for (int n = random.NextDouble() < 0.25 ? 2 : 1; n > 0; n--)
                    asked.Add((Workday(_settings.Start.AddDays(random.Next(_settings.AsOf.DayNumber - _settings.Start.DayNumber - 2))), item, Draw.Pieces(random, item.Size), regulars[0]));
                continue;
            }
            for (DateOnly monday = first; monday <= _settings.AsOf; monday = monday.AddDays(7))
            {
                var (lines, size) = Wanted(item, monday);
                for (int n = lines > 0 ? Draw.Poisson(random, lines) : 0; n > 0; n--)
                    asked.Add((monday.AddDays(random.Next(5)), item, Draw.Pieces(random, size), random.NextDouble() < 0.7 ? regulars[random.Next(3)] : Customer()));
            }
        }
        foreach (Item[] group in together)
        {
            double rate = 0.1 + random.NextDouble() * 0.3;
            string[] regulars = [Customer(), Customer()];
            for (DateOnly monday = first; monday <= _settings.AsOf; monday = monday.AddDays(7))
                for (int n = Draw.Poisson(random, rate); n > 0; n--)
                {
                    (DateOnly day, string customer) = (monday.AddDays(random.Next(5)), regulars[random.Next(2)]);
                    foreach (Item item in group)
                        if (random.NextDouble() < 0.85) asked.Add((day, item, random.Next(1, 3), customer));
                }
        }

        foreach (var order in asked.Where(a => a.Day >= a.Item.From && a.Day <= a.Item.To && a.Day >= _settings.Start && a.Day <= _settings.AsOf)
            .GroupBy(a => (a.Day, a.Customer)).OrderBy(g => g.Key.Day).ThenBy(g => g.Key.Customer, StringComparer.Ordinal))
        {
            double kind = random.NextDouble();
            (string type, string? work) = kind < 0.83 ? ("1", null) : kind < 0.86 ? ("9", null) : ("S", kind < 0.94 ? "REP" : kind < 0.99 ? "KIT" : "SPW");
            DateOnly wanted = random.NextDouble() < 0.88 ? order.Key.Day : Workday(order.Key.Day.AddDays(random.Next(5, 80)));
            bool holds = type == "1" && order.Key.Day > _settings.AsOf.AddDays(-150) && order.Key.Day < _settings.AsOf.AddDays(-20) && random.NextDouble() < 0.006;
            (string name, int line) = ($"S{++number}", 0);
            foreach (var asking in order.GroupBy(o => o.Item))
            {
                int quantity = asking.Sum(a => a.Quantity);
                DateOnly changed = Workday(order.Key.Day.AddDays(random.Next(1, 5)));
                bool change = random.NextDouble() < 0.03 && changed <= _settings.AsOf && changed <= wanted;
                Orders.Add(new()
                {
                    Order = name, Number = ++line, Item = asking.Key, Customer = order.Key.Customer, Type = type, Work = work, Ordered = order.Key.Day, Wanted = wanted, Holds = holds,
                    Quantity = quantity, Before = change ? quantity + random.Next(1, 4) : null, Changed = change ? changed : null,
                });
            }
        }
    }

    private static DateOnly Monday(DateOnly day) => day.AddDays(-((int)day.DayOfWeek + 6) % 7);

    /// <summary>The days a PO line takes in all, as the buyer thinks.</summary>
    private static double Lead(Item item) => item.Vendor == null ? 14 : item.Vendor.PrepareDays + item.Vendor.Modes.First(m => m.Mode == item.Mode).MasterDays;

    private static double Daily(Item item) => (item.PiecesAWeek * item.Belief + item.PassedOn) / 7;

    private static double ReorderPoint(Item item) => Daily(item) < 0.02 ? 0 : Daily(item) * (Lead(item) + 10) + 1.1 * Math.Sqrt(Daily(item) * (Lead(item) + 10) * item.Size);

    private void Run()
    {
        ILookup<DateOnly, OrderLine> due = Orders.ToLookup(o => o.Wanted);
        foreach (Item item in _items)
        {
            double daily = Daily(item);
            _stock[item] = item.From > _settings.Start ? 0 : item.Kind switch
            {
                Demand.None => _random.NextDouble() < 0.08 ? Draw.Pieces(_random, 2) : 0,
                Demand.Once => _random.NextDouble() < 0.45 ? Draw.Pieces(_random, 2.5) : 0,
                _ => (int)Math.Ceiling(ReorderPoint(item) + daily * 20 * _random.NextDouble()),
            };
            (_onOrder[item], _waiting[item]) = (0, []);
        }
        int job = 900_000;
        for (DateOnly day = _settings.Start; day <= _settings.AsOf; day = day.AddDays(1))
        {
            if (day == _settings.From)
                foreach (Item item in _items.Where(i => _stock[i] > 0)) Ledger.Add(new(day, item, "OPENING", _stock[item], _stock[item], ""));
            if (_arriving.Remove(day, out List<(PurchaseLine Line, Batch Batch)>? came))
                foreach (var (line, batch) in came)
                {
                    _onOrder[line.Item] -= batch.Quantity;
                    Move(day, line.Item, line.Item.Source == null ? "RECEIPT" : "TRANSFER IN", batch.Quantity, line.Order);
                    Serve(day, line.Item);
                }
            foreach (OrderLine order in due[day])
            {
                if (order.Holds) continue;
                _waiting[order.Item].Add(order);
                Serve(day, order.Item);
            }
            if (_sending.Remove(day, out List<OrderLine>? leaving))
                foreach (OrderLine order in leaving)
                {
                    _waiting[order.Item].Add(order);
                    Serve(day, order.Item);
                }
            if (!Works(day)) continue;
            Return(day);
            foreach (Item kit in _items.Where(i => i.Parts != null)) Pack(day, kit, ref job);
            Reorder(day);
        }
    }

    private void Move(DateOnly day, Item item, string type, int quantity, string reference)
    {
        _stock[item] += quantity;
        if (day >= _settings.From) Ledger.Add(new(day, item, type, quantity, _stock[item], reference));
    }

    /// <summary>The oldest orders first, each whole or not at all.</summary>
    private void Serve(DateOnly day, Item item)
    {
        List<OrderLine> waiting = _waiting[item];
        while (waiting.Count > 0 && waiting[0].Quantity <= _stock[item])
        {
            OrderLine next = waiting[0];
            next.Shipped = day;
            bool moved = _transfers.TryGetValue(next, out PurchaseLine? there);
            Move(day, item, moved ? "TRANSFER OUT" : "SHIPMENT", -next.Quantity, next.Order);
            // What leaves here is what comes there.
            if (moved) Ship(there!, new(next.Quantity, day, Workday(day.AddDays(_random.Next(1, 3))), there!.Mode));
            waiting.RemoveAt(0);
        }
    }

    private void Ship(PurchaseLine line, Batch batch)
    {
        if (!line.Batches.Contains(batch)) line.Batches.Add(batch);
        (_arriving.TryGetValue(batch.Arrives, out List<(PurchaseLine, Batch)>? that) ? that : _arriving[batch.Arrives] = []).Add((line, batch));
    }

    /// <summary>The next day a truck goes to the branch, Tuesdays and Fridays, after <paramref name="day"/>.</summary>
    private static DateOnly TruckDay(DateOnly day)
    {
        do day = day.AddDays(1); while (day.DayOfWeek is not (DayOfWeek.Tuesday or DayOfWeek.Friday));
        return day;
    }

    private void Return(DateOnly day)
    {
        if (_random.NextDouble() >= 0.04) return;
        OrderLine[] sold = [.. Orders.Where(o => o.Shipped is DateOnly s && s < day && s > day.AddDays(-40) && o.Quantity > 0 && o.Work == null && o.Type == "1").Take(400)];
        if (sold.Length == 0) return;
        OrderLine back = sold[_random.Next(sold.Length)];
        Orders.Add(new() { Order = $"R{900_000 + Orders.Count}", Number = 1, Item = back.Item, Customer = back.Customer, Type = "S", Work = "REP", Ordered = day, Wanted = day, Quantity = -1, Shipped = day });
        Move(day, back.Item, "RETURN", 1, back.Order);
        Serve(day, back.Item);
    }

    /// <summary>Kits are packed here from their parts, where they are there, when few are left.</summary>
    private void Pack(DateOnly day, Item kit, ref int job)
    {
        if (_stock[kit] - _waiting[kit].Sum(w => w.Quantity) > 1 || kit.Parts!.Any(p => _stock[p.Part] < p.Each * 4)) return;
        string order = $"J{++job}";
        int line = 0;
        foreach (var (part, each) in kit.Parts!)
        {
            Orders.Add(new() { Order = order, Number = ++line, Item = part, Customer = "WORKSHOP", Type = "S", Work = "ASX", Ordered = day, Wanted = day, Quantity = each * 4, Shipped = day });
            Move(day, part, "KIT ISSUE", -each * 4, order);
        }
        Orders.Add(new() { Order = order, Number = ++line, Item = kit, Customer = "WORKSHOP", Type = "S", Work = "ASX", Ordered = day, Wanted = day, Quantity = -4, Shipped = day });
        Move(day, kit, "KIT RECEIPT", 4, order);
        Serve(day, kit);
    }

    private void Reorder(DateOnly day)
    {
        List<PurchaseLine> placed = [];
        foreach (var (item, index) in _items.Select((item, i) => (item, i)))
        {
            // Each item is looked at on its own day of the week.
            if (index % 5 != (int)day.DayOfWeek - 1 || item.Vendor == null || day >= item.Forgotten || day > item.To || day < item.From) continue;
            if (!item.Vendor.Active && day > _settings.AsOf.AddDays(-110)) continue;
            if (item.Kind == Demand.None) continue;
            int position = _stock[item] + _onOrder[item] - _waiting[item].Sum(w => w.Quantity);
            double point = ReorderPoint(item);
            if (point > 0 ? position > point : position >= 0) continue;
            int wanted = Math.Max((int)Math.Ceiling(point + Daily(item) * (item.Mode == "Vessel" ? 45 : 25)) - position, 1);
            int quantity = (wanted + item.Moq - 1) / item.Moq * item.Moq;
            PurchaseLine line = new() { Order = "", Number = 0, Item = item, Entered = day, Quantity = quantity, Mode = item.Mode, Batches = item.Source == null ? [.. Shipments(item, day, quantity)] : [] };
            _onOrder[item] += quantity;
            foreach (Batch b in line.Batches) Ship(line, b);
            placed.Add(line);
        }
        foreach (var order in placed.GroupBy(p => (p.Item.Vendor!.Code, p.Mode, p.Item.Warehouse)))
        {
            string name = $"P{++_purchases}";
            int number = 0;
            foreach (PurchaseLine line in order) (line.Order, line.Number) = (name, ++number);
        }
        Purchases.AddRange(placed);

        // The branch's purchase is the main warehouse's transfer order, to leave by the next truck.
        PurchaseLine[] transfers = [.. placed.Where(p => p.Item.Source != null)];
        if (transfers.Length == 0) return;
        (string moved, DateOnly truck) = ($"T{++_moved}", TruckDay(day));
        foreach (var (there, n) in transfers.Select((t, n) => (t, n)))
        {
            OrderLine here = new() { Order = moved, Number = n + 1, Item = there.Item.Source!, Customer = MockWorld.BranchCustomer, Type = "9", Ordered = day, Wanted = truck, Quantity = there.Quantity };
            Orders.Add(here);
            _transfers[here] = there;
            (_sending.TryGetValue(truck, out List<OrderLine>? that) ? that : _sending[truck] = []).Add(here);
        }
    }

    /// <summary>When the vendor ships a line, in how many parts, and when they come.</summary>
    private Batch[] Shipments(Item item, DateOnly entered, int quantity)
    {
        Vendor vendor = item.Vendor!;
        double prepare = vendor.PrepareDays * Math.Exp(0.45 * Draw.Normal(_random));
        if (_random.NextDouble() < 0.012) prepare += _random.Next(60, 130); // stuck: somebody is to ask
        int parts = quantity >= 4 && _random.NextDouble() < item.Splits ? _random.Next(2, 4) : 1;
        List<Batch> batches = [];
        DateOnly ready = entered.AddDays((int)Math.Ceiling(prepare));
        for (int i = 0, left = quantity; i < parts; i++, ready = ready.AddDays(_random.Next(6, 16)))
        {
            int some = i == parts - 1 ? left : Math.Max(1, quantity / parts);
            left -= some;
            var (_, _, least, most) = vendor.Modes.First(m => m.Mode == item.Mode);
            // Ships sail on Thursdays; what else goes when it is ready.
            DateOnly invoiced = item.Mode == "Vessel" ? ready.AddDays((4 - (int)ready.DayOfWeek + 7) % 7) : Workday(ready);
            int days = _random.Next(least, most + 1);
            // Booked by sea and sent along with a flight; booked by air, too big, and shipped.
            if (item.Mode == "Vessel" && item.Group[0] != 'L' && _random.NextDouble() < 0.04) days = _random.Next(5, 12);
            if (item.Mode == "Air" && item.Group[0] != 'L' && _random.NextDouble() < 0.015) days = _random.Next(18, 32);
            batches.Add(new(some, invoiced, Workday(invoiced.AddDays(Math.Max(days, invoiced == entered ? 1 : 0))), item.Mode));
        }
        return [.. batches];
    }
}
