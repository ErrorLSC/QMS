using System.Globalization;
using Microsoft.Data.Sqlite;
using QMS.Core.Fcl;
using QMS.Core.Freight;
using QMS.Core.Network;

namespace QMS.Mock;

/// <summary>What was made: the file, its tables and their rows.</summary>
public sealed record Mocked(string Database, string Settings, IReadOnlyList<(string Table, int Rows)> Tables);

/// <summary>
/// A test environment: a warehouse's SQLite database of an invented business, as `qms lake import` reads the real one, and
/// the settings for it. Nothing in it is taken from a business that is or was, but where the bins of the main warehouse were.
/// </summary>
/// <remarks>
/// Invented through and through: the items, their names, the vendors, the customers, every order. It is made from a seed, and
/// never reads a real database. How often items are ordered, how long vendors take and how much goes by sea are like a
/// spare-parts warehouse's, in round figures. It has what the real ERP would not give: STOCK_LEDGER, every movement of the stock.
/// </remarks>
public static class MockDatabase
{
    public const string Database = "warehouse.db", Settings = "qms.toml", Ledger = "STOCK_LEDGER", FloorCode = MockWorld.Floor;

    /// <summary>The warehouses whose bins are on the map: the main one, and a regional branch of a fifth its floor.</summary>
    public static readonly IReadOnlyList<string> Mapped = [MockWorld.Main, MockWorld.Branch];

    /// <summary>Writes the database and the settings to <paramref name="folder"/>.</summary>
    /// <exception cref="IOException">There is a database already.</exception>
    public static Mocked Write(string folder, MockSettings? settings = null)
    {
        MockSettings s = settings ?? MockSettings.Default;
        Directory.CreateDirectory(folder);
        string path = Path.Combine(folder, Database), toml = Path.Combine(folder, Settings);
        if (File.Exists(path)) throw new IOException($"{path} is there already.");
        Random random = new(s.Seed);
        MockWorld world = new(s, random);
        MockBusiness business = new(s, world, random, new Random(s.Seed + 2));

        List<(string, int)> written = [];
        using (SqliteConnection connection = new(new SqliteConnectionStringBuilder { DataSource = path, Pooling = false }.ToString()))
        {
            connection.Open();
            using SqliteTransaction all = connection.BeginTransaction();
            foreach (var (name, columns, rows) in Tables(s, world, business, random)) written.Add((name, Write(connection, name, columns, rows)));
            all.Commit();
        }
        if (!File.Exists(toml))
        {
            using Stream from = typeof(MockDatabase).Assembly.GetManifestResourceStream("mock.toml")!;
            using FileStream to = File.Create(toml);
            from.CopyTo(to);
        }
        Tariffs(Path.Combine(folder, Overrides));
        MockShipments.Write(Path.Combine(folder, Overrides), path, s, business);
        return new(path, toml, written);
    }

    /// <summary>The planners' file the settings name.</summary>
    public const string Overrides = "overrides.db";

    /// <summary>
    /// The freight tariffs planners would have entered: parcels to the branch from either warehouse, the common trucks
    /// between any warehouses, a 20GP from any vendor to the port, and the sea charges at the port (35,000 yen a sailing, and
    /// a charge by chargeable weight planning does not take yet); round figures, nobody's tariff. The sea lanes' LCL charges
    /// are those fitted to the freight invoices.
    /// </summary>
    private static void Tariffs(string overrides)
    {
        FreightNode warehouses = new(FreightNode.Warehouse, FreightNode.Any);
        new FreightTariffs(overrides).SetAll(
            [new FreightRate(FreightModes.Courier, warehouses, new(FreightNode.Warehouse, MockWorld.Branch), 1_500, 20_000)],
            [
                .. TruckType.Common.Select(t => new FreightUnit(FreightModes.Truck, warehouses, warehouses, t.Name, t.Price, t.Kg, t.Litres, t.LengthM)),
                new FreightUnit(FreightModes.Vessel, new(FreightNode.Vendor, FreightNode.Any), FreightNode.SharedPort, ContainerType.Standard, 170_000, ContainerType.StandardKg, ContainerType.StandardLitres),
            ],
            [
                new FreightNodeCharge(FreightModes.Vessel, FreightNode.SharedPort, QMS.Core.Shipments.ChargeKinds.Customs, ChargeBases.Shipment, 11_800),
                new FreightNodeCharge(FreightModes.Vessel, FreightNode.SharedPort, QMS.Core.Shipments.ChargeKinds.DomesticFreight, ChargeBases.Shipment, 18_000),
                new FreightNodeCharge(FreightModes.Vessel, FreightNode.SharedPort, QMS.Core.Shipments.ChargeKinds.Handling, ChargeBases.Miscellaneous, 5_200),
                new FreightNodeCharge(FreightModes.Vessel, FreightNode.SharedPort, QMS.Core.Shipments.ChargeKinds.DomesticFreight, ChargeBases.ChargeableKg, 6, 1_000),
            ], "mock");
    }

    private static int Write(SqliteConnection connection, string table, string columns, IEnumerable<object?[]> rows)
    {
        string[] names = [.. columns.Split(',').Select(c => c.Trim())];
        using SqliteCommand create = connection.CreateCommand();
        create.CommandText = $"CREATE TABLE {table} ({columns})";
        create.ExecuteNonQuery();
        using SqliteCommand insert = connection.CreateCommand();
        insert.CommandText = $"INSERT INTO {table} VALUES ({string.Join(", ", names.Select((_, i) => $"$p{i}"))})";
        SqliteParameter[] values = [.. names.Select((_, i) => insert.Parameters.Add(new SqliteParameter { ParameterName = $"$p{i}" }))];
        int count = 0;
        foreach (object?[] row in rows)
        {
            for (int i = 0; i < row.Length; i++) values[i].Value = row[i] switch { null => DBNull.Value, DateOnly d => Text(d), object v => v };
            insert.ExecuteNonQuery();
            count++;
        }
        return count;
    }

    private static string Text(DateOnly day) => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    private static IEnumerable<(string Name, string Columns, IEnumerable<object?[]> Rows)> Tables(MockSettings s, MockWorld world, MockBusiness business, Random random)
    {
        // Each item where it is kept; its master data are one.
        Item[] kept = [.. world.Items, .. world.BranchItems];
        List<PurchaseLine> purchases = business.Purchases;
        IReadOnlyDictionary<Item, int> stock = business.Stock;
        DateOnly today = s.AsOf;
        yield return ("IWM", "Warehouse TEXT, LDESC TEXT, COUNTRYCODE TEXT, STATUSCODE INTEGER",
            [[MockWorld.Main, "MOCK MAIN WAREHOUSE", "JP", 1], [MockWorld.Long, "MOCK LONG GOODS YARD", "JP", 1], [MockWorld.Branch, "MOCK REGIONAL BRANCH", "JP", 1]]);
        yield return ("ILM", "Warehouse TEXT, WLOC TEXT, WDESC TEXT, X REAL, Y REAL, Z REAL, WLTYP TEXT, WZONE TEXT, VOLCAP INTEGER, WEIGHTCAP INTEGER",
            world.Bins.Select(b => new object?[] { b.Warehouse, b.WLOC, "", b.X, b.Y, b.Z, b.WLTYP, "", 0, 0 }));
        yield return ("IIM", "IITYP TEXT, ITEMNUM TEXT, IDESC TEXT, IDSCE TEXT, IVEND TEXT, VNDNAM TEXT, ISCST REAL, CXPPLC TEXT, PGC TEXT, GAC TEXT, NETWEIGHT_KG REAL, RPFLAG TEXT",
            world.Items.Select(i => new object?[] { "S", i.Number, i.Name, "", i.Vendor?.Code ?? "", i.Vendor?.Name ?? "", i.Cost, i.Line, i.Group, i.Group, i.WeightKnown ? i.Kg : null, i.Successor != null ? "Y" : null }));
        yield return ("IWI", "Warehouse TEXT, ITEMNUM TEXT, WLOTS INTEGER, WLEAD INTEGER, WLOC TEXT, WSAFE INTEGER, MOQ INTEGER",
            kept.Select(i => new object?[] { i.Warehouse, i.Number, 1, i.Vendor == null ? 14 : (int)i.Vendor.PrepareDays + i.Vendor.Modes[0].MasterDays, i.Bin, 0, i.Moq }));
        yield return ("DPS", "ITEMNUM_PARENT TEXT, ITEMNUM_CHILD TEXT, PSCQTY INTEGER, TYPE TEXT, USING_EXISTING TEXT",
            world.Items.Where(i => i.Successor != null).Select(i => new object?[] { i.Number, i.Successor!.Number, 1, "1", "Y" }));
        yield return ("VENDOR_MASTER", "VendorCode TEXT, VendorName TEXT, TransportMode TEXT, TransportLeadTimeDays INTEGER, VendorType TEXT, GlobalCode TEXT, IS_ACTIVE TEXT",
            world.Vendors.SelectMany(v => v.Modes.Select(m => new object?[] { v.Code, v.Name, m.Mode, m.MasterDays, v.Type, v.GlobalCode, v.Active ? "Y" : "N" })));
        // Who supplies whom: the branch is sent its goods from the main warehouse and the yard run with it, and sends none
        // back. By parcel or by truck: what they cost is the freight tariffs' (Tariffs), not the ERP's.
        yield return (SupplyLanes.Table, "FromWarehouse TEXT, ToWarehouse TEXT, VendorCode TEXT, TransportMode TEXT, IS_ACTIVE TEXT",
            [[MockWorld.Main, MockWorld.Branch, MockWorld.InternalVendor, "Truck", "Y"], [MockWorld.Long, MockWorld.Branch, MockWorld.YardVendor, "Truck", "Y"]]);
        // The branch orders as a customer of its own code, and that is no demand; everyone else's orders are.
        // Its customer type (the Demand Priority module's): every fifth a key account, the rest dealers; the branch none.
        yield return (Customer.Table, "CustomerCode TEXT, CustomerName TEXT, IS_DEMAND TEXT, CustomerType TEXT",
            world.Customers.Concat(world.BranchCustomers).Select((c, n) => new object?[] { c, $"Mock customer {c}", "Y", n % 5 == 0 ? "KEY" : "DEALER" })
                .Append([MockWorld.BranchCustomer, "Mock Regional Branch", "N", null]));
        yield return ("CHANGELOG_IWI", "ITEMNUM TEXT, Warehouse TEXT, FIELD_NAME TEXT, OLD_VALUE TEXT, NEW_VALUE TEXT, CHANGE_DATE DATE, CHANGE_REASON TEXT",
            world.Items.Where((_, n) => n % 97 == 0).Select(i => new object?[] { i.Number, i.Warehouse, "WLEAD", "30", "21", today.AddDays(-random.Next(30, 300)), "ERP Sync" }));

        // The order lines; one that was changed has both its versions, the later one marked.
        OrderLine[] orders = [.. business.Orders.Where(o => o.Ordered >= s.From).OrderBy(o => o.Ordered).ThenBy(o => o.Order, StringComparer.Ordinal).ThenBy(o => o.Number)];
        // An order's priority, the same on each of its lines: about one in twelve has one, 1 (machine down) to 3; from a Random of
        // its own, so that nothing else of the business changes.
        Random urgency = new(20261221);
        Dictionary<string, int?> priorities = [];
        int? Priority(OrderLine o) => priorities.TryGetValue(o.Order, out int? p) ? p : priorities[o.Order] = urgency.Next(12) == 0 ? urgency.Next(1, 4) : null;
        object?[] Line(OrderLine o, int quantity, int changed, DateOnly? day) =>
            [o.Order, $"{o.Number}", o.Item.Warehouse, o.Type, o.Customer, o.Ordered, o.Item.Number, (double)quantity, o.Wanted, o.Shipped ?? o.Wanted, o.Work, changed, day, changed == 1 ? "Field(s) changed: LQORD" : null, Priority(o)];
        yield return ("DEMANDHISTORY_RAW", "LORD TEXT, LLINE TEXT, Warehouse TEXT, HDTYP TEXT, HCUST TEXT, LODTE DATE, ITEMNUM TEXT, LQORD FLOAT, LRDTE DATE, LSDTE DATE, SBSWKT TEXT, IS_CHANGED INTEGER, CHANGE_DATE DATE, CHANGE_REASON TEXT, ORDER_PRIORITY INTEGER",
            orders.Select(o => Line(o, o.Before ?? o.Quantity, 0, null)).Concat(orders.Where(o => o.Changed != null).Select(o => Line(o, o.Quantity, 1, o.Changed))));

        // Delivered, on its way, not shipped yet.
        static string Part(PurchaseLine l, int batch) => l.Batches.Count == 1 ? $"{l.Number}" : $"{l.Number}-{batch + 1}";
        yield return ("PO_DELIVERY_HISTORY_RAW", "PONUM TEXT, POLINE TEXT, VendorCode TEXT, Warehouse TEXT, ITEMNUM TEXT, OrderedQty REAL, ReceivedQty REAL, POEntryDate DATE, InvoiceDate DATE, ActualDeliveryDate DATE, PrepareTime INTEGER, TransportTime INTEGER, TotalLeadTime INTEGER, TransportMode TEXT, IsClosed TEXT",
            from l in purchases
            from b in l.Batches.Select((b, n) => (Batch: b, N: n))
            where b.Batch.Arrives <= today && b.Batch.Arrives >= s.From
            orderby b.Batch.Arrives, l.Order, l.Number, b.N
            let prepare = b.Batch.Invoiced.DayNumber - l.Entered.DayNumber
            let transport = b.Batch.Arrives.DayNumber - b.Batch.Invoiced.DayNumber
            select new object?[]
            {
                l.Order, Part(l, b.N), l.Item.Vendor!.Code, l.Item.Warehouse, l.Item.Number, (double)l.Quantity, (double)b.Batch.Quantity, l.Entered, b.Batch.Invoiced, b.Batch.Arrives, prepare, transport,
                prepare + transport, l.Mode, l.Arrived(today) == l.Quantity ? "Y" : "N",
            });
        List<object?[]> open = [];
        Dictionary<Item, int> coming = [];
        foreach (PurchaseLine l in purchases.Where(l => l.Arrived(today) < l.Quantity))
        {
            void Open(string line, int left, int shipped, DateOnly? invoice, string comment) =>
                open.Add([l.Order, line, l.Item.Number, l.Item.Warehouse, l.Item.Vendor!.Code, (double)l.Quantity, (double)left, (double)shipped, l.Entered, invoice, l.Mode, "UR", comment, (double)left]);
            coming[l.Item] = coming.GetValueOrDefault(l.Item) + l.Quantity - l.Arrived(today);
            // A domestic vendor sends no invoice ahead, but says when it comes: some of them surely.
            bool domestic = l.Mode == "Truck" && l.Item.Source == null;
            foreach (var (b, n) in l.Batches.Select((b, n) => (b, n)).Where(b => !domestic && b.b.Arrives > today && b.b.Invoiced <= today)) Open(Part(l, n), 0, b.Quantity, b.Invoiced, "");
            Batch[] rest = [.. l.Batches.Where(b => b.Arrives > today && (domestic || b.Invoiced > today))];
            // A transfer the main warehouse has not sent yet: nobody knows when it will.
            if (l.Batches.Count == 0) Open($"{l.Number}", l.Quantity, 0, null, "");
            if (rest.Length == 0) continue;
            double said = random.NextDouble();
            if (domestic) Open($"{l.Number}", rest.Sum(b => b.Quantity), 0, said < 0.05 ? today.AddDays(-random.Next(8, 30)) : rest[0].Arrives, said < 0.7 ? "DELIVERY DATE CONFIRMED" : "TBC");
            // What is left of a line partly on its way takes the next part's number.
            else Open(l.Batches.Any(b => b.Arrives > today && b.Invoiced <= today) ? Part(l, l.Batches.Count - rest.Length) : $"{l.Number}", rest.Sum(b => b.Quantity), 0, null, "");
        }
        yield return ("PO_INTRANSIT_RAW", "PONUM TEXT, POLINE TEXT, ITEMNUM TEXT, Warehouse TEXT, VendorCode TEXT, OrderedQty REAL, RemainingQty REAL, InTransitQty REAL, POEntryDate DATE, InvoiceDate TEXT, TransportMode TEXT, OrderType TEXT, Comment TEXT, PQREM_Corrected REAL", open);

        // Orders hold the stock once entered, but for those wanted far off.
        Dictionary<Item, int> held = business.Orders.Where(o => o.Shipped == null && o.Quantity > 0 && o.Ordered >= s.From && o.Wanted <= today.AddDays(21)).GroupBy(o => o.Item).ToDictionary(g => g.Key, g => g.Sum(o => o.Quantity));
        Item[] counted = [.. kept.Where(i => stock[i] > 0 || held.ContainsKey(i) || coming.ContainsKey(i))];
        double Free(Item i) => stock[i] - held.GetValueOrDefault(i);
        yield return ("STKOH_IWI_AVAIL", "Warehouse TEXT, ITEMNUM TEXT, ITEMDESC TEXT, ISCST REAL, QTYOH REAL, AVAIL REAL, IONOD REAL, STOCKVAL REAL",
            counted.Select(i => new object?[] { i.Warehouse, i.Number, i.Name, i.Cost, (double)stock[i], Free(i), (double)coming.GetValueOrDefault(i), stock[i] * i.Cost }));
        yield return ("STKOH", "Warehouse TEXT, LOCATION TEXT, ITEMNUM TEXT, ITEMDESC TEXT, ISCST REAL, QTYOH REAL, AVAIL REAL, LIALOC REAL, IONOD REAL, STOCKVAL REAL, SERIAL TEXT",
            from i in kept
            let all = stock[i]
            where all > 0
            from at in i.SecondBin != null && all > 1 ? [(Bin: i.Bin, Pieces: all - all / 3 - 1 + (all == 1 ? 1 : 0)), (i.SecondBin, all / 3 + 1)] : new[] { (Bin: i.Bin.Length > 0 ? i.Bin : MockWorld.Nowhere, Pieces: all) }
            where at.Pieces > 0
            select new object?[] { i.Warehouse, at.Bin.Length > 0 ? at.Bin : MockWorld.Nowhere, i.Number, i.Name, i.Cost, (double)at.Pieces, (double)at.Pieces, 0.0, 0.0, at.Pieces * i.Cost, "NA" });

        // A shipment is what a vendor sent on one day by one mode; those without a group's code invoice no freight.
        yield return ("PO_FREIGHT_CHARGE", "InvoiceDate DATE, TransportMode TEXT, ShipmentNum TEXT, SupplierGlobalCode TEXT, InvoiceTotal FLOAT, POCurrency TEXT, ItemTotal FLOAT, Warehouse TEXT, GrossWeight FLOAT, FreightCharge FLOAT",
            (from l in purchases
             where l.Item.Vendor!.GlobalCode != null
             from b in l.Batches
             where b.Invoiced >= s.From && b.Invoiced <= today
             group (l.Item, b.Quantity) by (Day: b.Invoiced, l.Mode, Vendor: l.Item.Vendor!, l.Item.Warehouse) into g
             orderby g.Key.Day, g.Key.Vendor.Code, g.Key.Mode, g.Key.Warehouse
             select g).Select((g, n) =>
             {
                 double kg = Math.Round(g.Sum(x => x.Item.Kg * x.Quantity) * 1.15, 1), goods = g.Sum(x => x.Item.Cost * x.Quantity);
                 var (least, each) = Vendor.Freight(g.Key.Mode);
                 double rate = g.Key.Vendor.Currency == "USD" ? Rate("USD", g.Key.Day) : 1, freight = (least + each * kg) * (0.85 + 0.3 * random.NextDouble());
                 return new object?[]
                 {
                     g.Key.Day, g.Key.Mode, $"M{700_000 + n}", g.Key.Vendor.GlobalCode, Math.Round((goods + freight) / rate, 2), g.Key.Vendor.Currency, Math.Round(goods / rate, 2), g.Key.Warehouse, Math.Max(kg, 0.1), Math.Round(freight / rate, 2),
                 };
             }));
        yield return ("MULTICURRENCY", "ValidDate DATE, FromCurrency TEXT, ToCurrency TEXT, UsageType TEXT, ExchangeRate FLOAT, ExchangeMethod TEXT",
            from month in Enumerable.Range(0, (today.Year - s.From.Year) * 12 + today.Month - s.From.Month + 1).Select(m => new DateOnly(s.From.Year, s.From.Month, 1).AddMonths(m))
            from currency in new[] { "USD", "EUR", "CNY" }
            select new object?[] { month, currency, "JPY", "SPOT", Rate(currency, month), "M" });
        yield return (Ledger, "TRANS_DATE DATE, Warehouse TEXT, ITEMNUM TEXT, TRANS_TYPE TEXT, QTY REAL, BALANCE REAL, REFERENCE TEXT",
            business.Ledger.Select(l => new object?[] { l.Day, l.Item.Warehouse, l.Item.Number, l.Type, (double)l.Quantity, (double)l.Balance, l.Reference }));
    }

    /// <summary>Yen for a currency in a month: round figures that swing a little, not a market's.</summary>
    internal static double Rate(string currency, DateOnly day) =>
        Math.Round((currency switch { "USD" => 150, "EUR" => 165, _ => 21 }) * (1 + 0.05 * Math.Sin((day.Year * 12 + day.Month) / 5.0)), 4);
}
