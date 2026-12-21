using Microsoft.Data.Sqlite;
using QMS.Core.Freight;
using QMS.Core.Decisions;
using QMS.Core.Shipments;

namespace QMS.Mock;

/// <summary>
/// The shipments the EDI would have sent: the international invoices of the sea and air shipments (all from abroad), with
/// their lines, packing lists and document links, and the charges at the port planners would have entered (but those of
/// the last two weeks, not yet billed). They are the shipments of PO_FREIGHT_CHARGE, by the same numbers and freight.
/// </summary>
internal static class MockShipments
{
    public const string By = "mock";

    public static void Write(string overrides, string database, MockSettings s, MockBusiness business)
    {
        Random random = new(s.Seed + 7);
        DateOnly today = s.AsOf;
        Dictionary<string, double> freight = [];
        using (SqliteConnection connection = new(new SqliteConnectionStringBuilder { DataSource = database, Mode = SqliteOpenMode.ReadOnly, Pooling = false }.ToString()))
        {
            connection.Open();
            using SqliteCommand command = connection.CreateCommand();
            command.CommandText = "SELECT ShipmentNum, FreightCharge FROM PO_FREIGHT_CHARGE";
            using SqliteDataReader r = command.ExecuteReader();
            while (r.Read()) freight[r.GetString(0)] = r.GetDouble(1);
        }
        // As MockDatabase numbers them for PO_FREIGHT_CHARGE.
        var groups =
            (from l in business.Purchases
             where l.Item.Vendor!.GlobalCode != null
             from b in l.Batches.Select((b, n) => (Batch: b, N: n))
             where b.Batch.Invoiced >= s.From && b.Batch.Invoiced <= today
             group (Line: l, b.Batch, b.N) by (Day: b.Batch.Invoiced, l.Mode, Vendor: l.Item.Vendor!, l.Item.Warehouse) into g
             orderby g.Key.Day, g.Key.Vendor.Code, g.Key.Mode, g.Key.Warehouse
             select g).Select((g, n) => (No: $"M{700_000 + n}", Group: g)).ToList();
        List<Shipment> shipments = [];
        List<ShipmentPackage> packages = [];
        List<(string No, string Kind, decimal Amount)> charges = [];
        List<(string No, string Kind, string Link)> documents = [];
        List<ShipmentContainer> containers = [];
        Random numbering = new(s.Seed + 9);
        foreach (var (no, g) in groups)
        {
            if (g.Key.Mode is not ("Vessel" or "Air") || !freight.TryGetValue(no, out double charged)) continue;
            bool sea = g.Key.Mode == "Vessel";
            double net = Math.Round(g.Sum(x => x.Line.Item.Kg * x.Batch.Quantity), 1), gross = Math.Round(net * 1.15, 1), litres = Math.Round(g.Sum(x => x.Line.Item.Litres * x.Batch.Quantity), 1);
            DateOnly delivered = g.Min(x => x.Batch.Arrives), arrived = delivered.AddDays(sea ? -3 : -1);
            if (arrived < g.Key.Day) arrived = g.Key.Day;
            // What has not happened by the day the data are of is not known yet.
            DateOnly? arrivedSaid = arrived <= today ? arrived : null, deliveredSaid = delivered <= today ? delivered : null;
            string invoice = $"INV-{no}";
            decimal goods = Math.Round((decimal)g.Sum(x => x.Line.Item.Cost * x.Batch.Quantity) / (decimal)Yen(g.Key.Vendor.Currency, g.Key.Day), 2);
            shipments.Add(new(no, g.Key.Mode, new(FreightNode.Vendor, g.Key.Vendor.Code), new(FreightNode.Warehouse, g.Key.Warehouse), FreightNode.SharedPort.Code, g.Key.Day,
                arrivedSaid, deliveredSaid, net, Math.Max(gross, 0.1), litres, ShipmentSources.Edi,
                [new(invoice, g.Key.Day, g.Key.Vendor.Currency, goods, Math.Round((decimal)charged, 2))],
                [.. g.Select(x => new ShipmentLine(invoice, x.Line.Order, x.Line.Batches.Count == 1 ? $"{x.Line.Number}" : $"{x.Line.Number}-{x.N + 1}", x.Line.Item.Number, x.Batch.Quantity))],
                // As the carrier weighed it: the packed volume at the mode's kilograms a cubic metre, if more than the gross weight.
                ChargeableKg: Math.Round(Math.Max(Math.Max(gross, 0.1), litres * 1.33 / 1000 * ChargeBases.KgPerM3(g.Key.Mode)), 1)));
            // Cartons of up to 30 kg by air (pallets of 250 kg for a heavy one), pallets of up to 600 kg by sea, packed a third larger than the goods.
            bool palleted = sea || gross > 300;
            int count = Math.Max(1, (int)Math.Ceiling(gross / (sea ? 600 : palleted ? 250 : 30)));
            for (int p = 0; p < count; p++)
            {
                double each = litres * 1.33 / count, height = palleted ? Math.Clamp(each / (110 * 110 / 1000.0), 15, 180) : Math.Round(Math.Cbrt(each * 1000), 0);
                packages.Add(new(no, $"{p + 1}", palleted ? 110 : height, palleted ? 110 : height, Math.Round(height, 0), Math.Round(net / count, 1), Math.Round(gross / count + (palleted ? 22 : 0.8), 1)));
            }
            // A heavy or bulky sea shipment fills 20GP containers of its own (18 t, 28 m³ each); the rest goes LCL.
            if (sea && (gross >= 9_000 || litres * 1.33 >= 20_000))
                for (int k = 0, n = (int)Math.Ceiling(Math.Max(gross / 18_000, litres * 1.33 / 28_000)); k < n; k++)
                    containers.Add(new(no, $"MOCU{numbering.Next(1_000_000, 9_999_999)}", "20GP", $"S{numbering.Next(100_000, 999_999)}"));
            documents.Add((no, DocumentKinds.Invoice, $"https://documents.example.com/shipments/{no}/invoice.pdf"));
            documents.Add((no, sea ? DocumentKinds.BillOfLading : DocumentKinds.AirWaybill, $"https://documents.example.com/shipments/{no}/{(sea ? "bill-of-lading" : "air-waybill")}.pdf"));
            if (g.Key.Day > today.AddDays(-14)) continue;
            charges.Add((no, ChargeKinds.Customs, sea ? 11_800 : 9_800));
            charges.Add((no, ChargeKinds.DomesticFreight, Math.Round((decimal)((sea ? 18_000 + 6 * gross : 4_500 + 15 * gross) * (0.9 + 0.2 * random.NextDouble())), 0)));
            if (sea && gross > 1_000) charges.Add((no, ChargeKinds.Devanning, 15_000));
            if (random.NextDouble() < 0.2) charges.Add((no, ChargeKinds.Duty, Math.Round(goods * (decimal)Yen(g.Key.Vendor.Currency, g.Key.Day) * 0.034m, 0)));
        }
        if (shipments.Count == 0) return;
        ShipmentStore store = new(overrides);
        store.SetAll(shipments, By, $"{shipments.Count} shipments received by EDI (mock).");
        store.SetPackages(packages, By, "Packing lists received by EDI (mock).");
        if (containers.Count > 0) store.SetContainers(containers, By, "Containers from the bills of lading (mock).");
        store.AddAll(charges.Select(c => (c.No, c.Kind, "JPY", c.Amount)), documents, By);
        Loadings(overrides, shipments, new Random(s.Seed + 8));
    }

    /// <summary>
    /// The loadings planners settled with the vendors before the sea shipments went: most sailings, a tenth of the lines
    /// left out (shipped unplanned), a fifth agreed a week before they went (shipped late); settled ten days ahead.
    /// </summary>
    private static void Loadings(string overrides, List<Shipment> shipments, Random random)
    {
        LoadingAgreements agreements = new(overrides);
        foreach (Shipment s in shipments.Where(s => s.Mode == FreightModes.Vessel).OrderBy(s => s.Shipped).ThenBy(s => s.ShipmentNo, StringComparer.Ordinal))
        {
            if (random.NextDouble() < 0.15) continue;
            DateOnly monday = s.Shipped.AddDays(-(((int)s.Shipped.DayOfWeek + 6) % 7));
            DateOnly week = random.NextDouble() < 0.2 ? monday.AddDays(-7) : monday;
            (string, string, DateOnly?)[] lines = [.. s.Lines.Select(l => (l.PONUM, LoadingActuals.Base(l.POLINE))).Distinct()
                .Where(_ => random.NextDouble() >= 0.08).Select(l => (l.PONUM, l.Item2, (DateOnly?)week))];
            if (lines.Length > 0) agreements.Settle(lines, By, week.AddDays(-10).ToDateTime(new TimeOnly(9, 0)));
        }
    }

    private static double Yen(string currency, DateOnly day) => MockDatabase.Rate(currency, day) is var r && currency != "JPY" ? r : 1;
}
