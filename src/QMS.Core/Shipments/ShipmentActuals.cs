using QMS.Core.Freight;
using QMS.Core.LeadTime;

namespace QMS.Core.Shipments;

/// <summary>The spot rates to yen, by currency and month (MULTICURRENCY).</summary>
public sealed class SpotRates
{
    public static readonly SpotRates None = new([]);

    private readonly Dictionary<(string Currency, DateOnly Month), double> _factors = [];

    public SpotRates(IEnumerable<CurrencyRate> rates)
    {
        foreach (CurrencyRate r in rates.Where(r => r.ToCurrency == FreightCharges.Yen && r.UsageType == "SPOT"))
            if ((r.ExchangeMethod, r.ExchangeRate) switch { ("M", double m) => m, ("D", double d) when d != 0 => 1 / d, _ => (double?)null } is double f)
                _factors[(r.FromCurrency, new DateOnly(r.ValidDate.Year, r.ValidDate.Month, 1))] = f;
    }

    /// <summary>An amount in yen by the spot rate of its day's month; null where that is not known.</summary>
    public double? Yen(decimal amount, string currency, DateOnly day) =>
        currency == FreightCharges.Yen ? (double)amount
        : _factors.TryGetValue((currency, new DateOnly(day.Year, day.Month, 1)), out double f) ? (double)amount * f : null;
}

/// <summary>What the planners' file keeps of the shipments: those sent or entered, and the charges and packing lists of any.</summary>
public sealed record KeptShipments(IReadOnlyList<Shipment> Shipments, IReadOnlyList<ShipmentCharge> Charges, IReadOnlyList<ShipmentPackage> Packages,
    IReadOnlyList<ShipmentContainer>? ContainerList = null)
{
    public static readonly KeptShipments None = new([], [], []);

    public IReadOnlyList<ShipmentContainer> Containers => ContainerList ?? [];

    public static KeptShipments Of(ShipmentStore store) => new(store.All(), store.Charges(), store.Packages(), store.Containers());
}

/// <summary>
/// A shipment as it went, in yen, for calibrating by: the port it was cleared at (a sea shipment the ERP recorded without
/// one, at the port the warehouses share), its weights, the international freight of its invoices, the goods' value, and
/// the charges entered by kind (null where a currency's rate is not known). <paramref name="Billed"/>: some logistics
/// charge is entered, so that a kind without one cost nothing; a shipment without any is not billed yet.
/// </summary>
public sealed record ActualShipment(
    string ShipmentNo, string Source, string Mode, FreightNode From, FreightNode To, string? Port, DateOnly Shipped, DateOnly? Arrived, DateOnly? Delivered,
    double? GrossKg, double? Litres, double? ChargeableKg, double? FreightYen, double? GoodsYen, IReadOnlyDictionary<string, double?> ChargesYen, bool Billed,
    IReadOnlyList<string>? ContainerTypes = null)
{
    /// <summary>The types of the containers it went in, one a container; none where it went LCL, or none are recorded.</summary>
    public IReadOnlyList<string> Containers => ContainerTypes ?? [];

    /// <summary>The weight it is charged by: the carrier's, else the greater of the gross and the volume's at the mode's kilograms a cubic metre.</summary>
    public double? Charged => ChargeableKg ?? (GrossKg is double g ? Math.Max(g, (Litres ?? 0) / 1000 * ChargeBases.KgPerM3(Mode)) : null);

    /// <summary>Revenue tons: the tonnes or the cubic metres, whichever is more.</summary>
    public double? RevenueTons => GrossKg is double g ? Math.Max(g / 1000, (Litres ?? 0) / 1000) : ChargeableKg / 1000;
}

public static class ShipmentActuals
{
    /// <summary>
    /// The planners' file's shipments, and the ERP's freight invoices of numbers it has not, a shipment each number: from
    /// the vendor under the invoice's global code where there is one only, else from the global code itself.
    /// </summary>
    public static List<Shipment> Merge(IReadOnlyList<Shipment> kept, IEnumerable<FreightInvoice> erp, IEnumerable<VendorGlobalCode> vendors)
    {
        Dictionary<string, string> single = vendors.Where(v => v.GlobalCode != null).Distinct()
            .GroupBy(v => v.GlobalCode!).Where(g => g.Count() == 1).ToDictionary(g => g.Key, g => g.Single().VendorCode);
        HashSet<string> numbers = [.. kept.Select(s => s.ShipmentNo)];
        return [.. kept, .. erp.Where(i => i.ShipmentNum != "" && !numbers.Contains(i.ShipmentNum)).GroupBy(i => i.ShipmentNum).Select(g =>
        {
            FreightInvoice first = g.OrderBy(i => i.InvoiceDate).First();
            return new Shipment(g.Key, first.TransportMode ?? "", new(FreightNode.Vendor, single.GetValueOrDefault(first.SupplierGlobalCode, first.SupplierGlobalCode)),
                new(FreightNode.Warehouse, first.Warehouse ?? ""), null, first.InvoiceDate, null, null, null, g.Sum(i => i.GrossWeight), null, ShipmentSources.Erp,
                [.. g.Select(i => new ShipmentInvoice("", i.InvoiceDate, i.POCurrency ?? FreightCharges.Yen, Exact(i.ItemTotal), Exact(i.FreightCharge)))], []);
        })];
    }

    /// <summary>Each shipment in yen, with its charges by kind; the volume, where not given, that of its packing list.</summary>
    public static List<ActualShipment> Of(IEnumerable<Shipment> shipments, KeptShipments kept, SpotRates rates)
    {
        ILookup<string, ShipmentCharge> charges = kept.Charges.ToLookup(c => c.ShipmentNo);
        ILookup<string, ShipmentPackage> packages = kept.Packages.ToLookup(p => p.ShipmentNo);
        ILookup<string, ShipmentContainer> containers = kept.Containers.ToLookup(c => c.ShipmentNo);
        return [.. shipments.Select(s =>
        {
            ShipmentCharge[] mine = [.. charges[s.ShipmentNo]];
            ShipmentPackage[] packed = [.. packages[s.ShipmentNo]];
            double? litres = s.Litres ?? (packed.Length > 0 && packed.All(p => p.Litres != null) ? packed.Sum(p => p.Litres) : null);
            double? gross = s.GrossKg ?? (packed.Length > 0 && packed.All(p => p.GrossKg != null) ? packed.Sum(p => p.GrossKg) : null);
            Dictionary<string, double?> byKind = mine.GroupBy(c => c.Kind).ToDictionary(g => g.Key, g => Sum(g.Select(c => rates.Yen(c.Amount, c.Currency, s.Shipped))));
            return new ActualShipment(s.ShipmentNo, s.Source, s.Mode, s.From, s.To, s.Port ?? (s.Mode == FreightModes.Vessel ? FreightNode.SharedPort.Code : null),
                s.Shipped, s.Arrived, s.Delivered, gross, litres, s.ChargeableKg,
                Sum(s.Invoices.Where(i => i.Freight != null).Select(i => rates.Yen(i.Freight!.Value, i.Currency, i.InvoiceDate))),
                // The goods' value is not known where no invoice gives it.
                s.Invoices.Any(i => i.GoodsValue != null) ? Sum(s.Invoices.Where(i => i.GoodsValue != null).Select(i => rates.Yen(i.GoodsValue!.Value, i.Currency, i.InvoiceDate))) : null,
                byKind, mine.Any(c => ChargeKinds.IsLogistics(c.Kind)), [.. containers[s.ShipmentNo].Select(c => c.Type)]);
        })];
    }

    /// <summary>The sum, null where one of them is not known in yen; zero of none.</summary>
    public static double? Sum(IEnumerable<double?> yen)
    {
        double sum = 0;
        foreach (double? y in yen)
        {
            if (y is not double d) return null;
            sum += d;
        }
        return sum;
    }

    private static decimal? Exact(double? amount) => amount is double a && double.IsFinite(a) ? Math.Round((decimal)a, 2) : null;
}
