using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Freight;
using QMS.Core.LeadTime;
using QMS.Core.Storage;

namespace QMS.Core.Shipments;

/// <summary>
/// The shipments that really went, for the pages and the API alike: the ERP's freight invoices of the latest import, and
/// those the planners' file keeps (sent by EDI, imported, entered), which stand in the place of an ERP invoice of the same
/// number; with the charges entered for each. Read by everyone, kept by planners; who asks is checked here.
/// </summary>
/// <remarks>
/// They are the actuals the tariffs, the port's charges and the lead times are to be calibrated by. The ERP's invoices give a
/// shipment's header and its freight only: no lines, no port, no dates but the invoice's.
/// </remarks>
/// <summary>A shipment with what is kept of it: its charges, its packing list and the links to its documents.</summary>
public sealed record ShipmentView(ShipmentSummary Summary, List<ShipmentCharge> Charges, List<ShipmentPackage> Packages, List<ShipmentDocument> Documents);

public sealed class ShipmentDesk(ShipmentStore store, PlanLake? lake = null)
{
    /// <summary>Every shipment, the latest first, with its freight and charges in yen.</summary>
    public List<ShipmentSummary> List()
    {
        Rates rates = Rates.Of(lake);
        ILookup<string, ShipmentCharge> charges = store.Charges().ToLookup(c => c.ShipmentNo);
        Dictionary<string, int> packages = store.PackageCounts();
        return [.. All().Select(s => Summary(s, [.. charges[s.ShipmentNo]], packages.GetValueOrDefault(s.ShipmentNo), rates))
            .OrderByDescending(s => s.Shipment.Shipped).ThenBy(s => s.Shipment.ShipmentNo, StringComparer.Ordinal)];
    }

    /// <summary>A shipment with its charges; null where none has the number.</summary>
    public ShipmentView? Get(string shipmentNo)
    {
        if (All().FirstOrDefault(s => s.ShipmentNo == shipmentNo?.Trim()) is not Shipment found) return null;
        List<ShipmentCharge> charges = [.. store.Charges().Where(c => c.ShipmentNo == found.ShipmentNo)];
        List<ShipmentPackage> packages = store.Packages(found.ShipmentNo);
        return new(Summary(found, charges, packages.Count, Rates.Of(lake)), charges, packages, [.. store.Documents().Where(d => d.ShipmentNo == found.ShipmentNo)]);
    }

    /// <summary>What was imported, entered and removed, the newest first.</summary>
    public List<Decisions.ChangeEntry> Changes() => store.Changes();

    /// <summary>Keeps every shipment of a file, or none: an EDI's or another system's, marked as <paramref name="source"/> says.</summary>
    /// <returns>How many shipments, invoices and lines were kept, or why none was.</returns>
    public (int Shipments, int Invoices, int Lines, string? Refusal) Import(Person by, byte[] file, string name, string source = ShipmentSources.Imported)
    {
        if (by.Lacks(Right.Shipments) is string no) return (0, 0, 0, no);
        if (source is not (ShipmentSources.Imported or ShipmentSources.Edi)) return (0, 0, 0, "A file is imported, or sent by EDI.");
        List<Shipment> read;
        try { read = ShipmentFile.Read(file, name, source); }
        catch (ArgumentException e) { return (0, 0, 0, e.Message); }
        foreach (Shipment s in read)
            if (Wrong(s) is string wrong) return (0, 0, 0, read.Count == 1 ? wrong : $"Shipment {s.ShipmentNo}: {wrong}");
        store.SetAll(read, by.Login, $"{read.Count} {(read.Count == 1 ? "shipment" : "shipments")} {(source == ShipmentSources.Edi ? "received by EDI" : "imported")} from {name}.");
        return (read.Count, read.Sum(s => s.Invoices.Count), read.Sum(s => s.Lines.Count), null);
    }

    /// <summary>Keeps a shipment entered by hand, in the place of the one of its number in the planners' file, if any.</summary>
    public string? Enter(Person by, Shipment shipment)
    {
        if (by.Lacks(Right.Shipments) is string no) return no;
        shipment = Trimmed(shipment) with { Source = ShipmentSources.Entered };
        if (Wrong(shipment) is string wrong) return wrong;
        store.SetAll([shipment], by.Login, $"Shipment {shipment.ShipmentNo} entered.");
        return null;
    }

    /// <summary>Keeps the packing lists of a file, or none, each in the place of what its shipment had; every shipment must be on the list.</summary>
    /// <returns>How many shipments and packages were kept, or why none was.</returns>
    public (int Shipments, int Packages, string? Refusal) ImportPackages(Person by, byte[] file, string name)
    {
        if (by.Lacks(Right.Shipments) is string no) return (0, 0, no);
        List<ShipmentPackage> read;
        try { read = PackingListFile.Read(file, name); }
        catch (ArgumentException e) { return (0, 0, e.Message); }
        HashSet<string> known = [.. All().Select(s => s.ShipmentNo)];
        if (read.FirstOrDefault(p => !known.Contains(p.ShipmentNo)) is ShipmentPackage unknown) return (0, 0, $"Shipment {unknown.ShipmentNo} does not exist.");
        int shipments = read.Select(p => p.ShipmentNo).Distinct().Count();
        store.SetPackages(read, by.Login, $"Packing lists of {shipments} {(shipments == 1 ? "shipment" : "shipments")} imported from {name}.");
        return (shipments, read.Count, null);
    }

    /// <summary>Why a package cannot be kept so, else null.</summary>
    internal static string? Wrong(ShipmentPackage p)
    {
        foreach ((string what, double? value) in new[] { ("length", p.LengthCm), ("width", p.WidthCm), ("height", p.HeightCm) })
            if (value is double v && !(double.IsFinite(v) && v > 0)) return $"The {what} must be more than zero.";
        foreach ((string what, double? value) in new[] { ("net weight", p.NetKg), ("gross weight", p.GrossKg) })
            if (value is double v && !(double.IsFinite(v) && v >= 0)) return $"The {what} must be zero or more.";
        if (p.NetKg is double net && p.GrossKg is double gross && gross < net) return "The gross weight must not be less than the net weight.";
        return null;
    }

    /// <summary>Adds a charge to a shipment of the list, the ERP's too.</summary>
    public (long? Id, string? Refusal) AddCharge(Person by, string shipmentNo, string kind, string currency, decimal amount, string? note = null)
    {
        if (by.Lacks(Right.Shipments) is string no) return (null, no);
        shipmentNo = shipmentNo?.Trim() ?? "";
        (kind, currency, note) = (kind?.Trim() ?? "", currency?.Trim().ToUpperInvariant() ?? "", Decisions.PlannersSql.Trimmed(note));
        if (!ChargeKinds.All.Contains(kind)) return (null, $"The type must be one of {string.Join(", ", ChargeKinds.All)}.");
        if (Currency(currency) is string c) return (null, c);
        if (Money(amount, "The amount") is string m) return (null, m);
        if (All().All(s => s.ShipmentNo != shipmentNo)) return (null, $"Shipment {shipmentNo} does not exist.");
        return (store.AddCharge(shipmentNo, kind, currency, amount, note, by.Login), null);
    }

    /// <summary>Schemes a link may not have: they run or embed content in the page rather than point to a document.</summary>
    private static readonly string[] Unsafe = ["javascript", "vbscript", "data", "blob"];

    /// <summary>
    /// The link as kept, or null where it is none: an absolute address of any scheme but those that run in the page (web,
    /// intranet, FTP, a storage bucket), or a file or network path, kept as a file address.
    /// </summary>
    public static string? Link(string link) =>
        Uri.TryCreate(link, UriKind.Absolute, out Uri? uri) && !Unsafe.Contains(uri.Scheme) && (uri.IsUnc || uri.Scheme.Length > 1)
            ? uri.IsFile ? uri.AbsoluteUri : link
            : null;

    /// <summary>Links a document to a shipment of the list: an address on the web, the intranet, an FTP server or a storage bucket, or a network path.</summary>
    public (long? Id, string? Refusal) AddDocument(Person by, string shipmentNo, string kind, string link, string? reference = null)
    {
        if (by.Lacks(Right.Shipments) is string no) return (null, no);
        (shipmentNo, kind, link, reference) = (shipmentNo?.Trim() ?? "", kind?.Trim() ?? "", link?.Trim() ?? "", Decisions.PlannersSql.Trimmed(reference));
        if (!DocumentKinds.All.Contains(kind)) return (null, $"The type must be one of {string.Join(", ", DocumentKinds.All)}.");
        if (Link(link) is not string kept) return (null, "The link must be an address such as https://, ftp://, s3:// or a network path (\\\\server\\share\\file.pdf).");
        link = kept;
        if (All().All(s => s.ShipmentNo != shipmentNo)) return (null, $"Shipment {shipmentNo} does not exist.");
        return (store.AddDocument(shipmentNo, kind, reference, link, by.Login), null);
    }

    public string? RemoveDocument(Person by, long id)
    {
        if (by.Lacks(Right.Shipments) is string no) return no;
        return store.RemoveDocument(id, by.Login) ? null : $"Document {id} does not exist.";
    }

    public string? RemoveCharge(Person by, long id)
    {
        if (by.Lacks(Right.Shipments) is string no) return no;
        return store.RemoveCharge(id, by.Login) ? null : $"Charge {id} does not exist.";
    }

    /// <summary>The planners' file's shipments, and the ERP's invoices of numbers it has not.</summary>
    private List<Shipment> All()
    {
        List<Shipment> kept = store.All();
        HashSet<string> numbers = [.. kept.Select(s => s.ShipmentNo)];
        return [.. kept, .. Erp().Where(s => !numbers.Contains(s.ShipmentNo))];
    }

    private sealed record Coded(string VendorCode, string? GlobalCode);

    /// <summary>
    /// The ERP's freight invoices of the latest import, a shipment each number: from the vendor under the invoice's global code
    /// where there is one only, else from the global code itself.
    /// </summary>
    private List<Shipment> Erp()
    {
        if (lake == null || !lake.Has("PO_FREIGHT_CHARGE")) return [];
        LakeWarehouse warehouse = new(lake);
        Dictionary<string, string> single = [];
        if (lake.Has("VENDOR_MASTER"))
        {
            using DataFrame vendors = warehouse.Read("VENDOR_MASTER", "VendorCode", "GlobalCode");
            single = vendors.AsQueryable<Coded>().Where(v => v.GlobalCode != null).Distinct().ToList()
                .GroupBy(v => v.GlobalCode!).Where(g => g.Count() == 1).ToDictionary(g => g.Key, g => g.Single().VendorCode);
        }
        using DataFrame rows = warehouse.Read("PO_FREIGHT_CHARGE");
        List<FreightInvoice> invoices = rows.AsQueryable<FreightInvoice>().ToList();
        return [.. invoices.Where(i => i.ShipmentNum != "").GroupBy(i => i.ShipmentNum).Select(g =>
        {
            FreightInvoice first = g.OrderBy(i => i.InvoiceDate).First();
            return new Shipment(g.Key, first.TransportMode ?? "", new(FreightNode.Vendor, single.GetValueOrDefault(first.SupplierGlobalCode, first.SupplierGlobalCode)),
                new(FreightNode.Warehouse, first.Warehouse ?? ""), null, first.InvoiceDate, null, null, null, g.Sum(i => i.GrossWeight), null, ShipmentSources.Erp,
                [.. g.Select(i => new ShipmentInvoice("", i.InvoiceDate, i.POCurrency ?? FreightCharges.Yen, Exact(i.ItemTotal), Exact(i.FreightCharge)))], []);
        })];
    }

    private static decimal? Exact(double? amount) => amount is double a && double.IsFinite(a) ? Math.Round((decimal)a, 2) : null;

    private static ShipmentSummary Summary(Shipment s, List<ShipmentCharge> charges, int packages, Rates rates)
    {
        double? freight = Sum(s.Invoices.Where(i => i.Freight != null).Select(i => rates.Yen(i.Freight!.Value, i.Currency, i.InvoiceDate)));
        double? logistics = Sum(charges.Where(c => ChargeKinds.IsLogistics(c.Kind)).Select(c => rates.Yen(c.Amount, c.Currency, s.Shipped)));
        double? duties = Sum(charges.Where(c => !ChargeKinds.IsLogistics(c.Kind)).Select(c => rates.Yen(c.Amount, c.Currency, s.Shipped)));
        // Cleared at a port, as the international invoice says: the ERP's invoices do not tell, and are not taken as missing anything.
        string? missing = s.Port != null && !charges.Any(c => ChargeKinds.IsLogistics(c.Kind)) ? "No charges at the port" : null;
        return new(s, freight, logistics, duties, charges.Count, packages, missing);
    }

    /// <summary>The sum, null where one of them is not known in yen; zero of none.</summary>
    private static double? Sum(IEnumerable<double?> yen)
    {
        double sum = 0;
        foreach (double? y in yen)
        {
            if (y is not double d) return null;
            sum += d;
        }
        return sum;
    }

    private static Shipment Trimmed(Shipment s) => s with
    {
        ShipmentNo = s.ShipmentNo?.Trim() ?? "",
        Mode = s.Mode?.Trim() ?? "",
        From = new(s.From?.Kind?.Trim() ?? "", s.From?.Code?.Trim() ?? ""),
        To = new(s.To?.Kind?.Trim() ?? "", s.To?.Code?.Trim() ?? ""),
        Port = Decisions.PlannersSql.Trimmed(s.Port),
        Invoices = [.. (s.Invoices ?? []).Select(i => i with { InvoiceNo = i.InvoiceNo?.Trim() ?? "", Currency = i.Currency?.Trim().ToUpperInvariant() ?? "" })],
        Lines = s.Lines ?? [],
    };

    /// <summary>Why a shipment cannot be kept so, else null.</summary>
    private static string? Wrong(Shipment s)
    {
        if (string.IsNullOrEmpty(s.ShipmentNo)) return "A shipment number (the waybill) is required.";
        if (!FreightModes.All.Contains(s.Mode)) return $"The mode must be one of {string.Join(", ", FreightModes.All)}.";
        foreach (FreightNode node in new[] { s.From, s.To })
        {
            if (!FreightNode.Kinds.Contains(node.Kind)) return $"A node's type must be one of {string.Join(", ", FreightNode.Kinds)}.";
            if (node.Code is "" or FreightNode.Any) return "Origin and destination codes are required.";
        }
        if (s.From == s.To) return "Origin and destination must differ.";
        if (s.Arrived is DateOnly a && a < s.Shipped) return "The arrival must not be before the shipment left.";
        if (s.Delivered is DateOnly d && d < (s.Arrived ?? s.Shipped)) return "The delivery must not be before the arrival.";
        foreach ((string what, double? value) in new[] { ("net weight", s.NetKg), ("gross weight", s.GrossKg), ("volume", s.Litres), ("chargeable weight", s.ChargeableKg) })
            if (value is double v && !(double.IsFinite(v) && v >= 0)) return $"The {what} must be zero or more.";
        if (s.NetKg is double net && s.GrossKg is double gross && gross < net) return "The gross weight must not be less than the net weight.";
        if (s.Invoices.Count == 0) return "A shipment needs one invoice at least.";
        foreach (ShipmentInvoice i in s.Invoices)
        {
            if (i.InvoiceNo == "") return "An invoice number is required.";
            if (Currency(i.Currency) is string c) return $"Invoice {i.InvoiceNo}: {c}";
            if ((Money(i.Freight, "The freight") ?? Money(i.GoodsValue, "The goods value")) is string m) return $"Invoice {i.InvoiceNo}: {m}";
        }
        if (s.Invoices.GroupBy(i => i.InvoiceNo).FirstOrDefault(g => g.Count() > 1) is { } twice) return $"Invoice {twice.Key} is listed twice.";
        foreach (ShipmentLine l in s.Lines)
        {
            if (s.Invoices.All(i => i.InvoiceNo != l.InvoiceNo)) return $"PO line {l.PONUM}-{l.POLINE} names invoice {l.InvoiceNo}, which the shipment does not have.";
            if (string.IsNullOrWhiteSpace(l.PONUM) || string.IsNullOrWhiteSpace(l.POLINE) || string.IsNullOrWhiteSpace(l.ITEMNUM)) return "A PO line needs its order, line and item.";
            if (!(double.IsFinite(l.Quantity) && l.Quantity > 0)) return $"PO line {l.PONUM}-{l.POLINE}: the quantity must be more than zero.";
        }
        return null;
    }

    private static string? Currency(string? code) => code is { Length: 3 } c && c.All(char.IsAsciiLetterUpper) ? null : "The currency must be a three-letter code, such as JPY or USD.";

    private static string? Money(decimal? amount, string what) => amount is not decimal a ? null
        : a < 0 ? $"{what} must be zero or more."
        : decimal.Round(a, 2) != a ? $"{what} may have two decimal places at most."
        : a > 1_000_000_000_000m ? $"{what} is too large." : null;

    /// <summary>The spot rates to yen of the latest import, by currency and month (MULTICURRENCY).</summary>
    private sealed class Rates(Dictionary<(string Currency, DateOnly Month), double> factors)
    {
        public static Rates Of(PlanLake? lake)
        {
            if (lake == null || !lake.Has("MULTICURRENCY")) return new([]);
            using DataFrame rows = new LakeWarehouse(lake).Read("MULTICURRENCY");
            Dictionary<(string, DateOnly), double> factors = [];
            foreach (CurrencyRate r in rows.AsQueryable<CurrencyRate>().Where(r => r.ToCurrency == FreightCharges.Yen && r.UsageType == "SPOT").ToList())
                if ((r.ExchangeMethod, r.ExchangeRate) switch { ("M", double m) => m, ("D", double d) when d != 0 => 1 / d, _ => (double?)null } is double f)
                    factors[(r.FromCurrency, new DateOnly(r.ValidDate.Year, r.ValidDate.Month, 1))] = f;
            return new(factors);
        }

        /// <summary>An amount in yen by the spot rate of its day's month; null where that is not known.</summary>
        public double? Yen(decimal amount, string currency, DateOnly day) =>
            currency == FreightCharges.Yen ? (double)amount
            : factors.TryGetValue((currency, new DateOnly(day.Year, day.Month, 1)), out double f) ? (double)amount * f : null;
    }
}
