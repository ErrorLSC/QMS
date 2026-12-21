using QMS.Core.Freight;

namespace QMS.Core.Shipments;

/// <summary>
/// Where a shipment came from: the international invoice sent by EDI, a file imported, entered by hand, or the ERP's freight
/// invoices (PO_FREIGHT_CHARGE), which give a shipment's header and freight only. The ERP's are read from the latest import,
/// never copied: a shipment of the planners' file of the same number stands in their place.
/// </summary>
public static class ShipmentSources
{
    public const string Edi = "edi", Imported = "imported", Entered = "entered", Erp = "erp";

    public static readonly IReadOnlyList<string> Kept = [Edi, Imported, Entered];

    public static string Said(string source) => source switch
    {
        Edi => "EDI",
        Imported => "Imported",
        Entered => "Entered",
        Erp => "ERP invoice",
        _ => source,
    };
}

/// <summary>
/// The charges of a shipment beside the international freight its invoice carries, entered by hand: the domestic leg's
/// freight, and the fixed charges at the port (customs clearance, devanning, handling). Duties the customs broker pays on
/// the company's behalf are kept too, but are no logistics cost: they follow the goods' value, not the way they travel.
/// </summary>
public static class ChargeKinds
{
    public const string DomesticFreight = "DomesticFreight", Customs = "Customs", Devanning = "Devanning", Handling = "Handling", Duty = "Duty", Other = "Other";

    public static readonly IReadOnlyList<string> All = [DomesticFreight, Customs, Devanning, Handling, Duty, Other];

    /// <summary>Whether it is a cost of transport, which tariffs are to be calibrated by.</summary>
    public static bool IsLogistics(string kind) => kind != Duty;

    public static string Said(string kind) => kind switch
    {
        DomesticFreight => "Domestic freight",
        Customs => "Customs clearance",
        Devanning => "Devanning",
        Handling => "Handling",
        Duty => "Duties (paid by the customs broker)",
        Other => "Other",
        _ => kind,
    };
}

/// <summary>An invoice a shipment carries: its goods' value and the international freight, in its currency.</summary>
public sealed record ShipmentInvoice(string InvoiceNo, DateOnly InvoiceDate, string Currency, decimal? GoodsValue, decimal? Freight);

/// <summary>A PO line, or the part of one, an invoice of the shipment covers; the lines of one shipment may be of several orders.</summary>
public sealed record ShipmentLine(string InvoiceNo, string PONUM, string POLINE, string ITEMNUM, double Quantity);

/// <summary>
/// A shipment, by its waybill (an air waybill, a bill of lading or a courier's waybill, all one here): from where to where,
/// by which mode, cleared at which port, when it left (<paramref name="Shipped"/>: where no departure is known, the
/// first invoice's date), reached the port and was delivered; its weights and volume, its invoices and their lines; and
/// the weight the carrier charged it by (<paramref name="ChargeableKg"/>: the gross weight or the volume's, whichever is more).
/// </summary>
public sealed record Shipment(
    string ShipmentNo, string Mode, FreightNode From, FreightNode To, string? Port, DateOnly Shipped, DateOnly? Arrived, DateOnly? Delivered,
    double? NetKg, double? GrossKg, double? Litres, string Source, IReadOnlyList<ShipmentInvoice> Invoices, IReadOnlyList<ShipmentLine> Lines,
    string SetBy = "", DateTime SetAt = default, double? ChargeableKg = null);

/// <summary>
/// A package of a shipment's packing list: its outer dimensions and weights. The volume and the gross weight of the packages
/// are what freight is charged on (air by the greater of the gross and the volumetric weight); their gross less the pieces'
/// is the outer packing.
/// </summary>
public sealed record ShipmentPackage(string ShipmentNo, string PackageNo, double? LengthCm, double? WidthCm, double? HeightCm, double? NetKg, double? GrossKg)
{
    /// <summary>The package's volume; null where a dimension is not known.</summary>
    public double? Litres => LengthCm * WidthCm * HeightCm / 1000;
}

/// <summary>A container a shipment went in, as its bill of lading lists it: number, type (a unit of the freight tariffs, such as 20GP) and seal.</summary>
public sealed record ShipmentContainer(string ShipmentNo, string ContainerNo, string Type, string? SealNo = null);

/// <summary>The kinds of a shipment's documents, linked where the company keeps them.</summary>
public static class DocumentKinds
{
    public const string Invoice = "Invoice", BillOfLading = "BillOfLading", AirWaybill = "AirWaybill", PackingList = "PackingList", CustomsDeclaration = "CustomsDeclaration", Other = "Other";

    public static readonly IReadOnlyList<string> All = [Invoice, BillOfLading, AirWaybill, PackingList, CustomsDeclaration, Other];

    public static string Said(string kind) => kind switch
    {
        Invoice => "Invoice",
        BillOfLading => "Bill of lading",
        AirWaybill => "Air waybill",
        PackingList => "Packing list",
        CustomsDeclaration => "Customs declaration",
        Other => "Other",
        _ => kind,
    };
}

/// <summary>A link to a document of a shipment, such as its invoice or bill of lading as a PDF, with the document's own number if given.</summary>
public sealed record ShipmentDocument(long Id, string ShipmentNo, string Kind, string? Reference, string Link, string SetBy, DateTime SetAt);

/// <summary>A charge entered for a shipment, in its currency.</summary>
public sealed record ShipmentCharge(long Id, string ShipmentNo, string Kind, string Currency, decimal Amount, string? Note, string SetBy, DateTime SetAt);

/// <summary>
/// A shipment as the list shows it: the freight of its invoices and its charges in yen (null where a currency's rate for
/// the month is not known), how many charges it has, and what is missing, if anything.
/// </summary>
public sealed record ShipmentSummary(Shipment Shipment, double? FreightYen, double? ChargesYen, double? DutiesYen, int Charges, int Packages, string? Missing, string? Containers = null);

/// <summary>Containers by type, as the plan writes them: "2 x 20GP, 1 x 40HQ"; null of none.</summary>
public static class ContainerMix
{
    public static string? Of(IEnumerable<string> types) =>
        types.GroupBy(t => t).OrderBy(g => g.Key, StringComparer.Ordinal).Select(g => $"{g.Count()} x {g.Key}").ToList() is { Count: > 0 } mix ? string.Join(", ", mix) : null;
}
