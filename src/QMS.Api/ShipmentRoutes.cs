using System.Security.Claims;
using QMS.Core.Accounts;
using QMS.Core.Freight;
using QMS.Core.Shipments;
using static QMS.Api.Answers;

namespace QMS.Api;

/// <summary>An invoice of a shipment entered by hand, in its currency.</summary>
public sealed record InvoicePut(string? InvoiceNo, DateOnly? InvoiceDate, string? Currency, decimal? GoodsValue = null, decimal? Freight = null);

/// <summary>A shipment entered by hand: its header and invoices; the lines come with the EDI or a file.</summary>
public sealed record ShipmentPut(
    string? ShipmentNo, string? Mode, FreightNode? From, FreightNode? To, DateOnly? Shipped, List<InvoicePut>? Invoices, string? Port = null, DateOnly? Arrived = null,
    DateOnly? Delivered = null, double? NetKg = null, double? GrossKg = null, double? Litres = null, double? ChargeableKg = null);

/// <summary>A charge added to a shipment, in its currency.</summary>
public sealed record ChargePut(string? Kind, string? Currency, decimal? Amount, string? Note = null);

/// <summary>What of the calibration a manager adopts: the charges at a port (<c>port</c>) or a lane's freight (<c>from</c>, <c>to</c>), by a mode.</summary>
public sealed record CalibrationAdopt(string? Mode, string? Port = null, FreightNode? From = null, FreightNode? To = null, bool Legs = false);

/// <summary>A charge or a document's link removed, by its id.</summary>
public sealed record ChargeRemove(long? Id);

/// <summary>A link to a document of a shipment.</summary>
public sealed record DocumentPut(string? Kind, string? Link, string? Reference = null);

/// <summary>
/// The shipments that went: read by every account, kept by planners (403 else; 400 where a rule is broken, 404 where there
/// is no such shipment).
/// </summary>
internal static class ShipmentRoutes
{
    public static void Map(WebApplication app)
    {
        app.MapGet("/api/shipments", (ShipmentDesk desk) => Results.Ok(desk.List().Select(Said)));
        app.MapGet("/api/shipments/{no}", (string no, ShipmentDesk desk) => desk.Get(no) is ShipmentView v
            ? Results.Ok(new { Shipment = Said(v.Summary), v.Summary.Shipment.Invoices, v.Summary.Shipment.Lines, v.Charges, v.Packages, v.Documents, v.Containers })
            : None($"Shipment {no} does not exist."));
        app.MapPost("/api/shipments", (ShipmentPut put, ShipmentDesk desk, ClaimsPrincipal user) =>
            Missing(("shipmentNo", put.ShipmentNo), ("mode", put.Mode), ("from", put.From), ("to", put.To), ("shipped", put.Shipped), ("invoices", put.Invoices))
            ?? (put.Invoices!.Any(i => i.InvoiceDate == null) ? Wrong("Each invoice needs its invoiceDate.") : null)
            ?? Done(desk.Enter(TokenSignIn.Of(user), new Shipment(put.ShipmentNo!, put.Mode!, put.From!, put.To!, put.Port, put.Shipped!.Value, put.Arrived, put.Delivered,
                put.NetKg, put.GrossKg, put.Litres, ShipmentSources.Entered,
                [.. put.Invoices!.Select(i => new ShipmentInvoice(i.InvoiceNo ?? "", i.InvoiceDate!.Value, i.Currency ?? "", i.GoodsValue, i.Freight))], [],
                ChargeableKg: put.ChargeableKg)))).Takes(Right.Shipments);
        // The international invoices of shipments, as ShipmentFile reads them, are the body (text/csv): POST /api/shipments/import[?name=..&edi=true].
        app.MapPost("/api/shipments/import", async (string? name, bool? edi, HttpRequest request, ShipmentDesk desk, ClaimsPrincipal user) =>
        {
            if (await Body(request) is not byte[] file) return TooLarge();
            var (shipments, invoices, lines, refusal) = desk.Import(TokenSignIn.Of(user), file, Blank(name) ?? "The file", edi == true ? ShipmentSources.Edi : ShipmentSources.Imported);
            return refusal == null ? Results.Ok(new { Shipments = shipments, Invoices = invoices, Lines = lines }) : Wrong(refusal);
        }).Takes(Right.Shipments);
        // Packing lists, as PackingListFile reads them (text/csv): POST /api/shipments/packages/import[?name=..].
        app.MapPost("/api/shipments/packages/import", async (string? name, HttpRequest request, ShipmentDesk desk, ClaimsPrincipal user) =>
        {
            if (await Body(request) is not byte[] file) return TooLarge();
            var (shipments, packages, refusal) = desk.ImportPackages(TokenSignIn.Of(user), file, Blank(name) ?? "The file");
            return refusal == null ? Results.Ok(new { Shipments = shipments, Packages = packages }) : Wrong(refusal);
        }).Takes(Right.Shipments);
        // Containers, as ContainerListFile reads them (text/csv): POST /api/shipments/containers/import[?name=..].
        app.MapPost("/api/shipments/containers/import", async (string? name, HttpRequest request, ShipmentDesk desk, ClaimsPrincipal user) =>
        {
            if (await Body(request) is not byte[] file) return TooLarge();
            var (shipments, containers, refusal) = desk.ImportContainers(TokenSignIn.Of(user), file, Blank(name) ?? "The file");
            return refusal == null ? Results.Ok(new { Shipments = shipments, Containers = containers }) : Wrong(refusal);
        }).Takes(Right.Shipments);
        app.MapPost("/api/shipments/{no}/charges", (string no, ChargePut put, ShipmentDesk desk, ClaimsPrincipal user) =>
        {
            if (Missing(("kind", put.Kind), ("currency", put.Currency), ("amount", put.Amount)) is IResult missing) return missing;
            var (id, refusal) = desk.AddCharge(TokenSignIn.Of(user), no, put.Kind!, put.Currency!, put.Amount!.Value, put.Note);
            return refusal == null ? Results.Ok(new { Id = id }) : refusal.EndsWith("does not exist.") ? None(refusal) : Wrong(refusal);
        }).Takes(Right.Shipments);
        app.MapPost("/api/shipments/charges/remove", (ChargeRemove remove, ShipmentDesk desk, ClaimsPrincipal user) =>
            Missing(("id", remove.Id)) ?? (desk.RemoveCharge(TokenSignIn.Of(user), remove.Id!.Value) is string refusal ? None(refusal) : Results.NoContent())).Takes(Right.Shipments);
        // The tariffs against the shipments of the year to the latest one: the charges at ports, the lanes' freight, the legs' days.
        app.MapGet("/api/shipments/calibration", (CalibrationDesk desk) => desk.Of() is CalibrationResult result
            ? Results.Ok(new
            {
                result.From, result.To, Gap = Calibration.Gap, Least = Calibration.Least,
                Ports = result.Ports.Select(p => new { p.Mode, p.Port, p.Kind, p.Shipments, p.ActualYen, p.MeanYen, p.FitBase, p.FitPerKg, p.RSquare, p.TariffYen, p.Gap, p.Unbilled }),
                Lanes = result.Lanes.Select(l => new { l.Mode, l.From, l.To, l.Shipments, l.ActualYen, l.FitBase, l.FitPerKg, l.RSquare, l.TariffYen, l.Gap, l.Adoptable }),
                result.Legs,
            })
            : None("No shipments are recorded."));
        // The loadings settled with the vendors against the sea shipments that took their lines, up to the latest shipment.
        app.MapGet("/api/shipments/loadings", (LoadingActualsDesk desk) => desk.Of() is LoadingComparison c
            ? Results.Ok(new { c.AsOf, c.Sailings, Lines = c.Lines.Select(l => new { l.PONUM, l.POLINE, l.VendorCode, l.AgreedWeek, l.AgreedBy, l.ShipmentNo, l.ShippedLine, l.Shipped, l.Quantity, l.DaysLate }), c.Unplanned })
            : None("No shipments are recorded."));
        app.MapPost("/api/shipments/calibration/adopt", (CalibrationAdopt adopt, CalibrationDesk desk, ClaimsPrincipal user) =>
            Missing(("mode", adopt.Mode))
            ?? (adopt.Legs ? adopt.From != null && adopt.Port != null ? Done(desk.AdoptLegs(TokenSignIn.Of(user), adopt.Mode!, adopt.From, adopt.Port)) : Wrong("Name the lane's from and port.")
                : adopt.Port != null ? Done(desk.AdoptPort(TokenSignIn.Of(user), adopt.Mode!, adopt.Port))
                : adopt.From != null && adopt.To != null ? Done(desk.AdoptLane(TokenSignIn.Of(user), adopt.Mode!, adopt.From, adopt.To))
                : Wrong("Name the port, or the lane's from and to."))).Takes(Right.Freight);
        app.MapPost("/api/shipments/{no}/documents", (string no, DocumentPut put, ShipmentDesk desk, ClaimsPrincipal user) =>
        {
            if (Missing(("kind", put.Kind), ("link", put.Link)) is IResult missing) return missing;
            var (id, refusal) = desk.AddDocument(TokenSignIn.Of(user), no, put.Kind!, put.Link!, put.Reference);
            return refusal == null ? Results.Ok(new { Id = id }) : refusal.EndsWith("does not exist.") ? None(refusal) : Wrong(refusal);
        }).Takes(Right.Shipments);
        app.MapPost("/api/shipments/documents/remove", (ChargeRemove remove, ShipmentDesk desk, ClaimsPrincipal user) =>
            Missing(("id", remove.Id)) ?? (desk.RemoveDocument(TokenSignIn.Of(user), remove.Id!.Value) is string refusal ? None(refusal) : Results.NoContent())).Takes(Right.Shipments);
    }

    private static object Said(ShipmentSummary s) => new
    {
        s.Shipment.ShipmentNo, s.Shipment.Source, s.Shipment.Mode, s.Shipment.From, s.Shipment.To, s.Shipment.Port, s.Shipment.Shipped, s.Shipment.Arrived, s.Shipment.Delivered,
        s.Shipment.NetKg, s.Shipment.GrossKg, s.Shipment.Litres, s.Shipment.ChargeableKg, Invoices = s.Shipment.Invoices.Count, Lines = s.Shipment.Lines.Count, s.Packages, s.Containers, s.Charges,
        s.FreightYen, s.ChargesYen, s.DutiesYen, s.Missing,
    };

    private static async Task<byte[]?> Body(HttpRequest request)
    {
        if (request.ContentLength > QMS.Core.Storage.CsvUpload.Most) return null;
        using MemoryStream file = new();
        await request.Body.CopyToAsync(file, request.HttpContext.RequestAborted);
        return file.ToArray();
    }

    private static IResult TooLarge() =>
        Results.Problem($"The file is too large. The maximum size is {QMS.Core.Storage.CsvUpload.Most / 1024 / 1024} MB.", statusCode: 413);

    private static IResult Done(string? refusal) => refusal == null ? Results.NoContent() : Wrong(refusal);
}
