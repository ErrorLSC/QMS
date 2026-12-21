using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Bunit;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using QMS.Core.Accounts;
using QMS.Core.Freight;
using QMS.Core.LeadTime;
using QMS.Core.Shipments;
using QMS.Core.Storage;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>The shipments that went: international invoices with their lines, packing lists, charges and documents, beside the ERP's freight invoices.</summary>
public sealed class ShipmentTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qms-shipments-").FullName;

    private string Planners => Path.Combine(_root, "overrides.db");

    private PlanLake Lake => new(Path.Combine(_root, "lake"));

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        PageWaits.DeleteFolder(_root);
    }

    private static byte[] Csv(params string[] lines) => Encoding.UTF8.GetBytes(string.Join("\n", lines));

    private const string Header = "ShipmentNo,InvoiceNo,InvoiceDate,Currency,Mode,FromType,From,ToType,To,Port,Arrived,Delivered,GrossKg,Litres,ChargeableKg,Freight,GoodsValue,PONUM,POLINE,ITEMNUM,Quantity";

    /// <summary>One shipment of two invoices (lines of two orders on the first), and one with no lines.</summary>
    private static readonly byte[] Two = Csv(Header,
        "AWB1,I1,2025-07-01,USD,Air,Vendor,v1,Warehouse,1,port,2025-07-03,2025-07-04,120.5,800,150,350.25,1000,P1,1,a,2",
        "AWB1,I1,,,Air,Vendor,v1,Warehouse,1,,,,,,,,,P2,3,b,5",
        "AWB1,I2,2025-07-02,USD,Air,Vendor,v1,Warehouse,1,port,,,,,,10,200,P3,1,c,1",
        "BL9,I9,2025-06-20,JPY,Vessel,Vendor,v2,Warehouse,1,port,,,1500,,,40000,,,,,");

    private static (DateOnly, string, string, string, double?, string?, double?, string?, double?, double?)[] Erp =>
    [
        (new(2025, 7, 1), "Air", "AWB1", "G1", 1350, "USD", 1000, "1", 120, 350),
        (new(2025, 6, 10), "Courier", "C5", "G1", 50, "JPY", 40, "1", 2, 10),
    ];

    private void SeedErp()
    {
        using DataFrame invoices = DataFrame.From<FreightInvoice>([.. Erp.Select(e => new FreightInvoice(e.Item1, e.Item2, e.Item3, e.Item4, e.Item5, e.Item6, e.Item7, e.Item8, e.Item9, e.Item10))]);
        Lake.Seed("PO_FREIGHT_CHARGE", invoices, byDay: false);
        using DataFrame rates = DataFrame.From<CurrencyRate>([new(new(2025, 7, 1), "USD", "JPY", "SPOT", 150, "M"), new(new(2025, 6, 1), "USD", "JPY", "SPOT", 140, "M")]);
        Lake.Seed("MULTICURRENCY", rates, byDay: false);
        using DataFrame vendors = DataFrame.From<Vendorship>([new("v1", "G1"), new("v9", "G9"), new("v10", "G9")]);
        Lake.Seed("VENDOR_MASTER", vendors, byDay: false);
    }

    private sealed record Vendorship(string VendorCode, string? GlobalCode);

    [Fact]
    public void A_file_of_invoice_lines_gives_shipments_with_several_invoices_and_their_lines()
    {
        ShipmentDesk desk = new(new ShipmentStore(Planners));
        Assert.Equal((2, 3, 3, (string?)null), desk.Import(Someone.Planner, Two, "edi.csv", ShipmentSources.Edi));

        Shipment awb = desk.Get("AWB1")!.Summary.Shipment;
        Assert.Equal((ShipmentSources.Edi, "Air", new FreightNode("Vendor", "v1"), "port", new DateOnly(2025, 7, 1), (DateOnly?)new DateOnly(2025, 7, 4), 120.5),
            (awb.Source, awb.Mode, awb.From, awb.Port, awb.Shipped, awb.Delivered, awb.GrossKg.GetValueOrDefault()));
        Assert.Equal(150, awb.ChargeableKg);
        Assert.Equal([("I1", 350.25m), ("I2", 10m)], awb.Invoices.Select(i => (i.InvoiceNo, i.Freight.GetValueOrDefault())));
        Assert.Equal(["I1 P1-1 a 2", "I1 P2-3 b 5", "I2 P3-1 c 1"], awb.Lines.Select(l => $"{l.InvoiceNo} {l.PONUM}-{l.POLINE} {l.ITEMNUM} {l.Quantity}"));
        Assert.Empty(desk.Get("BL9")!.Summary.Shipment.Lines);

        // Sent again, a shipment takes the place of its number's; its charges stay.
        Assert.Null(desk.AddCharge(Someone.Planner, "BL9", ChargeKinds.Customs, "jpy", 11_800).Refusal);
        Assert.Equal(1, desk.Import(Someone.Planner, Csv(Header, "BL9,I9,2025-06-21,JPY,Vessel,Vendor,v2,Warehouse,1,port,,,1600,,,41000,,,,,"), "again.csv").Shipments);
        ShipmentView again = desk.Get("BL9")!;
        Assert.Equal((1600, ShipmentSources.Imported, 11_800m), (again.Summary.Shipment.GrossKg, again.Summary.Shipment.Source, Assert.Single(again.Charges).Amount));
        Assert.Contains(desk.Changes(), c => c.What == "1 shipment imported from again.csv.");
    }

    [Theory]
    [InlineData("AWB1,I1,2025-07-01,USD,Air,Vendor,v1,Warehouse,1,port,,,120,,,1,,,,,|AWB1,I2,2025-07-01,USD,Vessel,Vendor,v1,Warehouse,1,port,,,,,,1,,,,,", "edi.csv, row 3: Mode differs from edi.csv, row 2 of the same shipment AWB1.")]
    [InlineData("AWB1,I1,2025-07-01,USD,Air,Vendor,v1,Warehouse,1,,,,,,,1,,P1,1,,2", "edi.csv, row 2: a PO line needs PONUM, POLINE, ITEMNUM and Quantity.")]
    [InlineData("AWB1,I1,2025-07-01,USD,Air,Vendor,v1,Warehouse,1,,,,,,,1,,P1,1,a,2|AWB1,I1,,,,,,,,,,,,,,,,P1,1,a,3", "edi.csv, row 3: PO line P1-1 is listed twice on invoice I1.")]
    [InlineData("AWB1,I1,2025-07-01,US,Air,Vendor,v1,Warehouse,1,,,,,,,1,,,,,", "Invoice I1: The currency must be a three-letter code, such as JPY or USD.")]
    [InlineData("AWB1,I1,2025-07-01,USD,Air,Vendor,v1,Warehouse,1,,,,,,,1.005,,,,,", "Invoice I1: The freight may have two decimal places at most.")]
    [InlineData("AWB1,I1,2025-07-05,USD,Air,Vendor,v1,Warehouse,1,,2025-07-04,,,,,1,,,,,", "The arrival must not be before the shipment left.")]
    [InlineData("AWB1,I1,2025-07-01,USD,Ship,Vendor,v1,Warehouse,1,,,,,,,1,,,,,", "The mode must be one of Vessel, Truck, Train, Air, Courier.")]
    public void A_file_that_says_too_little_or_disagrees_is_refused_whole(string rows, string refusal)
    {
        ShipmentDesk desk = new(new ShipmentStore(Planners));
        Assert.Equal((0, 0, 0, refusal), desk.Import(Someone.Planner, Csv([Header, .. rows.Split('|')]), "edi.csv"));
        Assert.Empty(new ShipmentStore(Planners).All());
    }

    [Fact]
    public void The_ERP_invoices_stand_where_the_planners_file_has_no_shipment_of_their_number()
    {
        SeedErp();
        ShipmentDesk desk = new(new ShipmentStore(Planners), Lake);
        Assert.Equal(["AWB1", "C5"], desk.List().Select(s => s.Shipment.ShipmentNo));
        ShipmentSummary courier = desk.List()[1];
        Assert.Equal(("C5", ShipmentSources.Erp, new FreightNode("Vendor", "v1"), 10.0, (string?)null), (courier.Shipment.ShipmentNo, courier.Shipment.Source, courier.Shipment.From, courier.FreightYen, courier.Missing));

        desk.Import(Someone.Planner, Two, "edi.csv");
        List<ShipmentSummary> all = desk.List();
        Assert.Equal(["AWB1", "BL9", "C5"], all.Select(s => s.Shipment.ShipmentNo));
        ShipmentSummary awb = all[0];
        // Freight of both invoices by July's spot rate; cleared at the port, with nothing entered there.
        Assert.Equal((ShipmentSources.Imported, (350.25 + 10) * 150, "No charges at the port"), (awb.Shipment.Source, awb.FreightYen!.Value, awb.Missing));

        Assert.Null(desk.AddCharge(Someone.Planner, "AWB1", ChargeKinds.Customs, "JPY", 9_800).Refusal);
        Assert.Null(desk.AddCharge(Someone.Planner, "AWB1", ChargeKinds.Duty, "USD", 10).Refusal);
        Assert.Null(desk.AddCharge(Someone.Planner, "C5", ChargeKinds.DomesticFreight, "JPY", 500).Refusal); // an ERP invoice's too
        awb = desk.List()[0];
        Assert.Equal((9_800.0, 1_500.0, 2, (string?)null), (awb.ChargesYen!.Value, awb.DutiesYen!.Value, awb.Charges, awb.Missing)); // duties are no logistics cost
        Assert.Equal("Shipment nope does not exist.", desk.AddCharge(Someone.Planner, "nope", ChargeKinds.Customs, "JPY", 1).Refusal);
        Assert.Equal("The amount must be zero or more.", desk.AddCharge(Someone.Planner, "C5", ChargeKinds.Customs, "JPY", -1).Refusal);
    }

    [Fact]
    public void A_packing_list_takes_the_place_of_its_shipments_and_needs_them_listed()
    {
        SeedErp();
        ShipmentDesk desk = new(new ShipmentStore(Planners), Lake);
        byte[] list = Csv("ShipmentNo,PackageNo,LengthCm,WidthCm,HeightCm,NetKg,GrossKg", "C5,1,40,30,20,1.5,2", "C5,2,,,,,1");
        Assert.Equal((1, 2, (string?)null), desk.ImportPackages(Someone.Planner, list, "packing.csv"));
        ShipmentView c5 = desk.Get("C5")!;
        Assert.Equal([(24.0, 2.0), (null, 1.0)], c5.Packages.Select(p => (p.Litres, p.GrossKg)));
        Assert.Equal(2, c5.Summary.Packages);

        Assert.Equal((1, 1, (string?)null), desk.ImportPackages(Someone.Planner, Csv("ShipmentNo,PackageNo,GrossKg", "C5,A,3"), "again.csv"));
        Assert.Equal(["A"], desk.Get("C5")!.Packages.Select(p => p.PackageNo));
        Assert.Equal((0, 0, "Shipment X does not exist."), desk.ImportPackages(Someone.Planner, Csv("ShipmentNo,PackageNo", "X,1"), "x.csv"));
        Assert.Equal((0, 0, "p.csv, row 2: The gross weight must not be less than the net weight."), desk.ImportPackages(Someone.Planner, Csv("ShipmentNo,PackageNo,NetKg,GrossKg", "C5,1,3,2"), "p.csv"));
        Assert.Equal((0, 0, "p.csv, row 3: package 1 of shipment C5 is listed twice."), desk.ImportPackages(Someone.Planner, Csv("ShipmentNo,PackageNo", "C5,1", "C5,1"), "p.csv"));
    }

    [Fact]
    public void Containers_come_from_the_bill_of_lading_and_take_the_place_of_their_shipments()
    {
        ShipmentDesk desk = new(new ShipmentStore(Planners));
        desk.Import(Someone.Planner, Two, "edi.csv");
        byte[] list = Csv("ShipmentNo,ContainerNo,Type,SealNo", "BL9, mocu 123456 7 ,20gp,S1", "BL9,MOCU7654321,40HQ,");
        Assert.Equal((1, 2, (string?)null), desk.ImportContainers(Someone.Planner, list, "containers.csv"));
        ShipmentView bl9 = desk.Get("BL9")!;
        Assert.Equal([("MOCU1234567", "20GP", (string?)"S1"), ("MOCU7654321", "40HQ", null)], bl9.Containers.Select(c => (c.ContainerNo, c.Type, c.SealNo)));
        Assert.Equal("1 x 20GP, 1 x 40HQ", bl9.Summary.Containers);
        Assert.Equal("1 x 20GP, 1 x 40HQ", desk.List().Single(s => s.Shipment.ShipmentNo == "BL9").Containers);

        Assert.Equal((1, 1, (string?)null), desk.ImportContainers(Someone.Planner, Csv("ShipmentNo,ContainerNo,Type", "BL9,MOCU1,40HQ"), "again.csv"));
        Assert.Equal("1 x 40HQ", desk.Get("BL9")!.Summary.Containers);
        Assert.Equal((0, 0, "Shipment X does not exist."), desk.ImportContainers(Someone.Planner, Csv("ShipmentNo,ContainerNo,Type", "X,C1,20GP"), "x.csv"));
        Assert.Equal((0, 0, "c.csv, row 3: container C1 of shipment BL9 is listed twice."), desk.ImportContainers(Someone.Planner, Csv("ShipmentNo,ContainerNo,Type", "BL9,C1,20GP", "BL9,c 1,20GP"), "c.csv"));
        Assert.Contains("Required role: Planner", desk.ImportContainers(Someone.Viewer, list, "containers.csv").Refusal);
    }

    [Theory]
    [InlineData("https://dms.example.com/a.pdf", "https://dms.example.com/a.pdf")]
    [InlineData("http://fileserver/shipping/a.pdf", "http://fileserver/shipping/a.pdf")]
    [InlineData("s3://bucket/invoices/a.pdf", "s3://bucket/invoices/a.pdf")]
    [InlineData("ftp://ftp.example.com/a.pdf", "ftp://ftp.example.com/a.pdf")]
    [InlineData(@"\\server\share\a.pdf", "file://server/share/a.pdf")]
    [InlineData("/mnt/shipping/a.pdf", "file:///mnt/shipping/a.pdf")]
    [InlineData("javascript:alert(1)", null)]
    [InlineData("JavaScript:alert(1)", null)]
    [InlineData("data:text/html,x", null)]
    [InlineData("a.pdf", null)]
    public void A_document_link_may_point_anywhere_but_into_the_page(string link, string? kept)
    {
        Assert.Equal(kept, ShipmentDesk.Link(link));
    }

    [Fact]
    public void Documents_are_linked_and_unlinked()
    {
        ShipmentDesk desk = new(new ShipmentStore(Planners));
        desk.Import(Someone.Planner, Two, "edi.csv");
        (long? id, string? refusal) = desk.AddDocument(Someone.Planner, "AWB1", DocumentKinds.AirWaybill, @"\\server\share\awb1.pdf", "AWB1");
        Assert.Null(refusal);
        Assert.Equal(("file://server/share/awb1.pdf", "AWB1"), desk.Get("AWB1")!.Documents.Select(d => (d.Link, d.Reference)).Single());
        Assert.StartsWith("The link must be an address", desk.AddDocument(Someone.Planner, "AWB1", DocumentKinds.Invoice, "javascript:alert(1)").Refusal);
        Assert.Equal("The type must be one of Invoice, BillOfLading, AirWaybill, PackingList, CustomsDeclaration, Other.", desk.AddDocument(Someone.Planner, "AWB1", "Receipt", "https://x/a").Refusal);
        Assert.Null(desk.RemoveDocument(Someone.Planner, id!.Value));
        Assert.Empty(desk.Get("AWB1")!.Documents);
        Assert.Equal($"Document {id} does not exist.", desk.RemoveDocument(Someone.Planner, id.Value));
    }

    [Fact]
    public void A_viewer_reads_shipments_but_keeps_none()
    {
        ShipmentDesk desk = new(new ShipmentStore(Planners));
        Assert.Contains("Required role: Planner", desk.Import(Someone.Viewer, Two, "edi.csv").Refusal);
        Assert.Contains("Required role: Planner", desk.Enter(Someone.Viewer, new("X", "Air", new("Vendor", "v"), new("Warehouse", "1"), null, new(2025, 7, 1), null, null, null, null, null, "", [], [])));
        Assert.Contains("Required role: Planner", desk.AddCharge(Someone.Viewer, "X", ChargeKinds.Customs, "JPY", 1).Refusal);
        Assert.Empty(desk.List());
    }

    [Fact]
    public async Task The_API_lists_shipments_and_lets_a_planner_keep_them()
    {
        string settings = Path.Combine(_root, "qms.toml");
        File.WriteAllText(settings, "");
        using WebApplicationFactory<Program> api = new WebApplicationFactory<Program>().WithWebHostBuilder(b =>
            b.UseSetting("Qms:Lake", Path.Combine(_root, "lake")).UseSetting("Qms:Overrides", Planners).UseSetting("Qms:Settings", settings));
        using HttpClient viewer = api.Asking(Planners, Role.Viewer), planner = api.Asking(Planners);

        Assert.Equal(HttpStatusCode.Forbidden, (await viewer.PostAsync("/api/shipments/import?name=edi.csv", new ByteArrayContent(Two))).StatusCode);
        HttpResponseMessage imported = await planner.PostAsync("/api/shipments/import?name=edi.csv&edi=true", new ByteArrayContent(Two));
        Assert.Equal(HttpStatusCode.OK, imported.StatusCode);
        Assert.Contains("\"shipments\":2", await imported.Content.ReadAsStringAsync());

        object entered = new { shipmentNo = "AWB7", mode = "Air", from = new { kind = "Vendor", code = "v1" }, to = new { kind = "Warehouse", code = "1" }, shipped = "2025-07-10",
            invoices = new[] { new { invoiceNo = "I7", invoiceDate = "2025-07-10", currency = "JPY", freight = 12_000 } } };
        Assert.Equal(HttpStatusCode.NoContent, (await planner.PostAsJsonAsync("/api/shipments", entered)).StatusCode);
        HttpResponseMessage charge = await planner.PostAsJsonAsync("/api/shipments/AWB7/charges", new { kind = "Customs", currency = "JPY", amount = 9_800 });
        Assert.Equal(HttpStatusCode.OK, charge.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await planner.PostAsJsonAsync("/api/shipments/NONE/charges", new { kind = "Customs", currency = "JPY", amount = 1 })).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await planner.PostAsJsonAsync("/api/shipments/AWB7/documents", new { kind = "Invoice", link = "s3://bucket/i7.pdf" })).StatusCode);

        using JsonDocument list = JsonDocument.Parse(await viewer.GetStringAsync("/api/shipments"));
        Assert.Equal(["AWB7", "AWB1", "BL9"], list.RootElement.EnumerateArray().Select(s => s.GetProperty("shipmentNo").GetString()));
        using JsonDocument one = JsonDocument.Parse(await viewer.GetStringAsync("/api/shipments/AWB1"));
        Assert.Equal(3, one.RootElement.GetProperty("lines").GetArrayLength());
        using JsonDocument seven = JsonDocument.Parse(await viewer.GetStringAsync("/api/shipments/AWB7"));
        Assert.Equal(("entered", 9_800.0, "s3://bucket/i7.pdf"), (seven.RootElement.GetProperty("shipment").GetProperty("source").GetString(),
            seven.RootElement.GetProperty("shipment").GetProperty("chargesYen").GetDouble(), seven.RootElement.GetProperty("documents")[0].GetProperty("link").GetString()));
        Assert.Equal(HttpStatusCode.NotFound, (await viewer.GetAsync("/api/shipments/NONE")).StatusCode);
    }

    [Fact]
    public void The_page_lists_shipments_and_opens_one_to_enter_its_charges()
    {
        using BunitContext context = new();
        Someone.AtDesk(context.Services, Path.Combine(_root, "lake"), Planners);
        context.JSInterop.Mode = JSRuntimeMode.Loose;
        new ShipmentDesk(new ShipmentStore(Planners)).Import(Someone.Planner, Two, "edi.csv");

        IRenderedComponent<ShipmentsPage> page = context.Render<ShipmentsPage>();
        Assert.Equal(2, page.FindAll("table[aria-label=Shipments] tbody tr").Count);
        Assert.Contains("2 without charges at the port", page.Markup);
        page.Find("button[aria-label='Open AWB1']").Click();
        page.WaitForAssertion(() => Assert.Equal(3, page.FindAll("table[aria-label='PO lines'] tbody tr").Count));

        page.Find("select[aria-label='Charge type']").Change(ChargeKinds.Customs);
        page.Find("input[aria-label='Charge amount']").Input("9800");
        page.Find("form.entry").Submit();
        page.WaitForAssertion(() => Assert.Contains("Customs clearance was added to shipment AWB1.", page.Markup));
        Assert.Contains("1 without charges at the port", page.Markup);
        Assert.Single(page.FindAll("table[aria-label=Charges] tbody tr"));
    }
}
