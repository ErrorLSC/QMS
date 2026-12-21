using Bunit;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using QMS.Core.Accounts;
using QMS.Core.Fcl;
using QMS.Core.Freight;
using QMS.Core.LeadTime;
using QMS.Core.Shipments;

namespace QMS.Tests;

/// <summary>The tariffs against the actual shipments: what plans take where nothing is entered, what is flagged, what a manager adopts.</summary>
public sealed class CalibrationTests : IDisposable
{
    private static readonly DateOnly Day = new(2025, 7, 18);

    private static readonly FreightNode Port = FreightNode.SharedPort, Vendor = new(FreightNode.Vendor, "v1"), Main = new(FreightNode.Warehouse, "1");

    private readonly string _root = Directory.CreateTempSubdirectory("qms-calibration-").FullName;

    private string Planners => Path.Combine(_root, "overrides.db");

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        PageWaits.DeleteFolder(_root);
    }

    private static Dictionary<string, double?> Yen(params (string Kind, double Yen)[] charges) => charges.ToDictionary(c => c.Kind, c => (double?)c.Yen);

    /// <summary>A sea shipment at the shared port, of a weight, a freight and charges; billed where any is given.</summary>
    private static ActualShipment Sea(string no, DateOnly shipped, double kg, double freight, params (string Kind, double Yen)[] charges) =>
        new(no, ShipmentSources.Edi, FreightModes.Vessel, Vendor, Main, Port.Code, shipped, shipped.AddDays(20), shipped.AddDays(23), kg, null, null, freight, 1_000_000, Yen(charges),
            charges.Any(c => ChargeKinds.IsLogistics(c.Kind)));

    private static readonly ActualShipment[] Four =
    [
        Sea("s1", Day.AddDays(-100), 1_000, 50_000, ("Customs", 12_000), ("DomesticFreight", 20_000)),
        Sea("s2", Day.AddDays(-60), 2_000, 90_000, ("Customs", 12_000), ("DomesticFreight", 26_000), ("Duty", 9_000)),
        Sea("s3", Day.AddDays(-30), 3_000, 130_000, ("Customs", 12_000), ("DomesticFreight", 32_000), ("Devanning", 15_000)),
        Sea("s4", Day.AddDays(-5), 500, 30_000), // not billed yet
        Sea("old", Day.AddDays(-400), 9_000, 900_000, ("Customs", 99_000)), // before the year
    ];

    [Fact]
    public void Where_no_charge_is_entered_at_the_port_plans_take_the_shipments_means()
    {
        List<FreightNodeCharge> derived = Calibration.DerivedCharges(Four, Day);
        // Of the billed three: a kind not entered for one counts as nothing; duties are no logistics cost.
        Assert.Equal([("DomesticFreight", 26_000.0), ("Customs", 12_000.0), ("Devanning", 5_000.0)], derived.Select(c => (c.Kind, c.Amount)));
        Assert.All(derived, c => Assert.Equal((FreightModes.Vessel, Port, ChargeBases.Shipment, FreightSources.Derived), (c.Mode, c.Node, c.Basis, c.Source)));

        FreightBook planned = Calibration.Freight(FreightBook.Empty, Four, Day);
        Assert.Equal(43_000, PortCharges.Of(planned.On(Day)));
        // Rows of a plan say where they came from.
        Assert.All(FreightUse.Rows(planned, Day), r => Assert.Equal(FreightSources.Derived, r.Source));

        // Too few billed, or a charge entered at the port: nothing derived.
        Assert.Empty(Calibration.DerivedCharges(Four.Take(2), Day));
        FreightBook entered = new([], [], [new FreightNodeCharge(FreightModes.Vessel, Port, "Customs", ChargeBases.Shipment, 30_000)]);
        Assert.Same(entered, Calibration.Freight(entered, Four, Day));
        // A charge by weight alone plans nothing a shipment: the shipments' means still come in.
        FreightBook byWeight = new([], [], [new FreightNodeCharge(FreightModes.Vessel, Port, "DomesticFreight", ChargeBases.ChargeableKg, 6, 1_000)]);
        Assert.Equal(43_000, PortCharges.Of(Calibration.Freight(byWeight, Four, Day).On(Day)));
        // A run of an earlier day sees only the shipments up to it.
        Assert.Empty(Calibration.DerivedCharges(Four, Day.AddDays(-70))); // s1 and "old" alone
    }

    [Fact]
    public void Tariffs_are_priced_on_the_shipments_and_compared()
    {
        FreightBook tariffs = new(
            [new FreightRate(FreightModes.Vessel, Vendor, Port, 10_000, 40_000)],
            [],
            [
                new FreightNodeCharge(FreightModes.Vessel, Port, "Customs", ChargeBases.Shipment, 12_000),
                new FreightNodeCharge(FreightModes.Vessel, Port, "DomesticFreight", ChargeBases.ChargeableKg, 5, 1_000),
            ]);
        CalibrationResult result = Calibration.Of(Four, tariffs, Day);
        Assert.Equal((Day.AddDays(-364), Day), (result.From, result.To));

        PortChargeCalibration customs = result.Ports.Single(p => p.Kind == "Customs"), domestic = result.Ports.Single(p => p.Kind == "DomesticFreight");
        Assert.Equal((3, 36_000.0, 36_000.0, 0.0), (customs.Shipments, customs.ActualYen, customs.TariffYen!.Value, customs.Gap!.Value));
        // 20,000 + 26,000 + 32,000 against 5 yen a kg of 6,000 kg: the line through them is 14,000 + 6 a kg.
        Assert.Equal((78_000.0, 30_000.0), (domestic.ActualYen, domestic.TariffYen!.Value));
        Assert.Equal(30_000.0 / 78_000 - 1, domestic.Gap!.Value, 9);
        Assert.Equal((14_000.0, 6.0), (domestic.FitBase!.Value, domestic.FitPerKg!.Value));
        Assert.Null(result.Ports.Single(p => p.Kind == "Devanning").TariffYen);
        Assert.DoesNotContain(result.Ports, p => p.Kind == "Duty");

        // The lane's four shipments of the year, priced by its rate a revenue ton.
        LaneCalibration lane = Assert.Single(result.Lanes);
        Assert.Equal((Vendor, Port, 4, 300_000.0), (lane.From, lane.To, lane.Shipments, lane.ActualYen));
        Assert.Equal(4 * 10_000 + 40_000 * 6.5, lane.TariffYen!.Value, 6);
        Assert.Equal((10_000.0, 40.0), (lane.FitBase!.Value, lane.FitPerKg!.Value));

        LegCalibration leg = Assert.Single(result.Legs);
        Assert.Equal((20.0, 3.0), (leg.ToPortMedian!.Value, leg.OnMedian!.Value));
        Assert.Equal((20.0, 3.0), (leg.ToPortQ60!.Value, leg.OnQ60!.Value));
    }

    [Fact]
    public void A_manager_adopts_the_means_at_a_port_and_a_lanes_fit()
    {
        ShipmentStore store = new(Planners);
        ShipmentDesk shipments = new(store);
        string header = "ShipmentNo,InvoiceNo,InvoiceDate,Currency,Mode,FromType,From,ToType,To,Port,GrossKg,Freight";
        Assert.Null(shipments.Import(Someone.Planner, System.Text.Encoding.UTF8.GetBytes(string.Join("\n", header,
            "a,1,2025-05-01,JPY,Vessel,Vendor,v1,Warehouse,1,port,1000,50000",
            "b,2,2025-06-01,JPY,Vessel,Vendor,v1,Warehouse,1,port,2000,90000",
            "c,3,2025-07-01,JPY,Vessel,Vendor,v1,Warehouse,1,port,3000,130000")), "edi.csv").Refusal);
        foreach (var (no, yen) in new[] { ("a", 20_000m), ("b", 26_000m), ("c", 32_000m) })
            Assert.Null(shipments.AddCharge(Someone.Planner, no, ChargeKinds.DomesticFreight, "JPY", yen).Refusal);
        FreightTariffs tariffs = new(Planners);
        FreightDesk freight = new(tariffs);
        Assert.Null(freight.Set(Someone.Manager, new FreightNodeCharge(FreightModes.Vessel, Port, "DomesticFreight", ChargeBases.ChargeableKg, 5, 1_000)));
        CalibrationDesk desk = new(shipments, tariffs, freight);

        Assert.Contains("Required role: Manager", desk.AdoptPort(Someone.Planner, FreightModes.Vessel, Port.Code));
        Assert.Null(desk.AdoptPort(Someone.Manager, FreightModes.Vessel, Port.Code));
        FreightNodeCharge adopted = Assert.Single(tariffs.Now().Charges);
        Assert.Equal(("DomesticFreight", ChargeBases.Shipment, 26_000.0, FreightSources.Entered, Someone.Manager.Login), (adopted.Kind, adopted.Basis, adopted.Amount, adopted.Source, adopted.SetBy));
        Assert.Equal(0, desk.Of()!.Ports.Single().Gap!.Value, 9);

        // The tariffs page shows each against the actuals.
        Assert.Null(freight.Set(Someone.Manager, new FreightNodeCharge(FreightModes.Vessel, Port, "Handling", ChargeBases.Shipment, 1_000)));
        using (Bunit.BunitContext context = new())
        {
            Someone.AtDesk(context.Services, Path.Combine(_root, "lake"), Planners);
            context.JSInterop.Mode = Bunit.JSRuntimeMode.Loose;
            var page = context.Render<QMS.Web.Components.Pages.FreightPage>();
            string[] gaps = [.. page.FindAll("table[aria-label='Charges at nodes'] tbody tr").Select(r => r.Children[8].TextContent.Trim())];
            Assert.Equal(["0%", "Not charged"], gaps);
        }
        Assert.Null(freight.RemoveCharge(Someone.Manager, FreightModes.Vessel, Port, "Handling", ChargeBases.Shipment));

        Assert.Null(desk.AdoptLane(Someone.Manager, FreightModes.Vessel, Vendor, Port));
        FreightRate rate = Assert.Single(tariffs.Now().Rates);
        Assert.Equal((10_000.0, 40_000.0), (rate.Base, rate.PerTon));
        Assert.Equal("No Air lane from vendor v1 to port port was calibrated.", desk.AdoptLane(Someone.Manager, FreightModes.Air, Vendor, Port));
        // The legs: too few shipments with dates here.
        Assert.Equal("No Vessel legs from vendor v1 to port port were calibrated.", desk.AdoptLegs(Someone.Manager, FreightModes.Vessel, Vendor, Port.Code));
    }

    [Fact]
    public void A_run_reads_the_shipments_only_where_the_port_has_no_charge_a_shipment()
    {
        KeptShipments kept = new(
            [.. Four.Take(3).Select(a => new Shipment(a.ShipmentNo, a.Mode, a.From, a.To, a.Port, a.Shipped, null, null, null, a.GrossKg, null, ShipmentSources.Edi,
                [new ShipmentInvoice("i", a.Shipped, "JPY", null, null)], []))],
            [.. Four.Take(3).SelectMany(a => a.ChargesYen.Select((c, n) => new ShipmentCharge(n, a.ShipmentNo, c.Key, "JPY", (decimal)c.Value!.Value, null, "x", default)))],
            []);
        using DataFrame invoices = DataFrame.From<FreightInvoice>([]), vendors = DataFrame.From<VendorRow>([new("v1", "G1")]), rates = DataFrame.From<CurrencyRate>([]);
        using RawTables store = new(("PO_FREIGHT_CHARGE", invoices), ("VENDOR_MASTER", vendors), ("MULTICURRENCY", rates));
        Assert.Equal(43_000, PortCharges.Of(Calibration.Freight(FreightBook.Empty, kept, store, Day).On(Day)));
        Assert.Same(FreightBook.Empty, Calibration.Freight(FreightBook.Empty, KeptShipments.None, store, Day));
    }

    [Fact]
    public void A_charge_none_was_charged_shows_and_a_wrong_sea_record_is_left_out_of_the_fit()
    {
        FreightBook tariffs = new([], [], [new FreightNodeCharge(FreightModes.Vessel, Port, "Handling", ChargeBases.Miscellaneous, 5_000)]);
        // Sea freight of more than a fifth of the goods value (a million yen) is a wrong record: left out, as the invoices' fit does.
        ActualShipment[] shipments = [.. Four.Take(3), Sea("wrong", Day.AddDays(-10), 4_000, 900_000, ("Customs", 12_000))];
        CalibrationResult result = Calibration.Of(shipments, tariffs, Day);
        PortChargeCalibration handling = result.Ports.Single(p => p.Kind == "Handling");
        Assert.Equal((0.0, 20_000.0, true, (double?)null), (handling.ActualYen, handling.TariffYen!.Value, handling.Unbilled, handling.Gap));
        LaneCalibration lane = Assert.Single(result.Lanes);
        Assert.Equal((3, 270_000.0, true), (lane.Shipments, lane.ActualYen, lane.Adoptable));
    }

    private sealed record VendorRow(string VendorCode, string? GlobalCode);
}
