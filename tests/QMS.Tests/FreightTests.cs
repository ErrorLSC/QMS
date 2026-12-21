using Polars.CSharp.Linq;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Data.Sqlite;
using QMS.Core.Accounts;
using QMS.Core.Fcl;
using QMS.Core.Freight;
using QMS.Core.Network;
using QMS.Core.Storage;
using Polars.CSharp;

namespace QMS.Tests;

/// <summary>The freight tariffs the planners keep: by lane between nodes, the nearest standing for a lane without its own, and what planning takes of them.</summary>
public sealed class FreightTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qms-freight-").FullName;

    private string Planners => Path.Combine(_root, "overrides.db");

    private static readonly FreightNode Port = FreightNode.SharedPort, AnyVendor = new(FreightNode.Vendor, FreightNode.Any), AnyWarehouse = new(FreightNode.Warehouse, FreightNode.Any);

    private static FreightNode Vendor(string code) => new(FreightNode.Vendor, code);

    private static FreightNode Warehouse(string code) => new(FreightNode.Warehouse, code);

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        PageWaits.DeleteFolder(_root);
    }

    [Fact]
    public void A_lane_without_a_tariff_of_its_own_takes_the_nearest_that_stands_for_it()
    {
        FreightBook book = new(
            [new(FreightModes.Vessel, AnyVendor, Port, 10_000, 30_000), new(FreightModes.Vessel, Vendor("a"), Port, 5_000, 20_000)],
            [new(FreightModes.Truck, AnyWarehouse, AnyWarehouse, "10 t", 80_000, 10_000, 55_000, 9.6), new(FreightModes.Truck, AnyWarehouse, AnyWarehouse, "4 t", 50_000, 4_000, 30_000, 6.2),
                new(FreightModes.Truck, AnyWarehouse, Warehouse("2"), "2 t", 35_000, 2_000, 10_000, 3.1)]);

        Assert.Equal(5_000, book.Rate(FreightModes.Vessel, Vendor("a"), Port)!.Base);
        Assert.Equal(10_000, book.Rate(FreightModes.Vessel, Vendor("b"), Port)!.Base);
        Assert.Null(book.Rate(FreightModes.Air, Vendor("a"), Port));
        // A lane's own units are all it has: the others' do not add to them.
        Assert.Equal(["2 t"], book.UnitsOf(FreightModes.Truck, Warehouse("1"), Warehouse("2")).Select(u => u.Unit));
        Assert.Equal(["4 t", "10 t"], book.UnitsOf(FreightModes.Truck, Warehouse("1"), Warehouse("3")).Select(u => u.Unit));
    }

    [Fact]
    public void Tariffs_are_kept_by_lane_and_the_latest_holds()
    {
        FreightDesk desk = new(new FreightTariffs(Planners));
        Assert.Null(desk.Set(Someone.Manager, new FreightRate(FreightModes.Vessel, Vendor(" a "), Port, 5_000, 20_000)));
        Assert.Null(desk.Set(Someone.Manager, new FreightRate(FreightModes.Vessel, Vendor("a"), Port, 6_000, 21_000)));
        Assert.Null(desk.Set(Someone.Manager, new FreightUnit(FreightModes.Vessel, Vendor("a"), Port, "20GP", 150_000, 18_000, 28_000)));

        FreightBook book = new FreightTariffs(Planners).Now();
        FreightRate rate = Assert.Single(book.Rates);
        Assert.Equal((Vendor("a"), 6_000.0, 21_000.0, Someone.Manager.Login), (rate.From, rate.Base, rate.PerTon, rate.SetBy));
        Assert.Equal("20GP", Assert.Single(book.Units).Unit);

        Assert.Null(desk.RemoveRate(Someone.Manager, FreightModes.Vessel, Vendor("a"), Port));
        Assert.Null(desk.RemoveUnit(Someone.Manager, FreightModes.Vessel, Vendor("a"), Port, "20GP"));
        Assert.True(desk.Book().IsEmpty);
        Assert.Equal("No Vessel rate exists from vendor a to port port.", desk.RemoveRate(Someone.Manager, FreightModes.Vessel, Vendor("a"), Port));
    }

    [Fact]
    public void Only_a_manager_keeps_the_tariffs_and_by_the_rules()
    {
        FreightDesk desk = new(new FreightTariffs(Planners));
        Assert.Contains("Required role: Manager", desk.Set(Someone.Planner, new FreightRate(FreightModes.Vessel, Vendor("a"), Port, 5_000, 20_000)));
        Assert.Equal("The mode must be one of Vessel, Truck, Train, Air, Courier.", desk.Set(Someone.Manager, new FreightRate("Ship", Vendor("a"), Port, 5_000, 20_000)));
        Assert.Equal("A node's type must be one of Vendor, Warehouse, Port, Centre.", desk.Set(Someone.Manager, new FreightRate(FreightModes.Vessel, new("Factory", "a"), Port, 5_000, 20_000)));
        Assert.Equal("The rate per revenue ton must be zero or more.", desk.Set(Someone.Manager, new FreightRate(FreightModes.Vessel, Vendor("a"), Port, 5_000, -1)));
        Assert.Equal("A truck's bed length is required: long goods need a bed that takes them.",
            desk.Set(Someone.Manager, new FreightUnit(FreightModes.Truck, AnyWarehouse, Warehouse("2"), "4 t", 50_000, 4_000, 30_000)));
        Assert.StartsWith("Trucks between warehouses are chartered by destination",
            desk.Set(Someone.Manager, new FreightUnit(FreightModes.Truck, Warehouse("1"), Warehouse("2"), "4 t", 50_000, 4_000, 30_000, 6.2)));
        Assert.Null(desk.Set(Someone.Manager, new FreightUnit(FreightModes.Vessel, Vendor("a"), Port, "20GP", 150_000, 18_000, 28_000)));
        // A sea lane charters several container types at once.
        Assert.Null(desk.Set(Someone.Manager, new FreightUnit(FreightModes.Vessel, Vendor("a"), Port, "40HQ", 230_000, 26_000, 68_000)));
        // Any odd way of travel is kept, though planning does not take it yet.
        Assert.Null(desk.Set(Someone.Manager, new FreightUnit(FreightModes.Train, new(FreightNode.Centre, "c"), Warehouse("2"), "12 ft", 60_000, 5_000, 19_000)));
        Assert.Null(FreightDesk.Used(FreightModes.Train, new(FreightNode.Centre, "c"), Warehouse("2"), unit: true));
    }

    private sealed record Coded(string VendorCode, string? GlobalCode);

    [Fact]
    public void A_vendor_is_named_by_a_code_the_vendor_master_knows()
    {
        PlanLake lake = new(Path.Combine(_root, "lake"));
        using (DataFrame vendors = DataFrame.From<Coded>([new("H01", "HUB"), new("H02", "HUB"), new("a", null)])) lake.Seed("VENDOR_MASTER", vendors, byDay: false);
        FreightDesk desk = new(new FreightTariffs(Planners), lake);
        Assert.Null(desk.Set(Someone.Manager, new FreightRate(FreightModes.Vessel, Vendor("H01"), Port, 5_000, 20_000)));
        Assert.Null(desk.Set(Someone.Manager, new FreightRate(FreightModes.Vessel, AnyVendor, Port, 5_000, 20_000)));
        Assert.Equal("Vendor HUB is a global code. Enter the vendor code instead: H01 or H02.",
            desk.Set(Someone.Manager, new FreightUnit(FreightModes.Vessel, Vendor("HUB"), Port, "20GP", 150_000, 18_000, 28_000)));
        Assert.Equal("Vendor zz is not in the vendor master of the latest data import.", desk.Set(Someone.Manager, new FreightRate(FreightModes.Vessel, Vendor("zz"), Port, 5_000, 20_000)));
        // An import is refused whole for one.
        string file = "Charged,Mode,FromType,From,ToType,To,Unit,Base,PerTon,Price,Kg,Litres,LengthM,ValidFrom,ValidTo\nquantity,Vessel,Vendor,a,Port,port,,1,1,,,,,,\nquantity,Vessel,Vendor,HUB,Port,port,,1,1,,,,,,\n";
        Assert.StartsWith("Vendor HUB is a global code", desk.Import(Someone.Manager, System.Text.Encoding.UTF8.GetBytes(file), "t.csv").Refusal);
    }

    [Fact]
    public void Sea_lanes_take_the_tariffs_in_the_place_of_the_fitted_charges()
    {
        Dictionary<string, Lane> fitted = new() { ["a"] = new(17_000, 37_500, 298_000, Domestic: 35_000), ["b"] = new(15_000, 30_000, 240_000, Domestic: 35_000) };
        Assert.Same(fitted, ConsolidationTable.Tariffed(fitted, FreightBook.Empty, 35_000));

        FreightBook book = new(
            [new(FreightModes.Vessel, Vendor("a"), Port, 12_000, 20_000), new(FreightModes.Vessel, Vendor("c"), Port, 9_000, 25_000), new(FreightModes.Vessel, AnyVendor, Port, 1, 1)],
            [new(FreightModes.Vessel, AnyVendor, Port, "20GP", 160_000, 20_000, 30_000)]);
        Dictionary<string, Lane> lanes = ConsolidationTable.Tariffed(fitted, book, 35_000);

        Assert.Equal(new Lane(12_000, 20_000, 160_000, 20_000, 30_000, 35_000), lanes["a"]);
        // The rate for any vendor stands for b's fit; c has no invoices, but a rate of its own.
        Assert.Equal(new Lane(1, 1, 160_000, 20_000, 30_000, 35_000), lanes["b"]);
        Assert.Equal(new Lane(9_000, 25_000, 160_000, 20_000, 30_000, 35_000), lanes["c"]);
        Assert.Equal(["a", "b", "c"], lanes.Keys.Order());

        // Without a container in the tariffs, a 20GP at what 7.5 t cost by LCL.
        FreightBook rates = new([new(FreightModes.Vessel, Vendor("c"), Port, 9_000, 25_000)], []);
        Assert.Equal(new ContainerType("20GP", 9_000 + 25_000 * 7.5), Assert.Single(ConsolidationTable.Tariffed(fitted, rates, 35_000)["c"].Containers));
        Assert.Equal(298_000, ConsolidationTable.Tariffed(fitted, rates, 35_000)["a"].Container.Price);

        // Every container type of the lane, the cheapest first.
        FreightBook types = new([], [
            new(FreightModes.Vessel, Vendor("a"), Port, "40HQ", 260_000, 26_000, 76_000), new(FreightModes.Vessel, Vendor("a"), Port, "20GP", 160_000, 18_000, 28_000)]);
        Assert.Equal([new ContainerType("20GP", 160_000), new ContainerType("40HQ", 260_000, 26_000, 76_000)], ConsolidationTable.Tariffed(fitted, types, 35_000)["a"].Containers);
    }

    [Fact]
    public void Transfers_take_the_trucks_and_parcels_of_the_tariffs()
    {
        SupplyLane lane = new("1", "2", "W1", "Truck");
        Assert.Same(TruckType.Common, Transfers.TrucksTo("2", FreightBook.Empty));
        // Without a tariff, nothing is known of a parcel's cost: it is planned at none, and the lane is shown as such.
        Assert.Equal(new ParcelRate(0, 0), Transfers.Parcels(lane, FreightBook.Empty));

        FreightBook book = new(
            [new(FreightModes.Courier, Warehouse("1"), Warehouse("2"), 1_000, 18_000)],
            [new(FreightModes.Truck, AnyWarehouse, Warehouse("2"), "13 t", 95_000, 13_000, 60_000, 9.6)]);
        Assert.Equal([new TruckType("13 t", 13_000, 60_000, 9.6, 95_000)], Transfers.TrucksTo("2", book));
        Assert.Same(TruckType.Common, Transfers.TrucksTo("3", book));
        Assert.Equal(new ParcelRate(1_000, 18_000), Transfers.Parcels(lane, book));
    }

    [Fact]
    public void A_tariff_holds_in_its_period_and_periods_of_one_lane_do_not_overlap()
    {
        FreightDesk desk = new(new FreightTariffs(Planners));
        DateOnly january = new(2027, 1, 1), march = new(2027, 3, 31), april = new(2027, 4, 1);
        Assert.Null(desk.Set(Someone.Manager, new FreightRate(FreightModes.Vessel, Vendor("a"), Port, 5_000, 20_000, ValidFrom: january, ValidTo: march)));
        Assert.Null(desk.Set(Someone.Manager, new FreightRate(FreightModes.Vessel, Vendor("a"), Port, 6_000, 24_000, ValidFrom: april)));
        Assert.Equal("Its validity overlaps the Vessel rate valid from 2027-01-01 to 2027-03-31. End that one first, or start this one after it.",
            desk.Set(Someone.Manager, new FreightRate(FreightModes.Vessel, Vendor("a"), Port, 7_000, 24_000, ValidFrom: march)));
        Assert.Equal("The end of validity must not be before its start.", desk.Set(Someone.Manager, new FreightRate(FreightModes.Vessel, Vendor("b"), Port, 1, 1, ValidFrom: april, ValidTo: march)));

        FreightBook book = desk.Book();
        Assert.Equal(2, book.Rates.Count);
        Assert.Equal(5_000, book.On(new(2027, 2, 15)).Rate(FreightModes.Vessel, Vendor("a"), Port)!.Base);
        Assert.Equal(6_000, book.On(new(2027, 9, 1)).Rate(FreightModes.Vessel, Vendor("a"), Port)!.Base);
        Assert.Null(book.On(new(2026, 12, 31)).Rate(FreightModes.Vessel, Vendor("a"), Port));

        // A period is changed by its start, and removed by it.
        Assert.Null(desk.Set(Someone.Manager, new FreightRate(FreightModes.Vessel, Vendor("a"), Port, 5_500, 20_000, ValidFrom: january, ValidTo: march)));
        Assert.Equal(5_500, desk.Book().On(new(2027, 2, 15)).Rate(FreightModes.Vessel, Vendor("a"), Port)!.Base);
        Assert.Null(desk.RemoveRate(Someone.Manager, FreightModes.Vessel, Vendor("a"), Port, april));
        Assert.Equal([january], desk.Book().Rates.Select(r => r.ValidFrom));
    }

    [Fact]
    public void A_file_of_tariffs_is_imported_whole_or_not_at_all()
    {
        FreightDesk desk = new(new FreightTariffs(Planners));
        static byte[] Csv(params string[] rows) => System.Text.Encoding.UTF8.GetBytes(string.Join("\n", ["Charged,Mode,FromType,From,ToType,To,Unit,Base,PerTon,Price,Kg,Litres,LengthM,ValidFrom,ValidTo", .. rows]));

        (int rates, int units, string? refusal) = desk.Import(Someone.Manager, Csv(
            "quantity,Vessel,Vendor,a,Port,port,,5000,20000,,,,,2027-01-01,",
            "unit,Vessel,Vendor,*,Port,port,40HQ,,,230000,26000,68000,,,",
            "unit,Truck,Warehouse,*,Warehouse,2,10 t,,,80000,10000,55000,9.6,,"), "rates.csv");
        Assert.Equal((1, 2, (string?)null), (rates, units, refusal));
        FreightBook book = desk.Book();
        Assert.All([.. book.Rates.Select(r => r.Source), .. book.Units.Select(u => u.Source)], s => Assert.Equal(FreightSources.Imported, s));
        Assert.Equal(new DateOnly(2027, 1, 1), Assert.Single(book.Rates).ValidFrom);

        // A wrong row stops the file: what was kept stays as it was.
        (rates, units, refusal) = desk.Import(Someone.Manager, Csv(
            "quantity,Vessel,Vendor,b,Port,port,,5000,20000,,,,,,",
            "unit,Truck,Warehouse,*,Warehouse,2,4 t,,,50000,4000,30000,,,"), "more.csv");
        Assert.Equal((0, 0, "Truck unit 4 t from any warehouse to warehouse 2: A truck's bed length is required: long goods need a bed that takes them."), (rates, units, refusal));
        Assert.Equal(["a"], desk.Book().Rates.Select(r => r.From.Code));
        Assert.Equal("more.csv, row 2: Charged must be quantity, unit, node or transit.", desk.Import(Someone.Manager, Csv("box,Vessel,Vendor,b,Port,port,,1,1,,,,,,"), "more.csv").Refusal);
        Assert.StartsWith("more.csv: Missing columns: Mode.", desk.Import(Someone.Manager, System.Text.Encoding.UTF8.GetBytes("Charged,FromType,From,ToType,To\nquantity,Vendor,a,Port,port"), "more.csv").Refusal);
        // Entered by hand, an imported tariff is entered.
        Assert.Null(desk.Set(Someone.Manager, new FreightRate(FreightModes.Vessel, Vendor("a"), Port, 5_100, 20_000, ValidFrom: new(2027, 1, 1))));
        Assert.Equal(FreightSources.Entered, Assert.Single(desk.Book().Rates).Source);
    }

    [Fact]
    public void A_plan_keeps_the_tariffs_it_took_as_they_were()
    {
        FreightBook book = new(
            [new(FreightModes.Courier, AnyWarehouse, Warehouse("3"), 1_500, 20_000, ValidFrom: new(2026, 1, 1), Source: FreightSources.Imported)],
            [new(FreightModes.Truck, AnyWarehouse, Warehouse("3"), "10 t", 80_000, 10_000, 55_000, 9.6)]);
        List<FreightTariffRow> rows = FreightUse.Rows(book, new(2026, 12, 31));
        Assert.Equal(2, rows.Count);
        FreightBook back = FreightUse.Book(rows);
        Assert.Equal(book.Rates, back.Rates);
        Assert.Equal(book.Units, back.Units);
    }

    [Fact]
    public async Task The_API_reads_tariffs_to_everyone_and_lets_a_manager_keep_them()
    {
        string settings = Path.Combine(_root, "qms.toml");
        File.WriteAllText(settings, "");
        using WebApplicationFactory<Program> api = new WebApplicationFactory<Program>().WithWebHostBuilder(b =>
            b.UseSetting("Qms:Lake", Path.Combine(_root, "lake")).UseSetting("Qms:Overrides", Planners).UseSetting("Qms:Settings", settings));
        using HttpClient planner = api.Asking(Planners), manager = api.Asking(Planners, Role.Manager);
        object container = new { mode = "Vessel", from = new { kind = "Vendor", code = "a" }, to = new { kind = "Port", code = "port" }, unit = "20GP", price = 150_000, kg = 18_000, litres = 28_000 };

        Assert.Equal(HttpStatusCode.Forbidden, (await planner.PostAsJsonAsync("/api/freight/units", container)).StatusCode);
        Assert.Equal(HttpStatusCode.NoContent, (await manager.PostAsJsonAsync("/api/freight/units", container)).StatusCode);
        HttpResponseMessage wrong = await manager.PostAsJsonAsync("/api/freight/rates", new { mode = "Vessel", from = new { kind = "Vendor", code = "a" }, to = new { kind = "Port", code = "port" } });
        Assert.Equal(HttpStatusCode.BadRequest, wrong.StatusCode);
        Assert.Contains("Required fields missing: base, perTon.", await wrong.Content.ReadAsStringAsync());

        using JsonDocument read = JsonDocument.Parse(await planner.GetStringAsync("/api/freight"));
        JsonElement unit = Assert.Single(read.RootElement.GetProperty("units").EnumerateArray());
        Assert.Equal(("20GP", "A container type of the vendor's sailings", "a"),
            (unit.GetProperty("unit").GetString(), unit.GetProperty("usedFor").GetString(), unit.GetProperty("from").GetProperty("code").GetString()));

        Assert.Equal(HttpStatusCode.NoContent, (await manager.PostAsJsonAsync("/api/freight/units/remove",
            new { mode = "Vessel", from = new { kind = "Vendor", code = "a" }, to = new { kind = "Port", code = "port" }, unit = "20GP" })).StatusCode);
        Assert.True(new FreightTariffs(Planners).Now().IsEmpty);
    }

    [Fact]
    public void Charges_at_the_port_are_kept_and_planning_takes_those_a_shipment()
    {
        FreightDesk desk = new(new FreightTariffs(Planners));
        Assert.Null(desk.Set(Someone.Manager, new FreightNodeCharge(FreightModes.Vessel, Port, "Customs", ChargeBases.Shipment, 12_000)));
        Assert.Null(desk.Set(Someone.Manager, new FreightNodeCharge(FreightModes.Vessel, Port, "Handling", ChargeBases.Miscellaneous, 3_000)));
        Assert.Null(desk.Set(Someone.Manager, new FreightNodeCharge(FreightModes.Vessel, Port, "DomesticFreight", ChargeBases.ChargeableKg, 6, 1_000)));
        Assert.Null(desk.Set(Someone.Manager, new FreightNodeCharge(FreightModes.Air, Port, "Customs", ChargeBases.Shipment, 9_000)));
        Assert.Equal("The type of charge must be one of DomesticFreight, Customs, Devanning, Handling, Other.",
            desk.Set(Someone.Manager, new FreightNodeCharge(FreightModes.Vessel, Port, "Duty", ChargeBases.GoodsValue, 3)));
        Assert.Equal("Kilograms a cubic metre are given only for a charge per chargeable kg.",
            desk.Set(Someone.Manager, new FreightNodeCharge(FreightModes.Vessel, Port, "Customs", ChargeBases.Shipment, 1, 1_000)));
        Assert.Equal("A share of the goods value is a per cent, 100 at most.", desk.Set(Someone.Manager, new FreightNodeCharge(FreightModes.Vessel, Port, "Other", ChargeBases.GoodsValue, 120)));
        Assert.Contains("Required role: Manager", desk.Set(Someone.Planner, new FreightNodeCharge(FreightModes.Vessel, Port, "Customs", ChargeBases.Shipment, 1)));

        FreightBook book = new FreightTariffs(Planners).Now();
        Assert.Equal(4, book.Charges.Count);
        Assert.Equal(15_000, book.ShipmentCharge(FreightModes.Vessel, Port)); // the chargeable kg is not planned yet
        Assert.Equal(15_000, PortCharges.Of(book.On(new DateOnly(2025, 7, 18))));
        Assert.Equal(PortCharges.Assumed, PortCharges.Of(FreightBook.Empty));
        Assert.Null(book.ShipmentCharge(FreightModes.Truck, Port));
        // As the plan keeps them.
        FreightBook kept = FreightUse.Book(FreightUse.Rows(book, new DateOnly(2025, 7, 18)));
        Assert.Equal(book.Charges.Select(c => (c.Mode, c.Node, c.Kind, c.Basis, c.Amount, c.KgPerM3)), kept.Charges.Select(c => (c.Mode, c.Node, c.Kind, c.Basis, c.Amount, c.KgPerM3)));

        Assert.Null(desk.RemoveCharge(Someone.Manager, FreightModes.Vessel, Port, "Handling", ChargeBases.Miscellaneous));
        Assert.Equal(12_000, new FreightTariffs(Planners).Now().ShipmentCharge(FreightModes.Vessel, Port));
        Assert.Equal("No Vessel miscellaneous Handling charge exists at port port.", desk.RemoveCharge(Someone.Manager, FreightModes.Vessel, Port, "Handling", ChargeBases.Miscellaneous));
        // A charge by weight alone leaves the sailing to the charge assumed.
        Assert.Null(desk.RemoveCharge(Someone.Manager, FreightModes.Vessel, Port, "Customs", ChargeBases.Shipment));
        Assert.Equal(PortCharges.Assumed, PortCharges.Of(new FreightTariffs(Planners).Now()));

        (int rates, int units, int charges, string? refusal) = desk.ImportAll(Someone.Manager, System.Text.Encoding.UTF8.GetBytes(
            "Charged,Mode,FromType,From,ToType,To,Kind,Basis,Amount\nnode,Vessel,Port,port,,,Devanning,Shipment,15000\n"), "port.csv");
        Assert.Equal((0, 0, 1, (string?)null), (rates, units, charges, refusal));
        Assert.Equal(15_000, PortCharges.Of(new FreightTariffs(Planners).Now()));
        Assert.Equal(FreightSources.Imported, new FreightTariffs(Planners).Now().Charges.Single(c => c.Kind == "Devanning").Source);
    }

    [Fact]
    public void A_route_takes_its_lanes_transit_days_whole_or_through_the_port_before_the_measured()
    {
        FreightDesk desk = new(new FreightTariffs(Planners));
        Assert.Null(desk.Set(Someone.Manager, new FreightTransit(FreightModes.Vessel, Vendor("a"), Port, 12)));
        Assert.Null(desk.Set(Someone.Manager, new FreightTransit(FreightModes.Vessel, Port, AnyWarehouse, 3)));
        Assert.Null(desk.Set(Someone.Manager, new FreightTransit(FreightModes.Air, Vendor("a"), Warehouse("1"), 4)));
        Assert.Equal("The transit days must be from 0 to 365.", desk.Set(Someone.Manager, new FreightTransit(FreightModes.Air, Vendor("a"), Warehouse("2"), -1)));
        Assert.Contains("Required role: Manager", desk.Set(Someone.Planner, new FreightTransit(FreightModes.Air, Vendor("a"), Warehouse("2"), 4)));

        FreightBook book = new FreightTariffs(Planners).Now();
        Assert.Equal(15, book.TransitDays(FreightModes.Vessel, Vendor("a"), Warehouse("1"))!.Value.Days);
        Assert.Equal(4, book.TransitDays(FreightModes.Air, Vendor("a"), Warehouse("1"))!.Value.Days);
        Assert.Null(book.TransitDays(FreightModes.Vessel, Vendor("b"), Warehouse("1"))); // no lane of b to the port
        Assert.Equal(book.Transits.Select(t => (t.Mode, t.From, t.To, t.Days)), FreightUse.Book(FreightUse.Rows(book, new DateOnly(2025, 7, 18))).Transits.Select(t => (t.Mode, t.From, t.To, t.Days)));

        // Overridden, else the lane's, else measured, else the vendor master's.
        IQueryable<QMS.Core.LeadTime.VendorLane> lanes = new QMS.Core.LeadTime.VendorLane[] { new("a", "Vessel", "1"), new("a", "Air", "1"), new("b", "Vessel", "1") }.AsPolarsQueryable();
        IQueryable<QMS.Core.LeadTime.LaneTransit> days = new QMS.Core.LeadTime.LaneTransit[] { new("a", "Vessel", "1", 15, "lanes"), new("a", "Air", "1", 4, "lane") }.AsPolarsQueryable();
        IQueryable<QMS.Core.LeadTime.TransportOverride> overrides = new QMS.Core.LeadTime.TransportOverride[] { new("a", "Air", 2, "scenario 'x'") }.AsPolarsQueryable();
        IQueryable<QMS.Core.LeadTime.TransportStats> none = Array.Empty<QMS.Core.LeadTime.TransportStats>().AsPolarsQueryable();
        IQueryable<QMS.Core.LeadTime.VendorLeadTime> master = new QMS.Core.LeadTime.VendorLeadTime[] { new("b", "Vessel", 30) }.AsPolarsQueryable();
        var chosen = QMS.Core.LeadTime.RouteLeadTimes.Transport(lanes, none, master, overrides, days).ToList().OrderBy(t => t.VendorCode).ThenBy(t => t.TransportMode)
            .Select(t => (t.VendorCode, t.TransportMode, t.Days, t.Source)).ToList();
        Assert.Equal([("a", "Air", (double?)2, "Override"), ("a", "Vessel", 15, "Lane"), ("b", "Vessel", 30, "VendorMaster")], chosen);

        Assert.Null(desk.RemoveTransit(Someone.Manager, FreightModes.Air, Vendor("a"), Warehouse("1")));
        Assert.Equal("No Air transit days exist from vendor a to warehouse 1.", desk.RemoveTransit(Someone.Manager, FreightModes.Air, Vendor("a"), Warehouse("1")));
    }
}
