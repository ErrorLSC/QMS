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
        Assert.StartsWith("This sea lane already has a container type.",
            desk.Set(Someone.Manager, new FreightUnit(FreightModes.Vessel, Vendor("a"), Port, "40HQ", 230_000, 26_000, 68_000)));
        // Any odd way of travel is kept, though planning does not take it yet.
        Assert.Null(desk.Set(Someone.Manager, new FreightUnit(FreightModes.Train, new(FreightNode.Centre, "c"), Warehouse("2"), "12 ft", 60_000, 5_000, 19_000)));
        Assert.Null(FreightDesk.Used(FreightModes.Train, new(FreightNode.Centre, "c"), Warehouse("2"), unit: true));
    }

    [Fact]
    public void Sea_lanes_take_the_tariffs_in_the_place_of_the_fitted_charges()
    {
        Dictionary<string, Lane> fitted = new() { ["a"] = new(17_000, 37_500, 298_000, Domestic: 35_000), ["b"] = new(15_000, 30_000, 240_000, Domestic: 35_000) };
        Assert.Same(fitted, ConsolidationTable.Tariffed(fitted, FreightBook.Empty, 35_000));

        FreightBook book = new(
            [new(FreightModes.Vessel, Vendor("a"), Port, 12_000, 20_000), new(FreightModes.Vessel, Vendor("c"), Port, 9_000, 25_000), new(FreightModes.Vessel, AnyVendor, Port, 1, 1)],
            [new(FreightModes.Vessel, AnyVendor, Port, "20GP", 160_000, 20_000, 30_000)]);
        Dictionary<string, Lane> lanes = ConsolidationTable.Tariffed(fitted, book, 35_000, containerPrice: 170_000);

        Assert.Equal(new Lane(12_000, 20_000, 160_000, 20_000, 30_000, 35_000), lanes["a"]);
        // The rate for any vendor stands for b's fit; c has no invoices, but a rate of its own.
        Assert.Equal(new Lane(1, 1, 160_000, 20_000, 30_000, 35_000), lanes["b"]);
        Assert.Equal(new Lane(9_000, 25_000, 160_000, 20_000, 30_000, 35_000), lanes["c"]);
        Assert.Equal(["a", "b", "c"], lanes.Keys.Order());

        // Without a container in the tariffs, the settings' price, else 7.5 t by LCL.
        FreightBook rates = new([new(FreightModes.Vessel, Vendor("c"), Port, 9_000, 25_000)], []);
        Assert.Equal(170_000, ConsolidationTable.Tariffed(fitted, rates, 35_000, containerPrice: 170_000)["c"].ContainerPrice);
        Assert.Equal(9_000 + 25_000 * 7.5, ConsolidationTable.Tariffed(fitted, rates, 35_000)["c"].ContainerPrice);
        Assert.Equal(298_000, ConsolidationTable.Tariffed(fitted, rates, 35_000)["a"].ContainerPrice);
    }

    [Fact]
    public void Transfers_take_the_trucks_and_parcels_of_the_tariffs()
    {
        SupplyLane lane = new("1", "2", "W1", "Truck", 1_500, 20_000);
        Assert.Same(TruckType.Common, Transfers.TrucksTo("2", TruckType.Common, FreightBook.Empty));
        Assert.Equal(lane, Transfers.Tariffed(lane, FreightBook.Empty));

        FreightBook book = new(
            [new(FreightModes.Courier, Warehouse("1"), Warehouse("2"), 1_000, 18_000)],
            [new(FreightModes.Truck, AnyWarehouse, Warehouse("2"), "13 t", 95_000, 13_000, 60_000, 9.6)]);
        Assert.Equal([new TruckType("13 t", 13_000, 60_000, 9.6, 95_000)], Transfers.TrucksTo("2", TruckType.Common, book));
        Assert.Same(TruckType.Common, Transfers.TrucksTo("3", TruckType.Common, book));
        Assert.Equal(lane with { ParcelBase = 1_000, ParcelPerTon = 18_000 }, Transfers.Tariffed(lane, book));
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
        Assert.Equal(("20GP", "The container of the vendor's sailings", "a"),
            (unit.GetProperty("unit").GetString(), unit.GetProperty("usedFor").GetString(), unit.GetProperty("from").GetProperty("code").GetString()));

        Assert.Equal(HttpStatusCode.NoContent, (await manager.PostAsJsonAsync("/api/freight/units/remove",
            new { mode = "Vessel", from = new { kind = "Vendor", code = "a" }, to = new { kind = "Port", code = "port" }, unit = "20GP" })).StatusCode);
        Assert.True(new FreightTariffs(Planners).Now().IsEmpty);
    }
}
