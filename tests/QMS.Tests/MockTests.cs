using System.Diagnostics;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Bins;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.Storage;
using QMS.Mock;
using QMS.Web;

namespace QMS.Tests;

/// <summary>A small test environment, made, imported and planned once by the command itself, as anyone would.</summary>
public sealed class MockEnvironment : IDisposable
{
    public string Root { get; } = Path.Combine(Path.GetTempPath(), $"qms-mock-{Guid.NewGuid():N}");

    public string Output { get; }

    public int ExitCode { get; }

    public MockEnvironment()
    {
        ProcessStartInfo start = new("dotnet", [Path.Combine(AppContext.BaseDirectory, "qms.dll"), "mock", Root, "--scale", "0.15"]) { RedirectStandardOutput = true, WorkingDirectory = Path.GetTempPath() };
        using Process qms = Process.Start(start)!;
        Output = qms.StandardOutput.ReadToEnd();
        qms.WaitForExit();
        ExitCode = qms.ExitCode;
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        if (Directory.Exists(Root)) Directory.Delete(Root, recursive: true);
    }
}

/// <summary>The invented business: planned from nothing, consistent with itself, with something of everything, and nobody's.</summary>
public sealed class MockTests(MockEnvironment mock) : IClassFixture<MockEnvironment>
{
    private static readonly DateOnly Day = MockSettings.Default.AsOf;

    private sealed record Movement(DateOnly TRANS_DATE, string Warehouse, string ITEMNUM, double QTY, double BALANCE);

    private PlanLake Lake => new(Path.Combine(mock.Root, "lake"));

    private List<T> Rows<T>(string table)
    {
        using DataFrame rows = Lake.ReadDay(table, Day, PlanLake.Main);
        return rows.AsQueryable<T>().ToList();
    }

    [Fact]
    public void A_lake_with_nothing_but_the_erps_tables_is_planned_and_has_something_of_everything()
    {
        Assert.True(mock.ExitCode == 0, mock.Output);
        string[] Kinds<T>(string table, Func<T, string> kind) => [.. Rows<T>(table).Select(kind).Distinct()];
        Assert.Empty(new[] { "Intermittent Demand", "Single Demand", "New Item", "Replaced", "Steady Demand", "Seasonal Demand", "Trended Demand" }.Except(Kinds<DemandClass>(DemandTypeTable.Name, d => d.DemandType)));
        Assert.Empty(new[] { PlanExceptions.Late, PlanExceptions.Unsourced, PlanExceptions.OverConsumed, PlanExceptions.OrderLate }.Except(Kinds<PlanException>(PlanExceptions.Name, e => e.Symptom)));
        Assert.Empty(new[] { PlanExceptions.NoActiveSource, PlanExceptions.RouteNotAllowed, PlanExceptions.NoRoute, PlanExceptions.SupplyLate }.Except(Kinds<ExceptionCause>(PlanExceptions.Causes, c => c.CauseCode)));
        Assert.Empty(new[] { SmartMrp.Sea, SmartMrp.Bridge, SmartMrp.Main }.Except(Kinds<SmartOrder>(MrpTable.Name, o => o.Plan)));
        Assert.Empty(new[] { Etas.Confirmed, Etas.Shipped, Etas.Single }.Except(Kinds<EtaRow>(EtaTable.Name, e => e.ETA_Flag)));
        Assert.NotEmpty(Rows<ConsolidationLine>(Consolidation.Name));
        Assert.NotEmpty(Rows<BlockedFlight>(Flights.Name));
    }

    private (BinMap Map, StockWeeks Weeks) Warehouse()
    {
        ServiceCollection services = new();
        Web.Web.AddDesk(services, Path.Combine(mock.Root, "lake"), Path.Combine(mock.Root, "overrides.db"));
        using ServiceProvider provider = services.BuildServiceProvider();
        PlannerDesk desk = provider.GetRequiredService<PlannerDesk>();
        BinMap map = desk.Bins(Assert.Single(desk.BinWarehouses()));
        return (map, desk.Weeks(map, true)!);
    }

    private List<Movement> Ledger()
    {
        using DataFrame ledger = DataFrame.ReadIceberg(Lake.Location(MockDatabase.Ledger));
        return ledger.AsQueryable<Movement>().ToList();
    }

    [Fact]
    public void The_stock_is_what_the_ledger_adds_up_to()
    {
        using DataFrame stock = DataFrame.ReadIceberg(Lake.Location("STKOH_IWI_AVAIL"));
        using DataFrame lots = DataFrame.ReadIceberg(Lake.Location("STKOH"));
        Dictionary<string, double> held = stock.AsQueryable<OnHand>().Where(s => s.QTYOH > 0).ToList().ToDictionary(s => s.ITEMNUM, s => s.QTYOH!.Value);
        Assert.Equal(held.OrderBy(h => h.Key), Ledger().GroupBy(l => l.ITEMNUM).Select(g => KeyValuePair.Create(g.Key, g.Sum(l => l.QTY))).Where(h => h.Value > 0).OrderBy(h => h.Key));
        Assert.Equal(held.Values.Sum(), lots.AsQueryable<BinStock>().Select(l => l.QTYOH).ToList().Sum());
        Assert.All(Ledger(), l => Assert.True(l.BALANCE >= 0));
    }

    [Fact]
    public void The_warehouse_worked_back_comes_near_the_ledger()
    {
        var (map, weeks) = Warehouse();
        Assert.NotEmpty(map.Pairs);
        Assert.NotEmpty(map.Placeless);
        Assert.True(map.OffTheMap > 0);
        Assert.NotEmpty(Slotting.Of(map).LightUp);

        ILookup<string, Movement> ledger = Ledger().ToLookup(l => l.ITEMNUM);
        ILookup<string, BinLot> lots = weeks.Lots.ToLookup(l => l.ITEMNUM);
        string[] moved = [.. weeks.Flows.Where(f => f.Step <= weeks.Now).Select(f => f.ITEMNUM).Distinct()];
        foreach (int step in new[] { weeks.Now, weeks.Now - 4, 0 })
        {
            double True(string item) => ledger[item].LastOrDefault(l => l.TRANS_DATE <= weeks.Buckets[step].End)?.BALANCE ?? 0;
            double[] off = [.. moved.Select(i => Math.Abs(lots[i].Sum(l => l.Pieces[step]) - True(i)))];
            double right = off.Count(o => o < 0.5) / (double)off.Length, pieces = off.Sum() / moved.Sum(True);
            // Kits received and orders that waited are what it cannot know.
            if (step == weeks.Now) Assert.Equal((1, 0), (right, pieces));
            else Assert.True(right > 0.85 && pieces < 0.1, $"step {step}: {right:P0} of the items right, {pieces:P1} of the pieces off");
        }
    }

    [Fact]
    public void The_same_seed_makes_the_same_business()
    {
        string[] folders = [.. Enumerable.Range(0, 3).Select(i => Path.Combine(mock.Root, $"again{i}"))];
        MockSettings small = MockSettings.Default with { Scale = 0.02, AsOf = new(2025, 6, 30) };
        Mocked[] made = [MockDatabase.Write(folders[0], small), MockDatabase.Write(folders[1], small), MockDatabase.Write(folders[2], small with { Seed = 7 })];
        byte[][] files = [.. made.Select(m => File.ReadAllBytes(m.Database))];
        Assert.True(files[0].AsSpan().SequenceEqual(files[1]));
        Assert.False(files[0].AsSpan().SequenceEqual(files[2]));
        Assert.Throws<IOException>(() => MockDatabase.Write(folders[0], small));
    }

    /// <summary>The repository is public: nothing that names something in the real business may come out of the generator.</summary>
    [WarehouseFact]
    public void Nothing_in_it_is_the_real_businesss()
    {
        HashSet<string> real = Names(WarehouseFactAttribute.Database), invented = Names(Path.Combine(mock.Root, MockDatabase.Database));
        Assert.True(invented.Count > 1000);
        Assert.Empty(invented.Intersect(real));

        static HashSet<string> Names(string database)
        {
            using SqliteConnection source = WarehouseSource.Open(database);
            using SqliteCommand command = source.CreateCommand();
            command.CommandText = """
                SELECT ITEMNUM FROM IIM UNION SELECT VendorCode FROM VENDOR_MASTER UNION SELECT VendorName FROM VENDOR_MASTER UNION SELECT GlobalCode FROM VENDOR_MASTER
                UNION SELECT HCUST FROM DEMANDHISTORY_RAW UNION SELECT LORD FROM DEMANDHISTORY_RAW UNION SELECT PONUM FROM PO_DELIVERY_HISTORY_RAW UNION SELECT PONUM FROM PO_INTRANSIT_RAW
                UNION SELECT WLOC FROM ILM WHERE WLTYP <> 'P' UNION SELECT LDESC FROM IWM UNION SELECT CXPPLC FROM IIM UNION SELECT PGC FROM IIM UNION SELECT ShipmentNum FROM PO_FREIGHT_CHARGE
                """;
            using SqliteDataReader reader = command.ExecuteReader();
            HashSet<string> names = [];
            while (reader.Read())
                if (!reader.IsDBNull(0) && reader.GetString(0).Trim() is { Length: > 0 } name) names.Add(name);
            return names;
        }
    }
}
