using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class BuyerOrdersTests : IDisposable
{
    private static readonly DateOnly Friday = new(2025, 7, 18);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-buyers-{Guid.NewGuid():N}");
    private string Planners => Path.Combine(_root, "overrides.db");
    private readonly Worklist _worklist;
    private readonly BuyerOrders _orders;

    public BuyerOrdersTests()
    {
        Directory.CreateDirectory(_root);
        _worklist = new(new PlanLake(Path.Combine(_root, "lake")), new DecisionStore(Planners));
        _orders = new(_worklist, Planners);
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_root, recursive: true);
    }

    /// <summary>The day's plan published: an item and its quantity a line.</summary>
    private void Plan(params (string Item, long Quantity)[] lines)
    {
        using DataFrame rows = DataFrame.From<SmartOrder>([.. lines.Select(l => new SmartOrder(
            l.Item, "1", "v", "Vessel", "Sea", l.Quantity, 60, Friday.AddDays(60), null, "Y", null, null, "Steady Demand", "Active", 0, 0, 0, 0, 0, 1, "SEAL", "P", Friday))]);
        new PlanLake(Path.Combine(_root, "lake")).Write(MrpTable.Name, rows, Friday);
    }

    private void Decide(string item, long quantity, string? reason = null, string? note = null) =>
        Assert.Null(_worklist.Decide(new(new(Friday, item, "1", "v", "Vessel"), quantity, reason, note), null, "planner").Refusal);

    private List<string> Export(string file, bool all = false) =>
        [.. _orders.Export(Friday, Path.Combine(_root, file), (rows, path) => rows.WriteCsv(path), "planner", all)!.Value.Export?.Lines.Select(Show) ?? []];

    private static string Show(BuyerLine l) => $"{l.Action} {l.ITEMNUM} {l.Quantity} (sent {l.SentQty}, planned {l.RecommendedQty})";

    [Fact]
    public void The_buyers_get_what_was_approved_or_changed_at_the_quantity_decided_and_the_rest_is_counted()
    {
        Plan(("a", 10), ("b", 5), ("c", 7), ("d", 3));
        Decide("a", 10);
        Decide("b", 8, ReasonCodes.KnownDemand, "a project");
        Decide("c", 0, ReasonCodes.Budget);

        var (lines, held) = _orders.Open(Friday)!.Value;

        Assert.Equal(["new a 10 (sent 0, planned 10)", "new b 8 (sent 0, planned 5)"], lines.Select(Show));
        Assert.StartsWith("Known demand not reflected in history", lines[1].Reason);
        Assert.Equal(("a project", "planner", "SEAL", Friday), (lines[1].Note, lines[1].DecidedBy, lines[1].ITEMDESC, lines[1].PlanDate));
        Assert.Equal((1L, 0L, 1L, 0), (held.Undecided, held.Stale, held.Rejected, held.Gone.Count));
    }

    [Fact]
    public void A_line_is_sent_once_and_then_only_what_changed_of_it()
    {
        Plan(("a", 10), ("b", 5), ("c", 7), ("d", 3));
        Decide("a", 10);
        Decide("b", 5);
        Decide("c", 7);
        Assert.Equal(3, Export("1.csv").Count);

        Assert.Empty(Export("2.csv"));
        Assert.False(File.Exists(Path.Combine(_root, "2.csv")));

        Decide("a", 10); // approved again: the buyers have it
        Decide("b", 6, ReasonCodes.VendorTerms);
        Decide("c", 0, ReasonCodes.Budget);
        Decide("d", 3);
        Assert.Equal(["change b 6 (sent 5, planned 5)", "cancel c 0 (sent 7, planned 7)", "new d 3 (sent 0, planned 3)"], Export("3.csv"));
        Assert.Empty(Export("4.csv"));

        // Cancelled, then wanted after all: a new order. All the lines: those sent too, marked, not sent again.
        Decide("c", 7);
        Assert.Equal(
            ["sent a 10 (sent 10, planned 10)", "sent b 6 (sent 6, planned 5)", "new c 7 (sent 0, planned 7)", "sent d 3 (sent 3, planned 3)"], Export("5.csv", all: true));
        Assert.Empty(Export("6.csv", all: true));
    }

    [Fact]
    public void A_plan_published_again_holds_its_lines_back_until_decided_again()
    {
        Plan(("a", 10), ("b", 5), ("c", 7));
        Decide("a", 10);
        Decide("b", 5);
        Export("1.csv");
        Decide("c", 7);
        Plan(("a", 12), ("c", 7));

        var (lines, held) = _orders.Open(Friday)!.Value;
        Assert.Empty(lines);
        Assert.Equal(2, held.Stale);
        Assert.Equal(new SentLine("b", "1", "v", "Vessel", 5), Assert.Single(held.Gone)); // the buyers have it, the plan has not

        Decide("a", 12);
        Assert.Equal(["change a 12 (sent 10, planned 12)"], Export("2.csv"));
    }

    [Fact]
    public void A_file_is_not_overwritten_and_one_that_fails_leaves_nothing_sent()
    {
        Plan(("a", 10));
        Assert.Empty(_orders.Open(Friday)!.Value.Lines); // no decision at all
        Decide("a", 10);
        string file = Path.Combine(_root, "orders.csv");
        File.WriteAllText(file, "the first");
        Assert.Throws<IOException>(() => Export("orders.csv"));
        Assert.Equal("the first", File.ReadAllText(file));

        Assert.Throws<InvalidOperationException>(() => _orders.Export(Friday, Path.Combine(_root, "half.csv"), (_, path) =>
        {
            File.WriteAllText(path, "half");
            throw new InvalidOperationException("the disk is full");
        }, "planner"));
        Assert.False(File.Exists(Path.Combine(_root, "half.csv")));
        Assert.Single(Export("whole.csv"));
        Assert.Null(_orders.Open(Friday.AddDays(1)));
        Assert.Null(_orders.Export(Friday.AddDays(1), Path.Combine(_root, "none.csv"), (_, _) => { }, "planner"));
    }

    [Fact]
    public void An_item_number_keeps_its_leading_zeros_in_Excel()
    {
        Plan(("0266211400", 10));
        Decide("0266211400", 10);
        string file = Path.Combine(_root, "orders.xlsx");
        _orders.Export(Friday, file, (rows, path) => rows.WriteExcel(path, sheetName: "orders", autofit: true, freezeHeader: true), "planner");

        using System.IO.Compression.ZipArchive book = System.IO.Compression.ZipFile.OpenRead(file);
        string Part(string name)
        {
            using StreamReader reader = new(book.GetEntry(name)!.Open());
            return reader.ReadToEnd();
        }
        Assert.Contains(">0266211400<", Part("xl/sharedStrings.xml")); // text, not a number
        Assert.DoesNotContain("<v>266211400</v>", Part("xl/worksheets/sheet1.xml"));
    }

    [Fact]
    public void The_lines_are_chosen_by_the_engine()
    {
        IQueryable<BuyerLine> query = BuyerOrders.Of(
            Array.Empty<BuyerOrders.Line>().AsPolarsQueryable(), Array.Empty<SentLine>().AsPolarsQueryable(), Array.Empty<Reason>().AsPolarsQueryable(), Array.Empty<ApprovedOrder>().AsPolarsQueryable(), Friday);
        string plan = query.Explain();
        Assert.True(plan.StartsWith("[Query Plan - 100% Native Pushdown]"), plan);
    }

    [Fact]
    public void What_was_sent_stays_recorded()
    {
        Plan(("a", 10));
        Decide("a", 10);
        Export("1.csv");
        using SqliteConnection connection = new OverridesFile(Planners).Open();
        foreach (string sql in new[] { "DELETE FROM order_export_line", "UPDATE order_export_line SET quantity = 1", "DELETE FROM order_export", "UPDATE order_export SET file = 'x'" })
            Assert.Contains("append-only", Assert.Throws<SqliteException>(() => OverridesFile.Execute(connection, sql)).Message);
    }

    private static ProposedOrder Proposed(string item, string vendor, string source, long quantity, long early = 0, string? replacedBy = null) => new(
        item, "1", vendor, "Vessel", source, "Sea", quantity, 60, Friday.AddDays(60), null, "Y", null, null, "Steady Demand", "Active", 0, 0, 0, 0, 0, 1, "ROD", "P",
        Friday, null, quantity - early, early, source == ProposedOrders.Mrp ? null : new(2025, 8, 4), source == ProposedOrders.Mrp ? null : 100,
        source == ProposedOrders.Mrp ? null : 9_000, source == ProposedOrders.Mrp ? null : 1, null, source == ProposedOrders.Mrp ? null : 7_500,
        source == ProposedOrders.Mrp ? null : "to share the freight", replacedBy);

    [Fact]
    public void A_consolidated_line_is_decided_on_in_place_of_the_one_it_replaces_and_a_container_made_light_is_said()
    {
        Plan(("mrp only", 1)); // SmartMRP's table is not read where the day has proposals
        using (DataFrame rows = DataFrame.From<ProposedOrder>(
            [
                Proposed("a", "v", ProposedOrders.Mrp, 57, replacedBy: "consolidation: 89 now, from v"), Proposed("a", "v", ProposedOrders.Consolidated, 89, early: 31),
                Proposed("b", "w", ProposedOrders.Mrp, 96, replacedBy: "consolidation: nothing now"), Proposed("c", "v", ProposedOrders.Mrp, 5),
            ]))
            new PlanLake(Path.Combine(_root, "lake")).Write(ProposedOrders.Name, rows, Friday);

        using (DataFrame lines = _worklist.Of(Friday)!)
            Assert.Equal(["a 89", "c 5"], Enumerable.Range(0, (int)lines.Height).Select(i => $"{lines.GetValue<string>(i, "ITEMNUM")} {lines.GetValue<long>(i, "OrderQty")}"));
        using (DataFrame replaced = _worklist.Replaced(Friday)!)
            Assert.Equal(2, replaced.Height);
        DecisionOutcome refused = _worklist.Decide(new(new(Friday, "b", "1", "w", "Vessel"), 96, null, null), null, "planner");
        Assert.Equal(DecisionRefusal.NoSuchLine, refused.Refusal);
        Assert.Contains("open for decision; it was replaced by consolidation: nothing now", refused.Message);

        Decide("a", 89); // the consolidation's line, though the one replaced has the same key
        Decide("c", 5);
        var (orders, held) = _orders.Open(Friday)!.Value;
        Assert.Equal(["a 89 Consolidation 2025-08-04 to share the freight", "c 5 MRP  "], orders.Select(l => $"{l.ITEMNUM} {l.Quantity} {l.Source} {l.SuggestedSailing:yyyy-MM-dd} {l.Why}"));
        Assert.Empty(held.Light);

        Decide("a", 58, ReasonCodes.DueOnly); // 31 pieces of 100 kg less: 5.9 t, LCL is cheaper under 7.5
        Assert.Equal(new LightSailing("v", new(2025, 8, 4), 9_000, 5_900, 7_500), Assert.Single(_orders.Open(Friday)!.Value.Held.Light));
    }
}
