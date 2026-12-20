using Bunit;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Storage;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>Replenishment above a million yen a line reaches the buyers only once approved.</summary>
public sealed class OrderApprovalsTests : IDisposable
{
    private static readonly DateOnly Friday = new(2025, 7, 18), Today = DateOnly.FromDateTime(DateTime.Today);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-large-{Guid.NewGuid():N}");
    private readonly BunitContext _page = new();

    private string Planners => Path.Combine(_root, "overrides.db");
    private Worklist List => _page.Services.GetRequiredService<Worklist>();
    private BuyerOrders Buyers => _page.Services.GetRequiredService<BuyerOrders>();
    private OrderApprovals Large => _page.Services.GetRequiredService<OrderApprovals>();

    public OrderApprovalsTests()
    {
        Directory.CreateDirectory(_root);
        Someone.AtDesk(_page.Services, Path.Combine(_root, "lake"), Planners);
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        // 100,000 yen a piece; e has no cost.
        using DataFrame costs = DataFrame.From<ItemCost>([.. "abcd".Select(i => new ItemCost($"{i}", 100_000)), new("e", null)]);
        new PlanLake(Path.Combine(_root, "lake")).Seed("IIM", costs, byDay: false);
    }

    public void Dispose()
    {
        _page.Dispose();
        PageWaits.DeleteFolder(_root);
    }

    private void Plan(params (string Item, long Quantity, string? Reason)[] lines) => Plan(4, lines);

    /// <param name="available">Below 0: customers wait.</param>
    private void Plan(long available, params (string Item, long Quantity, string? Reason)[] lines)
    {
        using DataFrame rows = DataFrame.From<SmartOrder>([.. lines.Select(l => new SmartOrder(
            l.Item, "1", "v", "Vessel", "Sea", l.Quantity, 60, Friday.AddDays(60), null, "Y", null, l.Reason, "Steady Demand", "Active", available, 2, 3, 12, 11, 1, $"PUMP {l.Item}", "P", Friday))]);
        new PlanLake(Path.Combine(_root, "lake")).Write(MrpTable.Name, rows, Friday);
    }

    private static PlanLineKey Key(string item) => new(Friday, item, "1", "v", "Vessel");

    private void Decide(string item, long quantity, string? reason = null) => Assert.Null(List.Decide(new(Key(item), quantity, reason, null), null, "planner").Refusal);

    private long Boss(long? limit = 5_000_000, string email = "boss@example.com") =>
        new Approvers(Planners).Save("test", email, "Bo", "Supply Director", 0, flights: limit == null, ordersLimit: limit).Id;

    private string? Answer(string state, long approver, string? note, params (string Item, long Quantity)[] orders) =>
        Large.RecordAll(new(Friday, [.. orders.Select(o => new AskedOrder(Key(o.Item), o.Quantity))], state, approver, Today, note), "planner");

    private string[] Sent() => [.. Buyers.Open(Friday)!.Value.Lines.Select(l => $"{l.ITEMNUM} {l.Quantity}")];

    [Fact]
    public void Nobody_approves_what_they_ordered_themselves()
    {
        Plan(("a", 11, "Replenish"));
        Assert.Null(List.Decide(new(Key("a"), 11, null, null), null, "Boss@example.com").Refusal);
        long boss = Boss(), other = Boss(email: "other@example.com");
        Assert.Contains("placed the order for a", Answer(Approval.Approved, boss, "yes", ("a", 11)));
        Assert.Null(Answer(Approval.Declined, boss, "no", ("a", 11))); // to change one's mind is another thing
        Assert.Null(Answer(Approval.Approved, other, "yes", ("a", 11)));
        Assert.Equal(["a 11"], Sent());
    }

    [Fact]
    public void Only_replenishment_above_the_amount_needs_one()
    {
        Plan(("a", 11, "Replenish"), ("b", 10, "Replenish"), ("e", 50, "Replenish"));
        foreach (var (item, quantity) in new[] { ("a", 11L), ("b", 10), ("e", 50) }) Decide(item, quantity);

        LargeOrder a = Assert.Single(Large.Of(Friday)!); // b is a million, not above it
        Assert.Equal(("a", 11, 1_100_000, Approval.Open), (a.Line.ITEMNUM, a.Quantity, a.Amount, a.State));
        Assert.Equal(["b 10", "e 50"], Sent());
        Assert.Equal("a", Assert.Single(Buyers.Open(Friday)!.Value.Held.Unapproved).Line.ITEMNUM);

        // What is decided counts, not what was recommended; and the amount is the file's to say.
        Decide("a", 9, ReasonCodes.Budget);
        Assert.Empty(Large.Of(Friday)!);
        Large.Set(500_000, "planner");
        Assert.Equal(["b", "a"], Large.Of(Friday)!.Select(o => o.Line.ITEMNUM));
        Assert.Throws<ArgumentException>(() => Large.Set(-1, "planner"));
    }

    [Fact]
    public void One_piece_a_customer_waits_for_does_not_let_the_others_through()
    {
        // 32 owed beyond the stock, 2 on order: 30 wait for this order, whatever its reason is called.
        Plan(-32, ("a", 30, "On-Demand"), ("b", 40, "Replenish & On-Demand"), ("c", 41, "Replenish & On-Demand"), ("d", 500, "On-Demand"));
        foreach (var (item, quantity) in new[] { ("a", 30L), ("b", 40), ("c", 41), ("d", 500) }) Decide(item, quantity);
        Assert.Equal(["a 30", "b 40"], Sent()); // ten beyond are a million, not above it
        Assert.Equal([("d", 30, 47_000_000), ("c", 30, 1_100_000)], Large.Of(Friday)!.Select(o => (o.Line.ITEMNUM, o.Waited, o.Amount)));

        // Cut to what customers wait for, it goes at once.
        Decide("d", 30, ReasonCodes.Budget);
        Assert.Equal(["a 30", "b 40", "d 30"], Sent());

        // Approved, and then fewer wait: more of it is replenishment than was approved.
        Assert.Null(Answer(Approval.Approved, Boss(), "ok", ("c", 41)));
        Assert.Contains("c 41", Sent());
        Plan(-12, ("c", 41, "Replenish & On-Demand"));
        Decide("c", 41);
        Assert.Equal((10, 3_100_000, true), Large.Of(Friday)!.Select(o => (o.Waited, o.Amount, o.Earlier)).Single());
    }

    [Fact]
    public void What_is_owed_counts_once_and_not_where_it_is_on_order_already()
    {
        static PlannedOrder Line(string mode, string plan, long quantity, int days, long available, long onOrder) => new(Key("a") with { TransportMode = mode }, plan, quantity, Friday.AddDays(days), available, onOrder);
        static long[] Waited(params PlannedOrder[] lines) { Dictionary<PlanLineKey, long> w = OrderApprovals.Waited(lines); return [.. lines.Select(l => w[l.Line])]; }
        Assert.Equal([0], Waited(Line("Vessel", "Sea", 50, 60, 5, 0)));
        Assert.Equal([20], Waited(Line("Vessel", "Sea", 50, 60, -20, 0)));
        Assert.Equal([0], Waited(Line("Vessel", "Sea", 50, 60, -20, 30))); // they get those on order
        Assert.Equal([20], Waited(Line("Courier", SmartMrp.Bridge, 20, 9, -20, 30))); // flown to be there before them
        Assert.Equal([12, 20], Waited(Line("Vessel", "Sea", 50, 60, -20, 0), Line("Courier", SmartMrp.Bridge, 8, 9, -20, 0))); // the flight brings 8 of the 20
    }

    [Fact]
    public void An_approval_sends_it_to_the_buyers_and_covers_as_much_and_no_more()
    {
        Plan(("a", 20, "Replenish"));
        Decide("a", 20);
        long boss = Boss();
        Assert.Null(Answer(Approval.Asked, boss, null, ("a", 20)));
        Assert.Equal((Approval.Asked, 0), (Large.Of(Friday)!.Single().State, Sent().Length));
        Assert.Null(Answer(Approval.Approved, boss, "Re: fine", ("a", 20)));
        Assert.Equal($"Bo, Supply Director, {Today:yyyy-MM-dd}", Assert.Single(Buyers.Open(Friday)!.Value.Lines).ApprovedBy);

        // The plan published again and decided as before: not asked again. Less is covered; more is not.
        Plan(("a", 20, "Replenish"), ("b", 1, "Replenish"));
        Decide("a", 20);
        Assert.Equal(["a 20"], Sent());
        Decide("a", 15, ReasonCodes.Budget);
        Assert.Equal(["a 15"], Sent());
        Decide("a", 25, ReasonCodes.KnownDemand);
        Assert.Equal((Approval.Open, true), (Large.Of(Friday)!.Single().State, Large.Of(Friday)!.Single().Earlier));
        Assert.Empty(Sent());

        Assert.Null(Answer(Approval.Declined, boss, null, ("a", 25)));
        Assert.Equal(Approval.Declined, Large.Of(Friday)!.Single().State);
        Assert.Empty(Sent());
    }

    [Fact]
    public void What_the_buyers_have_is_not_asked_for_again_and_can_always_be_cancelled()
    {
        Plan(("a", 20, "Replenish"));
        Decide("a", 20);
        Answer(Approval.Approved, Boss(), "Re: fine", ("a", 20));
        Buyers.Export(Friday, Path.Combine(_root, "1.csv"), (rows, path) => rows.WriteCsv(path), "planner");
        Assert.Empty(Large.Of(Friday)!);
        Decide("a", 12, ReasonCodes.Budget);
        Assert.Equal((BuyerOrders.Change, 12L), (Buyers.Open(Friday)!.Value.Lines.Single().Action, Buyers.Open(Friday)!.Value.Lines.Single().Quantity));
        Decide("a", 0, ReasonCodes.Budget);
        Assert.Equal(BuyerOrders.Cancel, Buyers.Open(Friday)!.Value.Lines.Single().Action);
    }

    [Fact]
    public void Nobody_approves_who_may_not_or_above_their_limit_on_all_they_approve_at_once()
    {
        Plan(("a", 20, "Replenish"), ("b", 20, "Replenish"));
        Decide("a", 20);
        Decide("b", 20);
        long boss = Boss(3_000_000), flights = Boss(null, "flights@example.com");
        Assert.Contains("order authority", Answer(Approval.Approved, flights, "ok", ("a", 20)));
        Assert.Contains("order authority", Answer(Approval.Approved, 1, "ok", ("a", 20))); // the first one approves flights
        Assert.Contains("up to 3,000,000 yen. The request totals 4,000,000", Answer(Approval.Approved, boss, "ok", ("a", 20), ("b", 20)));
        Assert.Contains("the approver's comment", Answer(Approval.Approved, boss, " ", ("a", 20)));
        Assert.Contains("now has a quantity of 20 instead of 19", Answer(Approval.Approved, boss, "ok", ("a", 19)));
        Assert.Contains("duplicate", Answer(Approval.Approved, boss, "ok", ("a", 20), ("a", 20)));
        Assert.Contains("no longer requires approval", Answer(Approval.Approved, boss, "ok", ("a", 20), ("c", 20)));
        Assert.All(Large.Of(Friday)!, o => Assert.Equal(Approval.Open, o.State)); // all or none

        Assert.Null(Answer(Approval.Approved, boss, "ok", ("a", 20)));
        Assert.Equal(["a 20"], Sent());
        // The file holds the limit itself.
        using SqliteConnection connection = new OverridesFile(Planners).Open();
        string copy(string limit, string together) => "INSERT INTO approval SELECT NULL, kind, plan_date, subject, state, approver_id, approver_name, approver_email, approver_title, answered_on, note, recorded_by, recorded_at, quantity, amount, "
            + $"{limit}, batch_id, {together} FROM approval";
        Assert.Contains("CHECK", Assert.Throws<SqliteException>(() => OverridesFile.Execute(connection, copy("approver_limit", "4000000"))).Message);
        Assert.Contains("up to that limit", Assert.Throws<SqliteException>(() => OverridesFile.Execute(connection, copy("9000000", "4000000"))).Message);
    }

    [Fact]
    public void A_release_recorded_before_the_orders_came_is_kept()
    {
        string old = Path.Combine(_root, "old.db");
        using (SqliteConnection connection = new($"Data Source={old};Pooling=False"))
        {
            connection.Open();
            foreach (string migration in OverridesFile.Migrations.Take(19)) OverridesFile.Execute(connection, migration);
            OverridesFile.Execute(connection, """
                PRAGMA user_version = 19;
                INSERT INTO approver (name, email, title, amount_limit, releases) VALUES ('Olive', 'o@example.com', 'Data Owner', 0, 1);
                INSERT INTO approval (kind, plan_date, subject, state, approver_id, approver_name, approver_email, approver_title, answered_on, note, recorded_by, recorded_at)
                VALUES ('release', '2025-07-18', 'LinesMissing 1/2', 'approved', 2, 'Olive', 'o@example.com', 'Data Owner', '2025-07-19', 'ok', 'planner', '2025-07-19 00:00:00.000');
                """);
        }
        ApprovalAnswer kept = Assert.Single(new ApprovalLog(old, ApprovalLog.Release).Of(Friday));
        Assert.Equal(("LinesMissing 1/2", "Olive", null), (kept.Subject, kept.ApproverName, kept.Quantity));
        Assert.Null(new Approvers(old).All().Single(a => a.Name == "Olive").OrdersLimit);
    }

    [Fact]
    public async Task The_approve_button_of_a_large_order_asks_for_it_there_and_then()
    {
        Plan(-52, ("a", 70, "Replenish & On-Demand"), ("b", 2, "On-Demand"), ("c", 50, "On-Demand")); // 50 of each are waited for
        Boss();
        IRenderedComponent<Orders> page = _page.Render<Orders>();
        page.WaitForElement("table");
        Assert.Equal(["Request approval", "Approve", "Approve"], new[] { "a", "b", "c" }.Select(i => page.Find($"[aria-label='Approve {i}']").TextContent));
        Assert.Contains("50 of 50 pieces cover backorders: no approval required", page.Find("[aria-label='Approve c']").GetAttribute("title"));

        page.Find("[aria-label='Approve b']").Click();
        page.WaitForAssertion(() => Assert.Equal(["b 2"], Sent()));
        Assert.Empty(page.FindAll("textarea")); // nothing to ask

        // The decision is in the file before the page is done with it: until then its buttons take no click.
        page.WaitForState(() => !page.Find("[aria-label='Approve a']").HasAttribute("disabled"));
        await page.InvokeAsync(() => page.Find("[aria-label='Approve a']").Click());
        Assert.Contains("70 from vendor v by vessel, 50 for backorders and 20 for replenishment, 2,000,000 yen for these at standard cost.", page.WaitForElement("textarea").GetAttribute("value"));
        Assert.Equal(["b 2"], Sent());
        page.FindAll("button").Single(b => b.TextContent == "Mark as requested").Click();
        page.WaitForAssertion(() => Assert.Contains("a: approval requested", page.Markup));

        // Later: the line among the decided ones, its answer recorded where it was asked for.
        page.Find("[aria-label=Close]").Click();
        page.FindAll("[aria-label=State] button")[0].Click();
        page.WaitForAssertion(() => Assert.Equal("Record response", page.Find("[aria-label='Approval status of a']").TextContent));
        page.Find("[aria-label='Approval status of a']").Click();
        page.WaitForElement(".letter");
        page.Find(".detail input[type=text]").Input("Re: yes");
        page.FindAll("button").Single(b => b.TextContent == "Approve order").Click();
        page.WaitForAssertion(() => Assert.Equal(["a 70", "b 2"], Sent()));
        page.WaitForAssertion(() => Assert.Empty(page.FindAll("[aria-label='Approval status of a']")));
    }

    [Fact]
    public void The_orders_page_points_to_the_large_ones_and_theirs_asks_for_them_together()
    {
        Plan(("a", 20, "Replenish"), ("b", 12, "Replenish"));
        Decide("a", 20);
        Decide("b", 12);
        Boss();
        IRenderedComponent<Orders> orders = _page.Render<Orders>();
        orders.WaitForElement("table");
        Assert.Contains("2 orders are pending approval, ¥3.2 M of replenishment", orders.Markup);

        IRenderedComponent<PlanLarge> page = _page.Render<PlanLarge>();
        page.WaitForElement("[aria-label='Select all']").Change(true);
        string letter = page.WaitForElement("textarea").GetAttribute("value")!;
        Assert.Contains("Dear Bo,", letter);
        Assert.Contains("Their replenishment values each exceed 1,000,000 yen", letter);
        Assert.Contains("- a PUMP a, warehouse 1: 20 from vendor v by vessel, 2,000,000 yen at standard cost.\n  Available 4, on order 2; 12 forecast demand over the lead time of 60 days, safety stock 3.", letter);
        Assert.Contains("Total: 3,200,000 yen.", letter);
        page.Find("input[type=text]").Input("Re: both");
        page.FindAll("button").Single(b => b.TextContent == "Approve all 2 orders").Click();
        page.WaitForAssertion(() => Assert.Equal(2, page.FindAll(".state.approved").Count));
        Assert.Equal(["a 20", "b 12"], Sent());
        orders.WaitForAssertion(() => Assert.DoesNotContain("for an approval", orders.Markup)); // it hears of it
    }
}
