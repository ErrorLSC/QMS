using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Runs;
using QMS.Core.Storage;

namespace QMS.Tests;

/// <summary>The Demand Priority module's data: the ERP's order priority and customer type, and the planners' ranks of the types.</summary>
public sealed class DemandPriorityTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qms-priority-").FullName;

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_root, recursive: true);
    }

    private sealed record HistoryLine(string LORD, string LLINE, string Warehouse, string? HCUST, long IS_CHANGED, DateOnly? CHANGE_DATE, long? ORDER_PRIORITY);

    private sealed record PlainLine(string LORD, string LLINE, string Warehouse, string? HCUST, long IS_CHANGED, DateOnly? CHANGE_DATE);

    private sealed record TypedCustomer(string CustomerCode, string? IS_DEMAND, string? CustomerType);

    private sealed record PlainCustomer(string CustomerCode, string? IS_DEMAND);

    [Fact]
    public void An_order_lines_priorities_are_the_latest_versions_and_its_customers_type()
    {
        using DataFrame history = DataFrame.From<HistoryLine>([
            new("A", "1", "1", "c1", 0, null, null), new("A", "1", "1", "c1", 1, new(2025, 5, 2), 2), // changed: now priority 2
            new("B", "1", "1", "c2", 0, null, null), // no priority, a typed customer
            new("C", "1", "1", "c3", 0, null, null), // neither
            new("D", "1", "2", null, 0, null, 1)]);
        using DataFrame customers = DataFrame.From<TypedCustomer>([new("c1", "Y", "KEY"), new("c2", "Y", "DEALER"), new("c3", "Y", "")]);
        using RawTables raw = new(("DEMANDHISTORY_RAW", history), ("CUSTOMER_MASTER", customers));
        using Sources source = new(raw);

        IQueryable<OrderPriority> query = source.OrderPriorities();
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal([new("1", "A|1", 2, "KEY"), new("1", "B|1", null, "DEALER"), new("2", "D|1", 1, null)], query.ToList().OrderBy(o => o.Ref).ToList());
    }

    [Fact]
    public void Without_the_erps_fields_no_line_has_a_priority_and_one_field_alone_will_do()
    {
        // A store owns the frames it is given: each its own.
        static DataFrame Plain() => DataFrame.From<PlainLine>([new("A", "1", "1", "c1", 0, null)]);
        using (RawTables neither = new(("DEMANDHISTORY_RAW", Plain()), ("CUSTOMER_MASTER", DataFrame.From<PlainCustomer>([new("c1", "Y")]))))
        using (Sources source = new(neither))
            Assert.Empty(source.OrderPriorities().ToList());
        using RawTables types = new(("DEMANDHISTORY_RAW", Plain()), ("CUSTOMER_MASTER", DataFrame.From<TypedCustomer>([new("c1", "Y", "KEY")])));
        using Sources typedOnly = new(types);
        Assert.Equal([new OrderPriority("1", "A|1", null, "KEY")], typedOnly.OrderPriorities().ToList());
    }

    [Fact]
    public void The_planners_rank_customer_types_each_change_logged_and_the_settings_take_them()
    {
        string file = Path.Combine(_root, "overrides.db");
        CustomerTypeRanks ranks = new(file);
        ranks.Set("DEALER", 5, "standard terms", "manager@example.com");
        ranks.Set("KEY", 1, "contract", "manager@example.com");
        ranks.Set("KEY", 2, "contract revised", "boss@example.com");
        Assert.Contains("1 (served first) to 99", Assert.Throws<ArgumentException>(() => ranks.Set("KEY", 0, null, "boss@example.com")).Message);
        Assert.Equal(["KEY 2 boss@example.com", "DEALER 5 manager@example.com"], ranks.All().Select(k => $"{k.CustomerType} {k.Rank} {k.SetBy}"));

        QmsConfig settings = QmsConfig.Parse("[overrides]\npath = \"overrides.db\"\n[demand_priority]\nsequence = [\"customer\", \"commitment\"]\n", Path.Combine(_root, "qms.toml"));
        Assert.Equal([new("KEY", 2), new("DEALER", 5)], settings.NettingParams.Demand.CustomerRanks);
        Assert.Equal("KEY 2; DEALER 5", PlanParameters.Find("demand_priority.customer_ranks")!.Of(settings));
        Assert.Equal("customer, commitment", PlanParameters.Find("demand_priority.sequence")!.Of(settings));

        Assert.True(ranks.Remove("DEALER", "no longer a class", "boss@example.com"));
        Assert.False(ranks.Remove("DEALER", null, "boss@example.com"));
        Assert.Equal([new CustomerTypeRank("KEY", 2)], settings.NettingParams.Demand.CustomerRanks);
        Assert.Equal(["DEALER  no longer a class", "KEY 2 contract revised", "KEY 1 contract", "DEALER 5 standard terms"],
            ranks.Log().Select(k => $"{k!.CustomerType} {(k.Rank == 0 ? "" : k.Rank)} {k.Note}"));
    }
}
