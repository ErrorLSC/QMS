using Polars.CSharp;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Planning;
using static Polars.CSharp.Polars;

namespace QMS.Core.Storage;

/// <summary>A change a migration made to a table of the lake.</summary>
public sealed record LakeMigrated(string Table, string Done);

/// <summary>
/// Brings a lake written by an earlier QMS to the tables of this one, in place where Iceberg allows: columns are added,
/// filled and dropped by the table's own commits, on every branch. Each migration looks at the lake before it changes
/// anything, so running them again does nothing.
/// </summary>
public static class LakeMigration
{
    /// <summary>The table INVENTORY_PLAN replaced: weekly, keyed by an ISO week's text (2025-29W).</summary>
    public const string VirtualStock = "VIRTUAL_STOCK_TRANSACTION";

    /// <summary>The column of PO_ETA_RECOMMENDATION that the plan's calendar replaced.</summary>
    public const string EtaWeek = "ETA_Week";

    /// <summary>The migrations this QMS knows, in order, and what they did.</summary>
    public static IReadOnlyList<LakeMigrated> Run(PlanLake lake) =>
        [.. DropEtaWeek(lake), .. InventoryPlanFromVirtualStock(lake), .. CalendarWeeksAndMonths(lake), .. LeadTimeSources(lake), .. ConsolidationOrderWeek(lake), .. OpenCargoVolume(lake), .. LaneRules(lake), .. TransferTrucks(lake), .. ForecastStatistic(lake), .. RenamedColumns(lake), .. ContainerMixes(lake), .. ChainDates(lake), .. SafetyFloors(lake)];

    /// <summary>
    /// Columns that have another name since, by table. A rename writes no snapshot, so what was decided on a plan stays
    /// decided; but a tag is read in the columns of its day, so <see cref="PlanLake"/> gives a plan published before, and a
    /// lake not migrated yet, the names of now (<see cref="Named"/>).
    /// </summary>
    private static readonly Dictionary<string, (string Old, string New)[]> Renamed = new()
    {
        // A 20GP was a box here; boxes are what stands on the shelves.
        [Consolidation.Name] = [("WeekBoxes", nameof(ConsolidationLine.WeekContainers))],
        [Consolidation.OpenName] = [("WeekBoxes", nameof(OpenCargoLine.WeekContainers))],
        [ProposedOrders.Name] = [("SailingBoxes", nameof(ProposedOrder.SailingContainers)), ("BoxFromKg", nameof(ProposedOrder.ContainerFromKg))],
        [Loading.Lanes] = [("BoxPrice", nameof(LaneRow.ContainerPrice)), ("BoxKg", nameof(LaneRow.ContainerKg)), ("BoxLitres", nameof(LaneRow.ContainerLitres))],
    };

    /// <summary>The table's rows as read, its columns by their names of now. Takes <paramref name="rows"/> over.</summary>
    internal static DataFrame Named(string table, DataFrame rows)
    {
        if (!Renamed.TryGetValue(table, out (string Old, string New)[]? names)) return rows;
        string[] columns = [.. rows.Columns];
        (string, string)[] old = [.. names.Where(n => columns.Contains(n.Old))];
        if (old.Length == 0) return rows;
        using (rows) return rows.Rename(old);
    }

    private static IEnumerable<LakeMigrated> RenamedColumns(PlanLake lake)
    {
        foreach (var (table, names) in Renamed)
        {
            if (!lake.Has(table)) continue;
            string[] columns = Columns(lake, table);
            (string Old, string New)[] old = [.. names.Where(n => columns.Contains(n.Old))];
            if (old.Length == 0) continue;
            Iceberg.AlterTable(lake.Location(table), [.. old.Select(n => IcebergChange.RenameColumn(n.Old, n.New))]);
            yield return new(table, "renamed " + string.Join(", ", old.Select(n => $"{n.Old} to {n.New}")));
        }
    }

    /// <summary>ITEM_FORECAST with the statistical forecast beside what the planners adjusted, and why, last; the days kept before have none.</summary>
    private static IEnumerable<LakeMigrated> ForecastStatistic(PlanLake lake)
    {
        if (!lake.Has(ForecastTable.Name) || Columns(lake, ForecastTable.Name).Contains(nameof(ItemForecast.AdjustedWhy))) yield break;
        Iceberg.AddColumns(lake.Location(ForecastTable.Name),
        [
            new(nameof(ItemForecast.Statistic_monthly), DataType.Float64), new(nameof(ItemForecast.StatisticSeriesJSON), DataType.String), new(nameof(ItemForecast.AdjustedWhy), DataType.String),
        ]);
        yield return new(ForecastTable.Name, "added the statistical forecast beside an adjusted one, and why (empty for the days kept before)");
    }

    /// <summary>PLANNED_TRANSFERS with the trucks by their size and what each line goes by, last; the days kept before have none.</summary>
    private static IEnumerable<LakeMigrated> TransferTrucks(PlanLake lake)
    {
        if (!lake.Has(Network.Transfers.Name) || Columns(lake, Network.Transfers.Name).Contains(nameof(Network.PlannedTransfer.Carrier))) yield break;
        Iceberg.AddColumns(lake.Location(Network.Transfers.Name),
        [
            new(nameof(Network.PlannedTransfer.Carrier), DataType.String), new(nameof(Network.PlannedTransfer.LengthM), DataType.Float64), new(nameof(Network.PlannedTransfer.Trucks), DataType.String),
            new(nameof(Network.PlannedTransfer.TrucksKg), DataType.Float64), new(nameof(Network.PlannedTransfer.TrucksLitres), DataType.Float64),
        ]);
        yield return new(Network.Transfers.Name, "added the trucks by size and each line's carrier (empty for the days kept before)");
    }

    /// <summary>
    /// CONSOLIDATION_ORDERS with OrderWeek, last: a line was ordered the week it shipped then, the vendor's days to have it
    /// ready not counted.
    /// </summary>
    private static IEnumerable<LakeMigrated> ConsolidationOrderWeek(PlanLake lake)
    {
        const string orderWeek = nameof(ConsolidationLine.OrderWeek);
        if (!lake.Has(Consolidation.Name) || Columns(lake, Consolidation.Name).Contains(orderWeek)) yield break;
        Iceberg.AddColumns(lake.Location(Consolidation.Name), [new(orderWeek, DataType.Int64)]);
        UpdateBranches(lake, Consolidation.Name, new Dictionary<string, Expr> { [orderWeek] = Col(nameof(ConsolidationLine.ShipWeek)) });
        yield return new(Consolidation.Name, $"added {orderWeek} (the week shipped, for the days kept before)");
    }

    /// <summary>CONSOLIDATION_OPEN_PO with what its lines take up and the last week they sail in time, last; the rows kept before have neither.</summary>
    private static IEnumerable<LakeMigrated> OpenCargoVolume(PlanLake lake)
    {
        const string litres = nameof(OpenCargoLine.Litres), inTime = nameof(OpenCargoLine.InTimeWeek);
        if (!lake.Has(Consolidation.OpenName) || Columns(lake, Consolidation.OpenName).Contains(litres)) yield break;
        Iceberg.AddColumns(lake.Location(Consolidation.OpenName), [new(litres, DataType.Float64), new(inTime, DataType.Int64)]);
        yield return new(Consolidation.OpenName, $"added {litres} and {inTime} (empty for the days kept before)");
    }

    /// <summary>CONSOLIDATION_LANES with the rules its sailings were planned by, last; the days kept before have none.</summary>
    private static IEnumerable<LakeMigrated> LaneRules(PlanLake lake)
    {
        if (!lake.Has(Loading.Lanes) || Columns(lake, Loading.Lanes).Contains(nameof(LaneRow.Sailings))) yield break;
        Iceberg.AddColumns(lake.Location(Loading.Lanes),
        [
            new(nameof(LaneRow.StoragePerM3Week), DataType.Float64), new(nameof(LaneRow.CapitalPerYear), DataType.Float64), new(nameof(LaneRow.MaxEarlyWeeks), DataType.Int64),
            new(nameof(LaneRow.MaxWait), DataType.Int64), new(nameof(LaneRow.Sailings), DataType.Int64),
        ]);
        yield return new(Loading.Lanes, "added the holding, the weeks goods may wait and the sailings (empty for the days kept before)");
    }

    /// <summary>
    /// The container types of a sea lane and of each sailing, last: CONSOLIDATION_LANES with all the lane's types beside its
    /// cheapest, the orders, open PO lines and orders proposed with the sailing's containers by type. Empty for the days kept
    /// before, when a lane had one type.
    /// </summary>
    private static IEnumerable<LakeMigrated> ContainerMixes(PlanLake lake)
    {
        foreach (var (table, column) in new[]
        {
            (Loading.Lanes, nameof(LaneRow.ContainerTypes)), (Consolidation.Name, nameof(ConsolidationLine.WeekContainerMix)),
            (Consolidation.OpenName, nameof(OpenCargoLine.WeekContainerMix)), (ProposedOrders.Name, nameof(ProposedOrder.SailingContainerMix)),
        })
        {
            if (!lake.Has(table) || Columns(lake, table).Contains(column)) continue;
            Iceberg.AddColumns(lake.Location(table), [new(column, DataType.String)]);
            yield return new(table, $"added {column}, the containers by type (empty for the days kept before)");
        }
    }

    /// <summary>ITEM_SAFETY with the safety stock floor, where it comes from, and which of the two the final safety stock is, last; the days kept before have none.</summary>
    private static IEnumerable<LakeMigrated> SafetyFloors(PlanLake lake)
    {
        if (!lake.Has(SafetyTable.Name) || Columns(lake, SafetyTable.Name).Contains(nameof(ItemSafety.SafetySource))) yield break;
        Iceberg.AddColumns(lake.Location(SafetyTable.Name),
            [new(nameof(ItemSafety.FloorSafetyStock), DataType.Float64), new(nameof(ItemSafety.FloorSource), DataType.String), new(nameof(ItemSafety.SafetySource), DataType.String)]);
        yield return new(SafetyTable.Name, "added the safety stock floor, where it comes from, and the final safety stock's source (empty for the days kept before)");
    }

    /// <summary>PEGGING_CHAIN with when what a transfer brings arrives and how late, last; the days kept before have none.</summary>
    private static IEnumerable<LakeMigrated> ChainDates(PlanLake lake)
    {
        if (!lake.Has(PegChain.Name) || Columns(lake, PegChain.Name).Contains(nameof(PegLink.DaysLate))) yield break;
        Iceberg.AddColumns(lake.Location(PegChain.Name), [new(nameof(PegLink.Arrives), DataType.Date), new(nameof(PegLink.DaysLate), DataType.Int64)]);
        yield return new(PegChain.Name, "added when what a transfer brings arrives, and how late (empty for the days kept before)");
    }

    /// <summary>The column that says where a lead time came from, added (empty for the days before) where a table lacks it.</summary>
    public const string LeadTimeSource = "LeadTimeSource";

    /// <summary>
    /// SMART_MRP_ORDERS, PO_ETA_RECOMMENDATION and ITEM_SMART_LEADTIME with <see cref="LeadTimeSource"/>, last: where the
    /// days of each row came from (an override says which scenario, and why). The rows kept before have none.
    /// </summary>
    private static IEnumerable<LakeMigrated> LeadTimeSources(PlanLake lake)
    {
        foreach (string table in new[] { MrpTable.Name, EtaTable.Name, LeadTimeTables.Smart })
        {
            if (!lake.Has(table) || Columns(lake, table).Contains(LeadTimeSource)) continue;
            Iceberg.AddColumns(lake.Location(table), [new(LeadTimeSource, DataType.String)]);
            yield return new(table, $"added {LeadTimeSource} (empty for the days kept before)");
        }
    }

    /// <summary>
    /// PLAN_CALENDAR with each day's week and month, in place on each branch, its one Partial flag split into theirs. The
    /// days were kept by one granularity then (say week): its week (or month) is the day's bucket and takes the flag, the
    /// other's flag stays unknown, and the weeks of other granularities are Monday's. The granularity stays as kept, so
    /// that nothing is added up from them into another level.
    /// </summary>
    private static IEnumerable<LakeMigrated> CalendarWeeksAndMonths(PlanLake lake)
    {
        if (!lake.Has(PlanCalendar.Name)) yield break;
        string[] columns = Columns(lake, PlanCalendar.Name);
        if (!columns.Contains("Partial") || columns.Contains("WeekStart")) yield break;
        string location = lake.Location(PlanCalendar.Name);

        Iceberg.AddColumns(location,
        [
            new("WeekStart", DataType.Date, After: "Granularity"), new("WeekEnd", DataType.Date, After: "WeekStart"),
            new("WeekIncomplete", DataType.Boolean, After: "WeekEnd"), new("MonthStart", DataType.Date, After: "WeekIncomplete"),
            new("MonthEnd", DataType.Date, After: "MonthStart"), new("MonthIncomplete", DataType.Boolean, After: "MonthEnd"),
        ]);
        Expr week = Col("Granularity") == Lit(Buckets.Week), month = Col("Granularity") == Lit(Buckets.Month);
        Expr weekStart = When(week).Then(Col("BucketStart")).Otherwise(PlanCalendar.WeekStartOf(Col("Date"), DayOfWeek.Monday));
        Dictionary<string, Expr> set = new()
        {
            ["WeekStart"] = weekStart,
            ["WeekEnd"] = PlanCalendar.Plus(weekStart, 6),
            ["WeekIncomplete"] = When(week).Then(Col("Partial")).Otherwise(LitNull().Cast(DataType.Boolean)),
            ["MonthStart"] = Col("Date").Dt.MonthStart(),
            ["MonthEnd"] = Col("Date").Dt.MonthEnd(),
            ["MonthIncomplete"] = When(month).Then(Col("Partial")).Otherwise(LitNull().Cast(DataType.Boolean)),
        };
        UpdateBranches(lake, PlanCalendar.Name, set);
        Iceberg.DropColumns(location, ["Partial"]);
        yield return new(PlanCalendar.Name, "each day's week and month, in place; Partial split into WeekIncomplete and MonthIncomplete");
    }

    /// <summary>PO_ETA_RECOMMENDATION without ETA_Week: a bucket is found from ETA_Date by the plan's calendar.</summary>
    private static IEnumerable<LakeMigrated> DropEtaWeek(PlanLake lake)
    {
        if (!lake.Has(EtaTable.Name) || !Columns(lake, EtaTable.Name).Contains(EtaWeek)) yield break;
        Iceberg.DropColumns(lake.Location(EtaTable.Name), [EtaWeek]);
        yield return new(EtaTable.Name, $"dropped {EtaWeek}");
    }

    /// <summary>
    /// VIRTUAL_STOCK_TRANSACTION as INVENTORY_PLAN. In place first, on each branch: BucketStart and BucketEnd added and
    /// set from YearWeek (its ISO week's Monday and Sunday: weekly buckets as they were), YearWeek dropped. A table cannot
    /// be renamed in a lake of paths (its metadata knows its location), so the rows go to the new table then, each branch
    /// as it was and every day's tag on main, and the old one is deleted.
    /// </summary>
    private static IEnumerable<LakeMigrated> InventoryPlanFromVirtualStock(PlanLake lake)
    {
        if (!lake.Has(VirtualStock)) yield break;
        if (lake.Has(InventoryPlan.Name))
            throw new InvalidOperationException($"The lake has both {VirtualStock} and {InventoryPlan.Name}: move one away and migrate again.");
        string old = lake.Location(VirtualStock);
        // Which branches hold rows of their own, before the updates below move main away from a draft that was the same.
        bool ownDraft = Branches(lake, VirtualStock).Contains(PlanLake.Draft);

        if (Columns(lake, VirtualStock).Contains("YearWeek"))
        {
            Iceberg.AddColumns(old, [new("BucketStart", DataType.Date, After: "YearWeek"), new("BucketEnd", DataType.Date, After: "BucketStart")]);
            Expr monday = (Col("YearWeek") + Lit("1")).Str.ToDate("%G-%VW%u", strict: true);
            Dictionary<string, Expr> set = new() { ["BucketStart"] = monday, ["BucketEnd"] = (monday.Cast(DataType.Int32) + Lit(6)).Cast(DataType.Date) };
            UpdateBranches(lake, VirtualStock, set);
            Iceberg.DropColumns(old, ["YearWeek"]);
            yield return new(VirtualStock, "YearWeek as BucketStart and BucketEnd, in place");
        }

        string location = lake.Location(InventoryPlan.Name);
        long? main = lake.SnapshotOf(VirtualStock, PlanLake.Main);
        IcebergPartitionField[] byDay = [IcebergPartitionField.Identity(PlanLake.Day)];
        string[] columns;
        using (DataFrame shape = lake.Shape(VirtualStock))
        using (DataFrame dated = shape.WithColumns(Lit(PlanLake.SeedDay).Alias(PlanLake.Day)))
        using (PolarsSchema schema = dated.Schema)
        {
            columns = [.. dated.Columns];
            Iceberg.CreateTable(location, schema, byDay);
        }
        if (main != null)
        {
            using DataFrame read = DataFrame.ReadIceberg(old, reference: PlanLake.Main), rows = read.Select(columns);
            rows.WriteIceberg(location, IcebergSaveMode.Append);
            using DataFrame tags = Iceberg.Refs(old);
            for (int i = 0; i < tags.Height; i++)
                if (tags.GetValue<string>(i, "type") == "TAG" && tags.GetValue<string>(i, "name") is string tag)
                    Iceberg.ReplaceTag(location, tag, lake.SnapshotOf(InventoryPlan.Name, PlanLake.Main), orCreate: true);
        }
        if (ownDraft)
        {
            if (lake.SnapshotOf(InventoryPlan.Name, PlanLake.Main) is long published) Iceberg.ReplaceBranch(location, PlanLake.Draft, published, orCreate: true);
            else Iceberg.CreateBranch(location, PlanLake.Draft, ifNotExists: true);
            using DataFrame read = DataFrame.ReadIceberg(old, reference: PlanLake.Draft), rows = read.Select(columns);
            rows.WriteIceberg(location, IcebergSaveMode.Overwrite, branch: PlanLake.Draft);
        }
        Directory.Delete(old, recursive: true);
        yield return new(InventoryPlan.Name, $"made from {VirtualStock}, which is gone");
    }

    private static string[] Columns(PlanLake lake, string table)
    {
        using DataFrame shape = lake.Shape(table);
        return [.. shape.Columns];
    }

    /// <summary>
    /// Updates every row of each branch with rows of its own; a draft that was main's snapshot moves with main, so that
    /// main stays its ancestor (else the draft could not be published by fast-forward).
    /// </summary>
    private static void UpdateBranches(PlanLake lake, string table, IReadOnlyDictionary<string, Expr> set)
    {
        string location = lake.Location(table);
        long? main = lake.SnapshotOf(table, PlanLake.Main), draft = lake.SnapshotOf(table, PlanLake.Draft);
        foreach (string branch in Branches(lake, table).ToList()) Iceberg.Update(location, null, set, branch: branch);
        if (draft != null && draft == main && lake.SnapshotOf(table, PlanLake.Main) is long moved)
            Iceberg.ReplaceBranch(location, PlanLake.Draft, moved);
    }

    /// <summary>The branches of a table that hold rows of their own: main, and the draft where it differs.</summary>
    private static IEnumerable<string> Branches(PlanLake lake, string table)
    {
        long? main = lake.SnapshotOf(table, PlanLake.Main), draft = lake.SnapshotOf(table, PlanLake.Draft);
        if (main != null) yield return PlanLake.Main;
        if (draft != null && draft != main) yield return PlanLake.Draft;
    }
}
