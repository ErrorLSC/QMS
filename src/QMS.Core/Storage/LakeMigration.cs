using Polars.CSharp;
using QMS.Core.Eta;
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
    public static IReadOnlyList<LakeMigrated> Run(PlanLake lake) => [.. DropEtaWeek(lake), .. InventoryPlanFromVirtualStock(lake)];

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
            foreach (string branch in Branches(lake, VirtualStock).ToList()) Iceberg.Update(old, null, set, branch: branch);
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

    /// <summary>The branches of a table that hold rows of their own: main, and the draft where it differs.</summary>
    private static IEnumerable<string> Branches(PlanLake lake, string table)
    {
        long? main = lake.SnapshotOf(table, PlanLake.Main), draft = lake.SnapshotOf(table, PlanLake.Draft);
        if (main != null) yield return PlanLake.Main;
        if (draft != null && draft != main) yield return PlanLake.Draft;
    }
}
