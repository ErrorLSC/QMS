using Microsoft.Data.Sqlite;
using Polars.CSharp;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class LakeImportTests : IDisposable
{
    private readonly string _folder = Directory.CreateTempSubdirectory("qms-lake-import-").FullName;

    private string Source => Path.Combine(_folder, "source.db");
    private PlanLake Lake => new(Path.Combine(_folder, "lake"));

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    private void Given(string sql)
    {
        using var connection = new SqliteConnection($"Data Source={Source};Pooling=False");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private static object?[][] Rows(DataFrame frame) =>
        [.. Enumerable.Range(0, (int)frame.Height).Select(r => frame.Columns.Select(c => frame[c][r]).ToArray())];

    [Fact]
    public void Raw_tables_keep_their_values_and_types_and_every_cell_is_compared()
    {
        Given("""
            CREATE TABLE IWI (ITEMNUM TEXT PRIMARY KEY, NetRequirement INTEGER, CalcDate TEXT, CV REAL, Note TEXT, N INTEGER NOT NULL DEFAULT 1);
            INSERT INTO IWI VALUES
                ('0017', 3, NULL, NULL, NULL, 9007199254740993),
                ('c', NULL, '2024-02-29', 0.1, '1234-05-00', 0),
                ('ｽﾃｨ', -5, '2025-07-18', 9e999, ' x ', 0);
            CREATE TABLE CHANGELOG_IIM (ITEMNUM TEXT, CHANGE_DATE DATE NOT NULL);
            INSERT INTO CHANGELOG_IIM VALUES ('a', '2024-02-29');
            """);

        IReadOnlyList<LakeImported> done = LakeImport.Run(Source, Lake);

        Assert.Equal([new("CHANGELOG_IIM", 1, 2, LakeImport.Imported, 1), new("IWI", 3, 6, LakeImport.Imported, 3)], done);
        using DataFrame iwi = new LakeWarehouse(Lake).Read("IWI");
        Assert.Equal(
            [
                ["0017", 3L, null, null, null, 9007199254740993L],
                ["c", null, new DateOnly(2024, 2, 29), 0.1, "1234-05-00", 0L],
                ["ｽﾃｨ", -5L, new DateOnly(2025, 7, 18), double.PositiveInfinity, " x ", 0L],
            ],
            Rows(iwi));
        using DataFrame log = new LakeWarehouse(Lake).Read("CHANGELOG_IIM", "CHANGE_DATE");
        Assert.Equal([[new DateTime(2024, 2, 29)]], Rows(log));
    }

    [Fact]
    public void An_import_replaces_raw_tables_and_leaves_the_chains_own_to_the_chain()
    {
        Given($"""
            CREATE TABLE IWI (ITEMNUM TEXT, WLEAD INTEGER);
            INSERT INTO IWI VALUES ('a', 10);
            CREATE TABLE {ForecastTable.Name} (ITEMNUM TEXT NOT NULL, Warehouse TEXT NOT NULL, Forecast_monthly REAL);
            INSERT INTO {ForecastTable.Name} VALUES ('a', '1', 2.5);
            """);
        Assert.Contains(new LakeImported(ForecastTable.Name, 1, 3, LakeImport.Seeded, 1), LakeImport.Run(Source, Lake));
        Given($"INSERT INTO IWI VALUES ('b', 20); INSERT INTO {ForecastTable.Name} VALUES ('b', '1', 9)");

        IReadOnlyList<LakeImported> again = LakeImport.Run(Source, Lake);

        Assert.Equal([new(ForecastTable.Name, 0, 3, LakeImport.Kept), new("IWI", 2, 2, LakeImport.Imported, 2)], again);
        using (DataFrame iwi = new LakeWarehouse(Lake).Read("IWI")) Assert.Equal(2, iwi.Height);
        // The seeded forecast is the chain's: the source's new row does not reach it.
        using (DataFrame forecast = Lake.ReadDay(ForecastTable.Name, PlanLake.SeedDay, PlanLake.Main)) Assert.Equal(1, forecast.Height);
        Assert.Equal(2, Iceberg.Snapshots(Lake.Location("IWI")).Height);
        Assert.DoesNotContain(LakeImport.Branch, Iceberg.Detail(Lake.Location("IWI")).Branches);
    }

    [Fact]
    public void A_table_imported_empty_is_imported_again_with_its_rows()
    {
        Given("CREATE TABLE IWI (ITEMNUM TEXT, WLEAD INTEGER)");
        LakeImport.Run(Source, Lake);
        Given("INSERT INTO IWI VALUES ('a', 10)");

        Assert.Equal([new("IWI", 1, 2, LakeImport.Imported, 1)], LakeImport.Run(Source, Lake));
        using DataFrame iwi = new LakeWarehouse(Lake).Read("IWI");
        Assert.Equal(1, iwi.Height);
    }

    [Fact]
    public void An_import_that_fails_leaves_the_tables_as_they_were()
    {
        Given("CREATE TABLE IWI (ITEMNUM TEXT, WLEAD INTEGER); INSERT INTO IWI VALUES ('a', 10); CREATE TABLE T (N INTEGER); INSERT INTO T VALUES (1)");
        LakeImport.Run(Source, Lake);
        Given("INSERT INTO IWI VALUES ('b', 20); INSERT INTO T VALUES ('abc')");

        Assert.Contains("T.N", Assert.ThrowsAny<Exception>(() => LakeImport.Run(Source, Lake)).ToString());

        using (DataFrame iwi = new LakeWarehouse(Lake).Read("IWI")) Assert.Equal(1, iwi.Height);
        Assert.DoesNotContain(LakeImport.Branch, Iceberg.Detail(Lake.Location("IWI")).Branches);
    }

    [WarehouseFact]
    public void The_warehouse_is_imported_into_the_lake_whole()
    {
        IReadOnlyList<LakeImported> done = LakeImport.Run(WarehouseFactAttribute.Database, Lake);

        Assert.Equal(34, done.Count);
        Assert.Equal(28873, done.Single(t => t.Name == "DEMANDHISTORY").Rows);
        Assert.Equal(PlanTables.All.Count(t => done.Any(d => d.Name == t.Name)) + PlanTables.Logs.Count, done.Count(d => d.Done == LakeImport.Seeded));
    }
}
