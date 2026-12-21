using System.Globalization;
using Microsoft.Data.Sqlite;
using QMS.Core.Scenarios;

namespace QMS.Core.Decisions;

/// <summary>
/// The planners' SQLite file (overrides.db): their decisions (<see cref="DecisionStore"/>), what of them was sent to the buyers (<see cref="BuyerOrders"/>) and their what-if scenarios
/// (<see cref="ScenarioStore"/>). The schema grows by migrations numbered by <c>PRAGMA user_version</c>, one for the whole
/// file; the file is in WAL mode and writers wait for each other.
/// </summary>
public sealed class OverridesFile
{
    /// <summary>The schema, one migration a version: never edit one that has shipped, add the next.</summary>
    public static readonly IReadOnlyList<string> Migrations = [DecisionStore.Schema, ScenarioStore.Schema, DecisionStore.ReasonSchema, CauseLabels.Schema, QMS.Core.Route.RoutePriorities.Schema,
        Scenarios.ScenarioStore.PublishSchema, Scenarios.ChangeRequests.Schema,
        Scenarios.ProductionOverrides.Schema, Scenarios.ProductionOverrides.PrioritySchema,
        BuyerOrders.Schema, DecisionStore.DueOnlySchema, FlightApprovals.Schema,
        FlightApprovals.BatchSchema, InactiveItems.Schema, LoadingAgreements.Schema,
        BinCodes.Schema, BinMeasures.Schema, Approvers.Schema, ApprovalLog.Schema,
        OrderApprovals.Schema, ApprovalLog.OrderSchema, Scenarios.ProductionOverrides.PrepareSchema,
        Scenarios.InputReasons.Schema, Scenarios.InputReasons.MoreSchema,
        Scenarios.ScenarioStore.ForecastSchema, ManualOrders.Schema, Scenarios.ScenarioStore.BasisSchema,
        Accounts.AccountStore.Schema, Approvers.EventSchema,
        Scenarios.InputReasons.EventSchema, Scenarios.InputReasons.WordingSchema,
        Runs.LakeJobs.Schema, ChangeLog.Schema,
        Runs.BacktestStore.Schema, Runs.ImportLog.Schema,
        Runs.DataLimitStore.Schema, Freight.FreightTariffs.Schema, Freight.FreightTariffs.ValiditySchema,
        CauseLabels.LeadTooLongSchema, Scenarios.ProductionOverrides.FloorSchema, Runs.SafetyCalibrations.Schema, Scenarios.ProductionOverrides.ServiceSchema, CustomerTypeRanks.Schema,
        Shipments.ShipmentStore.Schema, Freight.FreightTariffs.NodeSchema,
        Shipments.ShipmentStore.ChargeableSchema,
        Shipments.ShipmentStore.ContainerSchema, Freight.FreightTariffs.TransitSchema];

    /// <summary>The schema version this code writes.</summary>
    public static int Version => Migrations.Count;

    private readonly string _connection;

    public string Path { get; }

    /// <summary>Opens the file, made if it is not there, and brings its schema up to <see cref="Version"/>.</summary>
    /// <exception cref="InvalidOperationException">The file was written by a newer QMS.</exception>
    public OverridesFile(string path)
    {
        Path = System.IO.Path.GetFullPath(path);
        _connection = new SqliteConnectionStringBuilder { DataSource = Path, Mode = SqliteOpenMode.ReadWriteCreate }.ToString();
        using SqliteConnection connection = Open();
        Execute(connection, "PRAGMA journal_mode = WAL");
        Migrate(connection);
    }

    public SqliteConnection Open()
    {
        SqliteConnection connection = new(_connection);
        connection.Open();
        // Writers wait for each other rather than fail at once.
        Execute(connection, "PRAGMA busy_timeout = 5000; PRAGMA foreign_keys = ON");
        return connection;
    }

    public static void Execute(SqliteConnection connection, string sql, SqliteTransaction? transaction = null)
    {
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = sql;
        command.Transaction = transaction;
        command.ExecuteNonQuery();
    }

    private static int UserVersion(SqliteConnection connection, SqliteTransaction? transaction = null)
    {
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "PRAGMA user_version";
        command.Transaction = transaction;
        return Convert.ToInt32(command.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    private static void Migrate(SqliteConnection connection)
    {
        if (UserVersion(connection) == Version) return;
        // Immediate: a second process migrating at the same time waits, then finds the work done.
        using SqliteTransaction transaction = connection.BeginTransaction(deferred: false);
        int found = UserVersion(connection, transaction);
        if (found > Version)
            throw new InvalidOperationException($"The planners' file {connection.DataSource} is of schema {found}, newer than this QMS's {Version}.");
        for (int next = found; next < Version; next++)
        {
            Execute(connection, Migrations[next], transaction);
            Execute(connection, $"PRAGMA user_version = {next + 1}", transaction);
        }
        transaction.Commit();
    }
}
