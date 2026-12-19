using QMS.Core.Decisions;
using QMS.Core.Storage;
using QMS.Web.Components;

namespace QMS.Web;

/// <summary>The planners' pages: Blazor on the server, which reads the lake and writes the planners' file itself.</summary>
public sealed class Web
{
    public static void Main(string[] args)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder(args);
        string Setting(string key) => Path.Combine(builder.Environment.ContentRootPath, builder.Configuration[key]
            ?? throw new InvalidOperationException($"{key} is not set (appsettings.json, {key.Replace(":", "__")} or --{key})."));
        AddDesk(builder.Services, Setting("Qms:Lake"), Setting("Qms:Overrides"));
        builder.Services.AddRazorComponents().AddInteractiveServerComponents();

        WebApplication app = builder.Build();
        app.UseAntiforgery();
        app.MapStaticAssets();
        app.MapGet("/warehouse/moves.csv", (string warehouse, double kg, PlannerDesk desk) => kg > 0 && desk.BinWarehouses().Contains(warehouse)
            ? Results.File(System.Text.Encoding.UTF8.GetPreamble().Concat(System.Text.Encoding.UTF8.GetBytes(desk.MovesCsv(warehouse, kg))).ToArray(), "text/csv", $"moves-{warehouse}.csv") : Results.NotFound());
        app.MapRazorComponents<App>().AddInteractiveServerRenderMode();
        app.Run();
    }

    /// <summary>What the pages work with: one desk for everyone, so that a decision shows on every open page.</summary>
    public static void AddDesk(IServiceCollection services, string lake, string overrides)
    {
        services.AddSingleton(new PlanLake(lake));
        services.AddSingleton(_ => new DecisionStore(overrides));
        services.AddSingleton(_ => new CauseLabels(overrides));
        services.AddSingleton<Worklist>();
        services.AddSingleton(s => new BuyerOrders(s.GetRequiredService<Worklist>(), overrides));
        services.AddSingleton(_ => new LoadingAgreements(overrides));
        services.AddSingleton(_ => new InactiveItems(overrides));
        services.AddSingleton<FlightApprovals>();
        services.AddSingleton<PlannerDesk>();
    }
}
