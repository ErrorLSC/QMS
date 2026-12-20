using System.Net;
using System.Net.Http.Json;
using Bunit;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Fcl;
using QMS.Core.Runs;
using QMS.Core.Storage;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>What each parameter is by a settings file, and how it is said.</summary>
public sealed class PlanParametersTests
{
    private static string Said(string name, QmsConfig file) => PlanParameters.Find(name) is ParameterInfo p ? PlanParameters.Say(p, p.Of(file)) : throw new ArgumentException(name);

    [Fact]
    public void Each_is_explained_taken_by_a_step_and_readable_set_or_not()
    {
        string[] steps = [.. Chain.Names, "consolidate"];
        QmsConfig sample = QmsConfig.Load(Path.Combine(PrivateNamesTests.Root, "qms.sample.toml"));
        Assert.Equal(PlanParameters.All.Count, PlanParameters.All.Select(p => p.Name).Distinct().Count());
        Assert.All(PlanParameters.All, p =>
        {
            Assert.NotEmpty(p.Steps);
            Assert.Empty(p.Steps.Except(steps));
            Assert.EndsWith(".", p.Meaning);
            Assert.NotEqual("", PlanParameters.Say(p, p.Of(QmsConfig.Empty)));
            Assert.NotEqual("", PlanParameters.Say(p, p.Of(sample)));
        });
    }

    [Fact]
    public void Every_key_of_the_settings_file_is_among_them_but_where_the_files_are()
    {
        List<string> keys = [];
        string section = "";
        foreach (string line in File.ReadLines(Path.Combine(PrivateNamesTests.Root, "qms.sample.toml")))
        {
            string l = line.TrimStart('#', ' ');
            if (line.StartsWith('[')) section = line.Trim('[', ']');
            else if (System.Text.RegularExpressions.Regex.Match(l, "^([a-z_0-9]+) = ") is { Success: true } m) keys.Add($"{section}.{m.Groups[1].Value}");
            if (section.EndsWith(".methods_by_type") || section == "network.trucks") keys.Add(section);
        }
        Assert.Contains("consolidation.container_price", keys);
        string[] places = ["warehouse.path", "lake.path", "lake.review", "overrides.path"];
        Assert.Empty(keys.Distinct().Where(k => !k.StartsWith("network.trucks.")).Except(places).Except(PlanParameters.All.Where(p => !p.Fixed).Select(p => p.Name)));
    }

    [Fact]
    public void Values_are_said_in_their_units()
    {
        QmsConfig file = QmsConfig.Parse("[consolidation]\ncontainer_price = 167048\n[safety]\nmin_service_level = 0.875\n[safety.methods_by_type]\n[forecast]\nhorizon_weeks = 30\n[mrp]\nuse_lots = true\n");
        Assert.Equal(("¥167,048", "87.5%", "30 weeks", "Yes"), (Said("consolidation.container_price", file), Said("safety.min_service_level", file), Said("forecast.horizon_weeks", file), Said("mrp.use_lots", file)));
        Assert.Equal(("Each type uses its own formula", "No limit", "Price of 7.5 t as LCL"), (Said("safety.methods_by_type", file), Said("cargo.max_air_kg", file), Said("consolidation.container_price", QmsConfig.Empty)));
        Assert.Equal(QmsConfig.Empty.Fleet, PlanParameters.Fleet(PlanParameters.Find("network.trucks")!.Of(QmsConfig.Empty)));
    }

    [Fact]
    public void A_container_is_cheaper_from_where_the_charges_meet()
    {
        Assert.Equal(10_000, ParameterDesk.BreakEven(new Lane(20_000, 15_000, 170_000))!.Value, 6);
        Assert.Null(ParameterDesk.BreakEven(new Lane(20_000, 1_000, 170_000))); // beyond its payload
        Assert.Equal(0, ParameterDesk.BreakEven(new Lane(200_000, 1_000, 170_000)));
    }
}

/// <summary>The parameters kept with a run, shown beside the settings of today.</summary>
public sealed class ParameterDeskTests(MockEnvironment mock) : IClassFixture<MockEnvironment>, IDisposable
{
    private static readonly DateOnly Day = QMS.Mock.MockSettings.Default.AsOf;

    private readonly BunitContext _page = new();

    private string Lake => Path.Combine(mock.Root, "lake");
    private string File_ => Path.Combine(mock.Root, "overrides.db");

    public void Dispose() => _page.Dispose();

    [Fact]
    public async Task The_plan_keeps_what_it_was_made_with_whatever_the_settings_say_since()
    {
        Assert.True(mock.ExitCode == 0, mock.Output);
        // The settings of the run, then others.
        string settings = Path.Combine(mock.Root, "later.toml"), text = File.ReadAllText(Path.Combine(mock.Root, "qms.toml"));
        Assert.Contains("container_price = 170000", text);
        File.WriteAllText(settings, text.Replace("container_price = 170000", "container_price = 250000"));
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        Someone.AtDesk(_page.Services, Lake, File_, settings, () => Someone.Viewer);
        ParameterDesk desk = _page.Services.GetRequiredService<ParameterDesk>();

        ParameterBook book = desk.Open();
        Assert.Equal((Day, true, null), (book.Day!.Value, book.Recorded, book.Refusal));
        ParameterRow price = Assert.Single(book.Rows, p => p.Changed);
        Assert.Equal(("consolidation.container_price", "¥170,000", "¥250,000"), (price.Name, price.Plan, price.Current));
        Assert.All(book.Rows, p => Assert.True(p.Plan != null && p.Differing == null, p.Name)); // the mock runs every step

        LoadingRules rules = desk.Loading();
        Assert.NotEmpty(rules.Sea);
        Assert.All(rules.Sea, c => Assert.Equal(170_000, c.Lane.ContainerPrice));
        Assert.NotEmpty(rules.Trucks);
        Assert.NotEmpty(rules.Lanes);

        // Everyone reads them, on the pages and by the API.
        IRenderedComponent<ParametersPage> page = _page.Render<ParametersPage>();
        page.WaitForAssertion(() => Assert.Contains("Next run: ¥250,000", page.Markup));
        Assert.Contains("1 setting has changed", page.Markup);
        page.Find("input[type=checkbox]").Change(true);
        page.WaitForAssertion(() => Assert.DoesNotContain("Outlier cap", page.Markup));
        Assert.Contains("Container price", page.Markup);
        IRenderedComponent<LoadingRulesPage> shown = _page.Render<LoadingRulesPage>();
        shown.WaitForAssertion(() => Assert.Equal(rules.Sea.Count, shown.FindAll("[aria-label='Sea freight'] tbody tr").Count));
        Assert.Contains("¥170,000", shown.Markup);
        using WebApplicationFactory<Program> api = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", Lake).UseSetting("Qms:Overrides", File_).UseSetting("Qms:Settings", settings));
        HttpClient viewer = api.Asking(File_, Role.Viewer);
        ParameterBook same = (await viewer.GetFromJsonAsync<ParameterBook>("/api/parameters"))!;
        Assert.Equal(book.Rows.Select(p => (p.Name, p.Plan)), same.Rows.Select(p => (p.Name, p.Plan)));
        Assert.Equal(HttpStatusCode.OK, (await viewer.GetAsync("/api/parameters/loading")).StatusCode);

        // A step run again by itself with others keeps its own; the rest stays; and main only once published.
        PlanLake lake = new(Lake);
        LakeStore store = new(lake, new LakeWarehouse(lake), Day);
        PlanParameters.Record(store, ["safety"], QmsConfig.Parse("[safety]\nscale = 1.5\n[cargo]\ngross_factor = 1.3\n"));
        Assert.Equal("1", Plan(desk.Open(), "safety.scale"));
        lake.Publish(PlanParameters.Name, Day);
        ParameterBook mixed = desk.Open();
        Assert.Equal("1.5", Plan(mixed, "safety.scale"));
        Assert.Contains("safety: 1.3", mixed.Rows.Single(p => p.Name == "cargo.gross_factor").Differing);
        Assert.Contains("mrp: 1.15", mixed.Rows.Single(p => p.Name == "cargo.gross_factor").Differing);
    }

    private static string? Plan(ParameterBook book, string name) => book.Rows.Single(p => p.Name == name).Plan;

    [Fact]
    public void A_plan_without_parameters_shows_the_settings_and_says_so()
    {
        string root = Directory.CreateTempSubdirectory("qms-parameters-").FullName;
        try
        {
            using BunitContext page = new();
            page.JSInterop.Mode = JSRuntimeMode.Loose;
            Someone.AtDesk(page.Services, Path.Combine(root, "lake"), Path.Combine(root, "overrides.db"), Path.Combine(root, "none.toml"));
            IRenderedComponent<ParametersPage> shown = page.Render<ParametersPage>();
            shown.WaitForAssertion(() => Assert.Contains("No plan has been published yet", shown.Markup));
            Assert.Contains("The current settings cannot be shown", shown.Markup);
        }
        finally { PageWaits.DeleteFolder(root); }
    }
}

/// <summary>A lake an earlier QMS planned, which kept no parameters: shown so, and the first run after it may be a scenario's.</summary>
public sealed class EarlierLakeTests(MockEnvironment mock) : IClassFixture<MockEnvironment>
{
    [Fact]
    public void A_scenario_is_run_and_published_where_no_parameters_were_kept_yet()
    {
        Assert.True(mock.ExitCode == 0, mock.Output);
        using BunitContext page = new();
        page.JSInterop.Mode = JSRuntimeMode.Loose;
        string lake = Path.Combine(mock.Root, "lake");
        Someone.AtDesk(page.Services, lake, Path.Combine(mock.Root, "overrides.db"), Path.Combine(mock.Root, "qms.toml"), () => Someone.Manager);
        Directory.Delete(new PlanLake(lake).Location(PlanParameters.Name), recursive: true);
        ParameterDesk parameters = page.Services.GetRequiredService<ParameterDesk>();
        Assert.False(parameters.Open().Recorded);
        IRenderedComponent<ParametersPage> before = page.Render<ParametersPage>();
        before.WaitForAssertion(() => Assert.Contains("before parameters were recorded", before.Markup));

        RunDesk runs = page.Services.GetRequiredService<RunDesk>();
        long id = page.Services.GetRequiredService<QMS.Core.Scenarios.ScenarioStore>().Create("first", null, "test").Id;
        (LakeJob? started, string? refusal) = runs.RunScenario(Someone.Manager, id);
        Assert.Null(refusal);
        Assert.True(SpinWait.SpinUntil(() => runs.Find(started!.Id) is { Running: false }, TimeSpan.FromMinutes(4)), "still running");
        Assert.True(runs.Find(started!.Id)!.Done, runs.Find(started.Id)!.Failure);
        Assert.False(parameters.Open().Recorded); // the scenario's own, not yet the plan's
        Assert.Null(runs.PublishScenario(Someone.Manager, id, 30).Refusal);
        Assert.True(parameters.Open().Recorded);
    }
}
