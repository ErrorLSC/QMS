using System.Net;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Data.Sqlite;
using QMS.Core.Accounts;
using QMS.Web;

namespace QMS.Tests;

/// <summary>The site's doors, by requests as a browser makes them.</summary>
public sealed class SignInTests : IDisposable
{
    private const string Ada = "ada@example.org", Secret = "a long enough one";

    private readonly string _root = Directory.CreateTempSubdirectory("qms-doors-").FullName;

    private string File => Path.Combine(_root, "overrides.db");
    private AccountStore Accounts => new(File);

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        PageWaits.DeleteFolder(_root);
    }

    private WebApplicationFactory<Web.Web> Site(bool trial = false, string? overrides = null) => new WebApplicationFactory<Web.Web>().WithWebHostBuilder(b =>
        b.UseSetting("Qms:Lake", Path.Combine(_root, "lake")).UseSetting("Qms:Overrides", overrides ?? File).UseSetting("Qms:Trial", trial ? "true" : "false"));

    private static HttpClient Browser(WebApplicationFactory<Web.Web> site) => site.CreateClient(new() { AllowAutoRedirect = false });

    private static async Task<HttpResponseMessage> Post(HttpClient client, string page, string form, params (string Name, string Value)[] fields)
    {
        string shown = await client.GetStringAsync(page);
        string token = Regex.Match(shown, "name=\"__RequestVerificationToken\" value=\"([^\"]+)\"").Groups[1].Value;
        return await client.PostAsync(page, new FormUrlEncodedContent(
            [new("__RequestVerificationToken", token), new("_handler", form), .. fields.Select(f => new KeyValuePair<string, string>(f.Name, f.Value))]));
    }

    private static Task<HttpResponseMessage> SignIn(HttpClient client, string password = Secret, string page = "/sign-in") => Post(client, page, "sign-in", ("Email", Ada), ("Password", password));

    private void Account(Role role = Role.Admin, bool mustChange = false)
    {
        Accounts.Save(Ada, "Ada", role, "test");
        Accounts.SetPassword(Ada, Secret, mustChange, "test");
    }

    [Fact]
    public async Task Nothing_is_served_to_who_is_not_signed_in_but_the_door_and_its_styles()
    {
        using WebApplicationFactory<Web.Web> site = Site();
        HttpClient client = Browser(site);
        foreach (string page in new[] { "/", "/input", "/accounts", "/password", "/requests/export?format=csv", "/warehouse/bins/export?warehouse=1&format=csv" })
        {
            HttpResponseMessage answer = await client.GetAsync(page);
            Assert.Equal(HttpStatusCode.Redirect, answer.StatusCode);
            Assert.StartsWith("/sign-in?to=", answer.Headers.Location!.PathAndQuery);
        }
        HttpResponseMessage circuit = await client.PostAsync("/_blazor/negotiate?negotiateVersion=1", null);
        Assert.NotEqual(HttpStatusCode.OK, circuit.StatusCode);
        Assert.Contains(".door", await client.GetStringAsync("/app.css"));
        string door = await client.GetStringAsync("/sign-in");
        Assert.Contains("No accounts exist yet", door);
        Assert.DoesNotContain("Trial access", door);
    }

    [Fact]
    public async Task A_password_opens_the_pages_until_it_is_changed_the_account_retired_or_one_signs_out()
    {
        Account();
        using WebApplicationFactory<Web.Web> site = Site();
        HttpClient client = Browser(site), other = Browser(site);
        HttpResponseMessage wrong = await SignIn(client, "not the password");
        Assert.Contains("Incorrect email or password", await wrong.Content.ReadAsStringAsync());
        Assert.Equal(HttpStatusCode.Redirect, (await client.GetAsync("/")).StatusCode);

        HttpResponseMessage right = await SignIn(client, page: "/sign-in?to=%2Finput%3Fscenario%3D3");
        Assert.Equal("/input?scenario=3", right.Headers.Location!.IsAbsoluteUri ? right.Headers.Location.PathAndQuery : right.Headers.Location.ToString());
        string cookie = Assert.Single(right.Headers.GetValues("Set-Cookie"), c => c.StartsWith("qms-", StringComparison.Ordinal));
        Assert.Contains("httponly", cookie, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/")).StatusCode);

        // Another password ends the sign-in elsewhere, not here.
        await SignIn(other);
        Assert.Equal(HttpStatusCode.Redirect, (await Post(client, "/password", "password", ("Before", Secret), ("After", "another long one"), ("Again", "another long one"))).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/")).StatusCode);
        Assert.Equal(HttpStatusCode.Redirect, (await other.GetAsync("/")).StatusCode);

        // Out, and a forged way out is none.
        Assert.Equal(HttpStatusCode.BadRequest, (await client.PostAsync("/sign-out", new FormUrlEncodedContent([]))).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/")).StatusCode);

        await SignIn(other, "another long one");
        Accounts.Save("bo@example.org", "Bo", Role.Admin, "test");
        Accounts.Retire(Ada, "bo@example.org");
        Assert.Equal(HttpStatusCode.Redirect, (await client.GetAsync("/")).StatusCode);
        Assert.Equal(HttpStatusCode.Redirect, (await other.GetAsync("/")).StatusCode);
    }

    [Fact]
    public async Task A_password_given_by_someone_else_is_changed_before_anything_is_seen()
    {
        Account(mustChange: true);
        using WebApplicationFactory<Web.Web> site = Site();
        HttpClient client = Browser(site);
        await SignIn(client);
        foreach (string page in new[] { "/", "/requests/export?format=csv" })
            Assert.Equal("/password", (await client.GetAsync(page)).Headers.Location!.ToString());
        Assert.Contains("You are using a temporary password", await client.GetStringAsync("/password"));
        await Post(client, "/password", "password", ("Before", Secret), ("After", "another long one"), ("Again", "another long one"));
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/")).StatusCode);
    }

    [Fact]
    public async Task The_trial_is_open_only_where_the_environment_says_so_and_is_no_sign_in_to_another()
    {
        using WebApplicationFactory<Web.Web> test = Site(trial: true), production = Site(overrides: Path.Combine(_root, "production.db"));
        HttpClient client = Browser(test);
        HttpResponseMessage entered = await Post(client, "/sign-in", "trial", ("Trial", "Planner"));
        string cookie = entered.Headers.GetValues("Set-Cookie").Single(c => c.StartsWith("qms-", StringComparison.Ordinal)).Split(';')[0];
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/")).StatusCode);

        // The same machine, another port: the browser sends the cookie there too, and it may be renamed by hand.
        string name = Regex.Match((await Cookies(production)), "^(qms-[0-9a-f]+)").Value;
        Assert.NotEqual(name, cookie.Split('=')[0]);
        foreach (string sent in new[] { cookie, name + "=" + cookie.Split('=', 2)[1] })
        {
            HttpRequestMessage request = new(HttpMethod.Get, "/");
            request.Headers.Add("Cookie", sent);
            Assert.Equal(HttpStatusCode.Redirect, (await Browser(production).SendAsync(request)).StatusCode);
        }
        HttpClient forced = Browser(production);
        Assert.NotEqual(HttpStatusCode.Redirect, (await Post(forced, "/sign-in", "trial", ("Trial", "Admin"))).StatusCode);
        Assert.Equal(HttpStatusCode.Redirect, (await forced.GetAsync("/")).StatusCode);
    }

    /// <summary>The cookie a site gives who signs in.</summary>
    private async Task<string> Cookies(WebApplicationFactory<Web.Web> site)
    {
        AccountStore accounts = new(Path.Combine(_root, "production.db"));
        accounts.Save(Ada, "Ada", Role.Admin, "test");
        accounts.SetPassword(Ada, Secret, false, "test");
        return (await SignIn(Browser(site))).Headers.GetValues("Set-Cookie").Single(c => c.StartsWith("qms-", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("/input?scenario=3", "/input?scenario=3")]
    [InlineData("//evil.example", "/")]
    [InlineData("/\\evil.example", "/")]
    [InlineData("https://evil.example", "/")]
    [InlineData("/\t/evil.example", "/")]
    [InlineData("/sign-in?to=%2F", "/")]
    [InlineData(null, "/")]
    public void After_signing_in_one_stays_on_this_site(string? to, string goes) => Assert.Equal(goes, SignIns.Local(to));
}
