using System.Security.Claims;
using System.Text.Encodings.Web;
using Microsoft.AspNetCore.Authentication;
using Microsoft.Extensions.Options;
using QMS.Core.Accounts;

namespace QMS.Api;

/// <summary>Who asks the API: the account whose token the request brings, <c>Authorization: Bearer …</c> (<c>qms user token</c>). Looked up with each request: a token ended, or an account retired, is refused at once.</summary>
internal sealed class TokenSignIn(IOptionsMonitor<AuthenticationSchemeOptions> options, ILoggerFactory logs, UrlEncoder encoder, AccountStore accounts) : AuthenticationHandler<AuthenticationSchemeOptions>(options, logs, encoder)
{
    public new const string Scheme = "Bearer";

    protected override Task<AuthenticateResult> HandleAuthenticateAsync()
    {
        string given = Request.Headers.Authorization.ToString();
        if (!given.StartsWith(Scheme + " ", StringComparison.OrdinalIgnoreCase)) return Task.FromResult(AuthenticateResult.NoResult());
        if (accounts.OfToken(given[(Scheme.Length + 1)..].Trim()) is not Account account) return Task.FromResult(AuthenticateResult.Fail("The token is nobody's."));
        ClaimsIdentity identity = new([new(ClaimTypes.NameIdentifier, account.Email), new(ClaimTypes.Name, account.Name), new(ClaimTypes.Role, account.Role.ToString())], Scheme);
        return Task.FromResult(AuthenticateResult.Success(new(new ClaimsPrincipal(identity), Scheme)));
    }

    protected override Task HandleChallengeAsync(AuthenticationProperties properties)
    {
        Response.Headers.WWWAuthenticate = Scheme;
        return base.HandleChallengeAsync(properties);
    }

    public static Person Of(ClaimsPrincipal user) =>
        new(user.FindFirstValue(ClaimTypes.NameIdentifier)!, user.FindFirstValue(ClaimTypes.Name)!, Enum.Parse<Role>(user.FindFirstValue(ClaimTypes.Role)!));
}

internal static class RightOfUse
{
    /// <summary>Refuses (403) who has not the right.</summary>
    public static RouteHandlerBuilder Takes(this RouteHandlerBuilder route, Right right) => route.AddEndpointFilter(async (context, next) =>
        TokenSignIn.Of(context.HttpContext.User).Lacks(right) is string no ? Results.Problem(no, statusCode: StatusCodes.Status403Forbidden) : await next(context));
}
