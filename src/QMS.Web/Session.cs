using Microsoft.AspNetCore.Components.Authorization;
using QMS.Core.Accounts;

namespace QMS.Web;

/// <summary>Who uses an open page.</summary>
public abstract class Session
{
    private Person? _seen;

    /// <summary>Who it is as the accounts have them at this moment: asked anew for whatever changes something. Nobody once they are retired, or signed in elsewhere with another password.</summary>
    public Person Now => _seen = Look();

    /// <summary>Who it is, as last looked: for what the page shows.</summary>
    public Person Person => _seen ?? Now;

    /// <summary>Whether the page offers it. Whether it may be done is asked again when it is.</summary>
    public bool May(Right right) => Person.May(right);

    protected abstract Person Look();
}

/// <summary>The session of a page open in a browser, by its sign-in.</summary>
public sealed class PageSession : Session, IDisposable
{
    private readonly AuthenticationStateProvider _state;
    private readonly SignIns _signIns;
    private Task<AuthenticationState> _found;

    public PageSession(AuthenticationStateProvider state, SignIns signIns)
    {
        (_state, _signIns, _found) = (state, signIns, state.GetAuthenticationStateAsync());
        state.AuthenticationStateChanged += Changed;
    }

    private void Changed(Task<AuthenticationState> state) => _found = state;

    public void Dispose() => _state.AuthenticationStateChanged -= Changed;

    protected override Person Look()
    {
        // On the server the state is there when the page is: nothing is waited for.
        Task<AuthenticationState> found = _found;
        return found.IsCompletedSuccessfully ? _signIns.Of(found.Result.User) ?? Person.Nobody : Person.Nobody;
    }
}
