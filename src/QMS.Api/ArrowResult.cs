using Microsoft.Net.Http.Headers;
using Polars.CSharp;
using Polars.NET.Core;

namespace QMS.Api;

/// <summary>
/// A frame as an Arrow IPC stream: serialized into native memory (<see cref="NativeBuffer"/>), its length sent ahead,
/// and written to the response from there, without a copy on the managed heap. The frame is disposed once written.
/// </summary>
/// <param name="ETag">The version of what is sent: a request that has it gets 304 (Not Modified).</param>
public sealed class ArrowResult(DataFrame frame, string? ETag = null) : IResult
{
    public const string ContentType = "application/vnd.apache.arrow.stream";

    /// <summary>
    /// The newest Arrow layout Polars writes: strings as views. Its readers are services (.NET, Python, Rust), not browsers:
    /// the planners' pages (QMS.Web) read the lake themselves.
    /// </summary>
    public const int CompatLevel = -1;

    public async Task ExecuteAsync(HttpContext context)
    {
        using (frame)
        {
            HttpResponse response = context.Response;
            if (ETag != null) response.Headers.ETag = ETag;
            response.Headers.CacheControl = "no-cache"; // kept, but asked again: a new snapshot is a new ETag
            using NativeBuffer buffer = frame.WriteIpcStreamNativeMemory(compatLevel: CompatLevel);
            response.ContentType = ContentType;
            response.ContentLength = buffer.Length;
            await response.BodyWriter.WriteAsync(buffer.Memory, context.RequestAborted);
        }
    }

    /// <summary>Whether the request already has <paramref name="etag"/>.</summary>
    public static bool NotModified(HttpRequest request, string etag) =>
        request.Headers.IfNoneMatch.Any(v => v != null && v.Split(',').Select(t => t.Trim()).Any(t => t == etag || t == "*"));

    /// <summary>The header's name, for tests.</summary>
    public static string ETagHeader => HeaderNames.ETag;
}
