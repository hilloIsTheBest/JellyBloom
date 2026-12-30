using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using MediaBrowser.Common.Api;
using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Entities.Movies;
using MediaBrowser.Controller.Entities.TV;
using MediaBrowser.Controller.Library;
using MediaBrowser.Controller.Providers;
using MediaBrowser.Controller.Session;
using MediaBrowser.Model.Entities;
using MediaBrowser.Model.Globalization;
using MediaBrowser.Model.IO;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;

namespace StrmMediaInfo;

public sealed record RefreshRequest(string SourceRevision);
public sealed record OriginalLanguageRequest(Guid SourceItemId, string SourceRevision, string TmdbId, string OriginalLanguage);

[ApiController]
[Authorize(Policy = Policies.RequiresElevation)]
[Route("StrmMediaInfo")]
public sealed class RefreshController(
    ILibraryManager library,
    IProviderManager providers,
    IFileSystem fileSystem,
    ISessionManager sessions,
    ILocalizationManager localization) : ControllerBase
{
    private static readonly SemaphoreSlim Gate = new(1, 1);

    private bool ViewerPresent() => sessions.Sessions.Any(session => session.NowPlayingItem is not null);

    private static async Task<string> Source(string path, CancellationToken token)
    {
        if (new FileInfo(path).Length > 8192)
        {
            throw new InvalidDataException("Oversized STRM");
        }

        using var reader = System.IO.File.OpenText(path);
        return (await reader.ReadLineAsync(token).ConfigureAwait(false) ?? "").Trim();
    }

    private static string Revision(string source) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(source)));

    private static bool AllowedPath(string path, PluginConfiguration config) =>
        config.AllowedLibraryRoots.Any(root => Path.GetFullPath(path).StartsWith(
            Path.GetFullPath(root).TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar,
            StringComparison.Ordinal));

    private static bool AllowedSource(string source, PluginConfiguration config) =>
        Uri.TryCreate(source, UriKind.Absolute, out var uri)
        && uri.Scheme is "http" or "https" && uri.UserInfo.Length == 0
        && config.AllowedSourceOrigins.Any(origin =>
            Uri.TryCreate(origin, UriKind.Absolute, out var allowed)
            && allowed.Scheme == uri.Scheme && allowed.IdnHost == uri.IdnHost && allowed.Port == uri.Port);

    [HttpGet("Status")]
    public ActionResult Status()
    {
        var config = Plugin.Instance?.Configuration;
        return Ok(new
        {
            Version = 1,
            OriginalLanguageRepair = true,
            Configured = config is not null && config.AllowedLibraryRoots.Length > 0
                         && config.AllowedSourceOrigins.Length > 0,
            ViewerActive = ViewerPresent(),
            Busy = Gate.CurrentCount == 0
        });
    }

    [HttpPost("{itemId:guid}/OriginalLanguage")]
    public async Task<ActionResult> OriginalLanguage(
        Guid itemId,
        [FromBody] OriginalLanguageRequest request,
        CancellationToken cancellationToken)
    {
        var config = Plugin.Instance?.Configuration;
        if (config is null || config.AllowedLibraryRoots.Length == 0 || config.AllowedSourceOrigins.Length == 0)
        {
            return StatusCode(503, new { Error = "Metadata repair is not configured" });
        }

        if (!Regex.IsMatch(request.OriginalLanguage, "^[a-z]{2,3}$", RegexOptions.CultureInvariant)
            || request.OriginalLanguage is "und" or "mul" or "zxx" or "mis" or "xx"
            || localization.FindLanguageInfo(request.OriginalLanguage) is null)
        {
            return BadRequest(new { Error = "A known original-language code is required" });
        }

        var target = library.GetItemById<BaseItem>(itemId);
        var sourceItem = library.GetItemById<BaseItem>(request.SourceItemId) as Video;
        if (target is null || sourceItem is null || !sourceItem.IsShortcut
            || string.IsNullOrEmpty(sourceItem.Path) || string.IsNullOrEmpty(target.Path)
            || !sourceItem.Path.EndsWith(".strm", StringComparison.OrdinalIgnoreCase)
            || !(target is Movie && target.Id == sourceItem.Id
                 || target is Series && sourceItem is Episode episode && episode.SeriesId == target.Id))
        {
            return BadRequest(new { Error = "An engine STRM movie or matching series episode is required" });
        }

        if (!AllowedPath(sourceItem.Path, config) || !AllowedPath(target.Path, config))
        {
            return StatusCode(403, new { Error = "Item is outside the configured engine library" });
        }

        if (string.IsNullOrWhiteSpace(request.TmdbId)
            || target.GetProviderId(MediaBrowser.Model.Entities.MetadataProvider.Tmdb) != request.TmdbId)
        {
            return Conflict(new { Error = "TMDB identity changed or is unavailable" });
        }

        if (ViewerPresent() || !await Gate.WaitAsync(0, cancellationToken).ConfigureAwait(false))
        {
            return Conflict(new { Error = "Viewer active or another metadata operation is running" });
        }

        var previous = target.OriginalLanguage;
        var saved = false;
        var changed = false;
        try
        {
            var source = await Source(sourceItem.Path, cancellationToken).ConfigureAwait(false);
            if (!AllowedSource(source, config))
            {
                return StatusCode(403, new { Error = "Source origin is not allowed" });
            }

            if (Revision(source) != request.SourceRevision)
            {
                return Conflict(new { Error = "STRM source changed before metadata repair" });
            }

            var current = library.GetItemById<BaseItem>(itemId);
            if (current is null || current.Path != target.Path || current.GetType() != target.GetType()
                || current.GetProviderId(MediaBrowser.Model.Entities.MetadataProvider.Tmdb) != request.TmdbId)
            {
                return Conflict(new { Error = "Item identity changed during metadata repair" });
            }

            target = current;
            previous = target.OriginalLanguage;
            if (!string.IsNullOrWhiteSpace(previous) && previous != request.OriginalLanguage)
            {
                return Conflict(new { Error = "An existing original language must not be overwritten" });
            }

            if (string.IsNullOrWhiteSpace(previous))
            {
                target.OriginalLanguage = request.OriginalLanguage;
                changed = true;
                await library.UpdateItemAsync(target, target.GetParent(), ItemUpdateType.MetadataEdit,
                    cancellationToken).ConfigureAwait(false);
            }

            saved = true;
            return Ok(new
            {
                ItemId = itemId,
                TmdbId = request.TmdbId,
                OriginalLanguage = target.OriginalLanguage,
                SourceRevision = request.SourceRevision
            });
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException)
        {
            return StatusCode(502, new { Error = "STRM source could not be read" });
        }
        finally
        {
            if (changed && !saved && target.OriginalLanguage == request.OriginalLanguage)
            {
                target.OriginalLanguage = previous;
            }

            Gate.Release();
        }
    }

    [HttpPost("{itemId:guid}/Refresh")]
    public async Task<ActionResult> Refresh(
        Guid itemId,
        [FromBody] RefreshRequest request,
        CancellationToken cancellationToken)
    {
        var config = Plugin.Instance?.Configuration;
        if (config is null || config.AllowedLibraryRoots.Length == 0 || config.AllowedSourceOrigins.Length == 0)
        {
            return StatusCode(503, new { Error = "Reprobe is not configured" });
        }

        var video = library.GetItemById<BaseItem>(itemId) as Video;
        if (video is null || !video.IsShortcut || string.IsNullOrEmpty(video.Path)
            || !video.Path.EndsWith(".strm", StringComparison.OrdinalIgnoreCase))
        {
            return BadRequest(new { Error = "Only existing STRM videos can be reprobed" });
        }

        var path = Path.GetFullPath(video.Path);
        if (!AllowedPath(path, config))
        {
            return StatusCode(403, new { Error = "Item is outside the configured engine library" });
        }

        if (ViewerPresent() || !await Gate.WaitAsync(0, cancellationToken).ConfigureAwait(false))
        {
            return Conflict(new { Error = "Viewer active or another reprobe is running" });
        }

        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        bounded.CancelAfter(TimeSpan.FromSeconds(90));
        Task? refresh = null;
        try
        {
            var source = await Source(path, bounded.Token).ConfigureAwait(false);
            if (!AllowedSource(source, config))
            {
                return StatusCode(403, new { Error = "Source origin is not allowed" });
            }

            var revision = Revision(source);
            if (!string.Equals(revision, request.SourceRevision, StringComparison.Ordinal))
            {
                return Conflict(new { Error = "STRM source changed before reprobe" });
            }

            video.ShortcutPath = source;
            var options = new MetadataRefreshOptions(new DirectoryService(fileSystem))
            {
                EnableRemoteContentProbe = true,
                MetadataRefreshMode = MetadataRefreshMode.FullRefresh,
                ImageRefreshMode = MetadataRefreshMode.None,
                ReplaceAllMetadata = false,
                ForceSave = true,
                IsAutomated = false
            };
            refresh = providers.RefreshSingleItem(video, options, bounded.Token);
            while (!refresh.IsCompleted)
            {
                await Task.WhenAny(refresh, Task.Delay(1000, bounded.Token)).ConfigureAwait(false);
                if (ViewerPresent())
                {
                    bounded.Cancel();
                }

                bounded.Token.ThrowIfCancellationRequested();
            }

            await refresh.ConfigureAwait(false);
            if (Revision(await Source(path, bounded.Token).ConfigureAwait(false)) != revision)
            {
                return Conflict(new { Error = "STRM source changed during reprobe" });
            }

            var tracks = video.GetMediaStreams().Where(track => track.Type == MediaStreamType.Audio).Select(track => new
            {
                track.Index,
                track.Language,
                track.Codec,
                track.Title,
                track.IsDefault
            }).ToArray();
            return Ok(new
            {
                ItemId = itemId,
                SourceRevision = revision,
                AudioTracks = tracks,
                OriginalLanguage = video.GetInheritedOriginalLanguage()
            });
        }
        catch (OperationCanceledException)
        {
            bounded.Cancel();
            return StatusCode(409, new { Error = "Reprobe cancelled or yielded to playback" });
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException)
        {
            return StatusCode(502, new { Error = "STRM source could not be read" });
        }
        finally
        {
            try
            {
                if (refresh is not null && !refresh.IsCompleted)
                {
                    bounded.Cancel();
                    try
                    {
                        await refresh.ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                    }
                }
            }
            finally
            {
                Gate.Release();
            }
        }
    }
}
