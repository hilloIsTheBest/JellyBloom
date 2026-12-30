using System.Reflection;
using System.Net;
using System.Text.Json;
using System.Text.RegularExpressions;
using Jellyfin.Api.Helpers;
using MediaBrowser.Controller;
using MediaBrowser.Controller.Devices;
using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Library;
using MediaBrowser.Controller.Net;
using MediaBrowser.Controller.Plugins;
using MediaBrowser.Model.Entities;
using MediaBrowser.Model.Dlna;
using MediaBrowser.Model.Dto;
using MediaBrowser.Model.Globalization;
using MediaBrowser.Model.MediaInfo;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Filters;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace StrmMediaInfo;

public sealed class AudioFallbackServices : IPluginServiceRegistrator
{
    public void RegisterServices(IServiceCollection services, IServerApplicationHost applicationHost)
    {
        services.AddScoped<AudioFallback>();
        services.Configure<MvcOptions>(options => options.Filters.AddService<AudioFallback>());
    }
}

public sealed class AudioFallback(
    ILibraryManager library,
    IUserManager users,
    IUserDataManager userData,
    IAuthorizationContext authorization,
    ILocalizationManager localization,
    IDeviceManager devices,
    MediaInfoHelper planner,
    ILogger<AudioFallback> logger) : IAsyncActionFilter
{
    private sealed record Selection(string Source, Video Item, Guid UserId, string? DeviceId, int? RememberedIndex);

    private static readonly Regex Commentary = new(
        @"\b(commentary|descriptive|audio description|visually impaired)\b",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    private static object? Argument(ActionExecutingContext context, string name)
    {
        foreach (var (key, value) in context.ActionArguments)
        {
            if (string.Equals(key, name, StringComparison.OrdinalIgnoreCase) && value is not null)
            {
                return value;
            }

            var property = value?.GetType().GetProperty(name,
                BindingFlags.Public | BindingFlags.Instance | BindingFlags.IgnoreCase);
            if (property?.GetValue(value) is { } member)
            {
                return member;
            }
        }

        return null;
    }

    private static bool AllowedOrigin(string? source, PluginConfiguration config) =>
        Uri.TryCreate(source, UriKind.Absolute, out var uri)
        && uri.Scheme is "http" or "https" && uri.UserInfo.Length == 0
        && config.AllowedSourceOrigins.Any(origin =>
            Uri.TryCreate(origin, UriKind.Absolute, out var allowed)
            && allowed.Scheme == uri.Scheme && allowed.IdnHost == uri.IdnHost && allowed.Port == uri.Port);

    private IEnumerable<string> Languages(string? language)
    {
        var culture = localization.FindLanguageInfo(language ?? "");
        return culture is null ? [language ?? ""]
            : culture.ThreeLetterISOLanguageNames.Concat([culture.TwoLetterISOLanguageName]);
    }

    public async Task OnActionExecutionAsync(ActionExecutingContext context, ActionExecutionDelegate next)
    {
        var config = Plugin.Instance?.Configuration;
        Selection? selection = null;
        if (config?.PreferEnglishWithOriginalFallback == true
            && context.ActionDescriptor.RouteValues.TryGetValue("controller", out var controller)
            && controller == "MediaInfo"
            && context.HttpContext.Request.Path.Value?.EndsWith("/PlaybackInfo", StringComparison.OrdinalIgnoreCase) == true
            && !context.HttpContext.Request.Query.ContainsKey("AudioStreamIndex")
            && Argument(context, "audioStreamIndex") is null
            && Argument(context, "itemId") is Guid itemId)
        {
            try
            {
                selection = await Apply(context, config, itemId).ConfigureAwait(false);
            }
            catch (Exception error) when (error is not OperationCanceledException)
            {
                logger.LogWarning("Automatic audio fallback skipped: {ErrorType}", error.GetType().Name);
            }
        }

        var result = await next().ConfigureAwait(false);
        var value = result.Result switch
        {
            ObjectResult response => response.Value,
            JsonResult response => response.Value,
            _ => null
        };
        if (selection is not null && value is PlaybackInfoResponse playback)
        {
            try
            {
                var profile = Argument(context, "deviceProfile") as DeviceProfile;
                if (profile is null && !string.IsNullOrEmpty(selection.DeviceId))
                {
                    profile = devices.GetCapabilities(selection.DeviceId)?.DeviceProfile;
                }
                var sources = playback.MediaSources.ToArray();
                for (var index = 0; index < sources.Length; index++)
                {
                    var source = sources[index];
                    if (source.Path != selection.Source
                        || profile is null && !string.IsNullOrEmpty(source.TranscodingUrl))
                    {
                        continue;
                    }

                    var tracks = source.MediaStreams.Where(track => track.Type == MediaStreamType.Audio).ToList();
                    if (selection.RememberedIndex.HasValue
                        && tracks.Any(track => track.Index == selection.RememberedIndex.Value))
                    {
                        continue;
                    }

                    var eligible = tracks.Where(track => !Commentary.IsMatch(track.Title ?? "")).ToList();
                    var preferred = eligible.Where(track => Languages(track.Language)
                        .Contains("eng", StringComparer.OrdinalIgnoreCase)).ToList();
                    if (preferred.Count > 0 && eligible.Count == tracks.Count)
                    {
                        continue;
                    }

                    if (preferred.Count == 0)
                    {
                        var original = Languages(selection.Item.GetInheritedOriginalLanguage()).ToList();
                        preferred = eligible.Where(track => original.Contains(track.Language ?? "",
                            StringComparer.OrdinalIgnoreCase)).ToList();
                    }

                    if (preferred.Count == 0)
                    {
                        continue;
                    }

                    var selectedIndex = preferred.OrderByDescending(track => track.IsDefault)
                        .ThenBy(track => track.Index).First().Index;
                    var updated = JsonSerializer.Deserialize<MediaSourceInfo>(JsonSerializer.SerializeToUtf8Bytes(source))!;
                    updated.DefaultAudioStreamIndex = selectedIndex;
                    if (profile is not null)
                    {
                        planner.SetDeviceSpecificData(selection.Item, updated, profile, context.HttpContext.User,
                            Argument(context, "maxStreamingBitrate") as int? ?? profile.MaxStreamingBitrate,
                            Argument(context, "startTimeTicks") as long? ?? 0,
                            Argument(context, "mediaSourceId") as string ?? source.Id,
                            selectedIndex, Argument(context, "subtitleStreamIndex") as int?,
                            Argument(context, "maxAudioChannels") as int?, playback.PlaySessionId ?? "", selection.UserId,
                            Argument(context, "enableDirectPlay") is not false,
                            Argument(context, "enableDirectStream") is not false,
                            Argument(context, "enableTranscoding") is not false,
                            Argument(context, "allowVideoStreamCopy") is not false,
                            Argument(context, "allowAudioStreamCopy") is not false,
                            Argument(context, "alwaysBurnInSubtitleWhenTranscoding") is true,
                            context.HttpContext.Connection.RemoteIpAddress ?? IPAddress.Loopback);
                    }

                    sources[index] = updated;
                }

                playback.MediaSources = sources;
            }
            catch (Exception error) when (error is not OperationCanceledException)
            {
                logger.LogWarning("Automatic audio compatibility planning skipped: {ErrorType}", error.GetType().Name);
            }
        }
    }

    private async Task<Selection?> Apply(ActionExecutingContext context, PluginConfiguration config, Guid itemId)
    {
        var info = await authorization.GetAuthorizationInfo(context.HttpContext).ConfigureAwait(false);
        var user = Argument(context, "userId") is Guid userId && userId != Guid.Empty
            ? users.GetUserById(userId) : info.User;
        if (user is null || user.PlayDefaultAudioTrack
            || !Languages(user.AudioLanguagePreference).Contains("eng", StringComparer.OrdinalIgnoreCase))
        {
            return null;
        }

        var item = library.GetItemById<BaseItem>(itemId) as Video;
        if (item is null || !item.IsShortcut || string.IsNullOrEmpty(item.Path)
            || !item.Path.EndsWith(".strm", StringComparison.OrdinalIgnoreCase)
            || item.LocalAlternateVersions.Length > 0 || item.LinkedAlternateVersions.Length > 0
            || !AllowedOrigin(item.ShortcutPath, config)
            || !config.AllowedLibraryRoots.Any(root =>
                Path.GetFullPath(item.Path).StartsWith(
                    Path.GetFullPath(root).TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar,
                    StringComparison.Ordinal)))
        {
            return null;
        }

        var remembered = user.RememberAudioSelections && item.EnableRememberingTrackSelections
            ? userData.GetUserData(user, item)?.AudioStreamIndex : null;
        if (new FileInfo(item.Path).Length <= 8192)
        {
            using var reader = File.OpenText(item.Path);
            var source = (await reader.ReadLineAsync(context.HttpContext.RequestAborted).ConfigureAwait(false) ?? "").Trim();
            if (source == item.ShortcutPath)
            {
                return new Selection(source, item, user.Id, info.DeviceId, remembered);
            }
        }

        return null;
    }
}
