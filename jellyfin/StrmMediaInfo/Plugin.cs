using MediaBrowser.Common.Configuration;
using MediaBrowser.Common.Plugins;
using MediaBrowser.Model.Plugins;
using MediaBrowser.Model.Serialization;

namespace StrmMediaInfo;

public sealed class PluginConfiguration : BasePluginConfiguration
{
    public string[] AllowedLibraryRoots { get; set; } = [];
    public string[] AllowedSourceOrigins { get; set; } = [];
    public bool PreferEnglishWithOriginalFallback { get; set; }
}

public sealed class Plugin : BasePlugin<PluginConfiguration>
{
    public Plugin(IApplicationPaths applicationPaths, IXmlSerializer xmlSerializer)
        : base(applicationPaths, xmlSerializer)
    {
        Instance = this;
    }

    public static Plugin? Instance { get; private set; }
    public override string Name => "STRM MediaInfo";
    public override string Description => "Bounded source-aware media-info refresh for engine-owned STRM items.";
    public override Guid Id => new("7a146e2b-79d4-4a2d-bfb1-c416dc33c7bc");
}
