"""Catalogue of every setting the web GUI can show or edit.

This is the GUI's single source of truth: one entry per environment variable,
on exactly one page. tests/test_webui.py fails if a variable is added to
.env.example without an entry here (or in COMPOSE_ONLY), so the GUI can't
silently fall behind the documented configuration. tests/test_docs_sync.py
compares names and defaults with the README, the Unraid template and
SYSTEM_DOCUMENTATION.md.

A page is one entry of SECTIONS: `nav` is its group in the menu, `panels` stand
above its fields and `panels_after` below them. At most 12 fields of a page are
visible without `advanced` and `show_if`.

Field types: url, secret, text, int, float, bool, select, list, time, and mode
(off, dry-run, on) for every part that can only look or also act.
`restart=True` marks settings the long-running scheduler process reads (its own
schedule, or the in-process playback monitor) — they apply after a restart.
Everything else is read fresh by each poll / discovery run.

Other optional keys of a field:
  advanced      sits under "Advanced"
  group         sub-heading; the fields of one group stand together
  labels        {value: text} for a select
  show_if       a rule {KEY: [values]} or a list of rules. All keys of a rule must
                match, any rule shows the field. Only select, mode and bool fields
                may control others.
  suggest_from  GET address that answers {"items": [{"value", "label"}]}
  free          with suggest_from: own text is allowed next to the suggestions
"""

import re
from zoneinfo import ZoneInfo

# In .env.example but consumed by docker compose itself, not by the app — they
# shape the container (volume mapping) and can't be changed from inside it.
COMPOSE_ONLY = frozenset({"DATA_DIR"})

# The menu. A group without a page is not sent to the browser.
GROUPS = [
    {"id": "overview", "title": "Overview"},
    {"id": "picked", "title": "What gets picked"},
    {"id": "stays", "title": "What stays and downloads"},
    {"id": "household", "title": "Household"},
    {"id": "system", "title": "System"},
]
MODES = ["off", "dry-run", "on"]

PEOPLE = "/api/lookup/people"      # Jellyfin accounts
PROFILES = "/api/lookup/profiles"  # Radarr's quality profiles

TRAKT_LIST_NAMES = ["ai", "recommended", "watchlist", "trending", "popular", "anticipated"]
TV_RATINGS = ["TV-Y", "TV-Y7", "TV-G", "TV-PG", "TV-14", "TV-MA"]
MOVIE_RATINGS = ["G", "PG", "PG-13", "R", "NC-17"]
GENRES = ["action", "adventure", "animation", "anime", "comedy", "crime", "documentary",
          "drama", "family", "fantasy", "game-show", "history", "horror", "music",
          "mystery", "news", "reality", "romance", "science-fiction", "soap",
          "talk-show", "thriller", "war", "western"]
NETWORKS = ["Netflix", "Prime Video", "Apple TV", "Disney+", "Hulu", "HBO Max", "Peacock",
            "Paramount+", "HBO", "Showtime", "Starz", "NBC", "CBS", "ABC (US)", "FOX",
            "The CW", "PBS", "FX", "AMC", "BBC One", "ITV", "Channel 4", "Sky Atlantic"]
PROVIDERS = ["Netflix", "Apple TV", "HBO Max", "Max", "Disney Plus", "Hulu",
             "Amazon Prime Video", "Peacock", "Paramount Plus"]


def F(key, label, type="text", default="", help="", **extra):
    field = {"key": key, "label": label, "type": type, "default": default, "help": help}
    if type == "mode":
        field["choices"] = list(MODES)
    field.update(extra)
    return field


START, LATER = "How a new show starts", "Later seasons and downloads"
HEARTS, STARS, QUALITY = "Hearts", "Stars and removed hearts", "Film quality"

SECTIONS = [
    {
        "id": "overview", "nav": "overview", "title": "At a glance",
        "intro": "What the container does by itself, and when it last looked.",
        "panels": ["status"], "panels_after": [], "fields": [],
    },
    {
        "id": "discovery", "nav": "picked", "title": "Picks and lists",
        "intro": "Every night Cascade reads lists on Trakt and asks Seerr for new shows and films "
                 "that pass your rules.",
        "panels": [], "panels_after": [],
        "fields": [
            F("TRAKT_DISCOVERY_ENABLED", "Enable discovery", "bool", "false", restart=True,
              help="Needs a connected Trakt account, see Trakt account under System."),
            F("TRAKT_DISCOVERY_TIME", "Daily run time", "time", "00:00", restart=True,
              help="24-hour HH:MM, in the timezone below."),
            F("TRAKT_DISCOVERY_TZ", "Timezone", "text", "UTC", restart=True, validator="tz",
              placeholder="America/Chicago", help="IANA timezone name, e.g. America/New_York."),
            F("TRAKT_LISTS", "Lists to pull from", "list",
              "recommended,watchlist,trending,popular,anticipated", suggest=TRAKT_LIST_NAMES,
              help="Processed in this order, so earlier lists get first claim on the request "
                   "budget. Add \"ai\" (usually first) to turn on AI discovery."),
            F("TRAKT_DISCOVER_SHOWS", "Discover shows", "bool", "true"),
            F("TRAKT_DISCOVER_MOVIES", "Discover movies", "bool", "true"),
            F("TRAKT_MAX_REQUESTS_PER_CYCLE", "Max requests per run", "int", "10", min=0,
              help="Split evenly between shows and movies while both limits below are 0."),
            F("TRAKT_MAX_SHOW_REQUESTS", "Max show requests per run", "int", "0", min=0,
              help="0 = no own limit: half of the overall maximum, or all of it if only the "
                   "movie limit is set."),
            F("TRAKT_MAX_MOVIE_REQUESTS", "Max movie requests per run", "int", "0", min=0,
              help="0 = no own limit: half of the overall maximum, or all of it if only the "
                   "show limit is set."),
            F("TRAKT_ITEMS_PER_LIST", "Items fetched per list", "int", "20", min=1, advanced=True),
            F("TRAKT_SEERR_RECHECK_DAYS", "Re-check owned titles after (days)", "int", "365", min=0,
              advanced=True,
              help="Titles skipped because Seerr already had them are reconsidered after this "
                   "long, so content an auto-deleter removed can come back. 0 = never."),
            F("TRAKT_CROSS_LIST_PRIORITY", "Cross-list priority", "bool", "true", advanced=True,
              help="Handle titles that appear on both a personal list and a popularity list first."),
            F("TRAKT_CROSS_LIST_SOURCES", "Personal-signal lists", "list", "recommended,watchlist",
              suggest=TRAKT_LIST_NAMES, advanced=True),
            F("TRAKT_CROSS_LIST_TARGETS", "Popularity-signal lists", "list", "trending",
              suggest=TRAKT_LIST_NAMES, advanced=True),
        ],
    },
    {
        "id": "filters", "nav": "picked", "title": "Rules for picks",
        "intro": "What a title must pass before it is requested. Empty means no rule.",
        "panels": [], "panels_after": [],
        "fields": [
            F("TRAKT_MIN_RATING", "Minimum Trakt rating", "float", "7.0", min=0, max=10),
            F("TRAKT_MIN_VOTES", "Minimum Trakt votes", "int", "100", min=0),
            F("AI_MIN_RATING", "AI minimum rating", "float", min=0, max=10,
              help="Empty = same as the Trakt minimum rating. Lower it (e.g. 6.5) to let "
                   "brand-new titles through."),
            F("AI_MIN_VOTES", "AI minimum votes", "int", min=0,
              help="Empty = same as the Trakt minimum votes. New titles lag on votes; 20 is "
                   "a reasonable relaxed value."),
            F("TRAKT_YEARS", "Release years", "text", pattern=r"^\d{4}-\d{4}$",
              pattern_hint="Use MIN-MAX, e.g. 2020-2026.", placeholder="2020-2026"),
            F("TRAKT_LANGUAGES", "Languages", "list", "en",
              help="ISO 639-1 codes. This is Trakt's metadata language; \"Original language\" "
                   "under Networks and streaming is the more accurate one."),
            F("TRAKT_GENRES", "Only these genres", "list", suggest=GENRES),
            F("TRAKT_EXCLUDE_GENRES", "Exclude genres", "list", suggest=GENRES),
            F("FILTER_CONTENT_RATINGS", "Only these content ratings", "list",
              suggest=TV_RATINGS + MOVIE_RATINGS),
            F("FILTER_EXCLUDE_CONTENT_RATINGS", "Exclude content ratings", "list",
              suggest=TV_RATINGS + MOVIE_RATINGS),
            F("TRAKT_PREMIUM_BYPASS_ENABLED", "Premium bypass", "bool", "true", advanced=True,
              help="Let highly rated titles from the lists below skip the year and/or "
                   "show-status filters. The minimum rating above still applies."),
            F("TRAKT_PREMIUM_BYPASS_MIN_RATING", "Bypass minimum rating", "float", "8.0", min=0, max=10,
              advanced=True),
            F("TRAKT_PREMIUM_BYPASS_LISTS", "Bypass lists", "list", "recommended,watchlist",
              suggest=TRAKT_LIST_NAMES, advanced=True),
            F("TRAKT_PREMIUM_BYPASS_FILTERS", "Filters that can be bypassed", "list", "year,status",
              suggest=["year", "status"], advanced=True),
        ],
    },
    {
        "id": "tmdb", "nav": "picked", "title": "Networks and streaming",
        "intro": "Optional extra rules that need a free TMDB API key. Network and provider "
                 "names are case-sensitive and must match TMDB exactly.",
        "panels": [], "panels_after": [],
        "fields": [
            F("TMDB_API_KEY", "TMDB API key", "secret",
              help="themoviedb.org > Settings > API."),
            F("TMDB_DISALLOWED_PROVIDERS", "Skip shows streaming on", "list", suggest=PROVIDERS,
              help="Recommended over the network rules: uses who actually streams the show "
                   "in your region. Shows only. Matches the start of the provider name."),
            F("TMDB_PROVIDER_REGION", "Provider region", "text", "US", pattern=r"^[A-Za-z]{2}$",
              pattern_hint="Use a two-letter country code, e.g. US."),
            F("TMDB_ORIGINAL_LANGUAGE", "Original language", "list",
              suggest=["en", "ko", "ja", "fr", "de", "es", "pt", "zh"],
              help="Production language (ISO 639-1). Applies to shows and movies."),
            F("TMDB_MAX_EPISODES", "Max episodes", "int", "0", min=0, help="0 = no limit."),
            F("TMDB_MAX_SEASONS", "Max seasons", "int", "0", min=0, help="0 = no limit."),
            F("TMDB_ALLOWED_SHOW_STATUS", "Only these show statuses", "list",
              suggest=["Returning Series", "Planned", "In Production", "Ended", "Canceled", "Pilot"]),
            F("TMDB_EXCLUDE_SHOW_TYPES", "Exclude show types", "list",
              suggest=["Scripted", "Miniseries", "Documentary", "Reality", "News", "Talk Show"]),
            F("TMDB_ALLOWED_NETWORKS", "Only these networks", "list", suggest=NETWORKS),
            F("TMDB_DISALLOWED_NETWORKS", "Exclude networks", "list", suggest=NETWORKS,
              help="Shows only. Checks the network that made the show, not who streams it."),
        ],
    },
    {
        "id": "ai", "nav": "picked", "title": "AI model",
        "intro": "Gemini nominates titles from your watch history and what is trending; every "
                 "rule still applies. Turn it on by adding \"ai\" to the lists under Picks and "
                 "lists. Each run sends your watch history and library titles to Google.",
        "panels": [], "panels_after": [],
        "fields": [
            F("GEMINI_API_KEY", "Gemini API key", "secret",
              help="aistudio.google.com/apikey. On the free tier Google may retain prompts."),
            F("AI_MODEL", "Model", "text", "gemini-flash-latest"),
            F("AI_WEB_SEARCH", "Ground with Google Search", "bool", "true",
              help="Lets the model see what is trending this week. One grounded call per run."),
            F("AI_TIMEOUT_SECONDS", "AI timeout (seconds)", "int", "300", min=10, advanced=True,
              help="Keep the discovery run timeout (under Schedule and safety) at least 120 "
                   "seconds above this."),
            F("AI_HISTORY_ITEMS", "Watch-history items sent", "int", "50", min=0, advanced=True,
              help="Per type (shows and movies)."),
            F("AI_SUGGESTIONS_MULTIPLIER", "Candidates multiplier", "int", "3", min=1, advanced=True,
              help="Candidates requested, as a multiple of the per-type request limit."),
        ],
    },
    {
        "id": "taste", "nav": "picked", "title": "Taste",
        "intro": "What the AI is told about the taste of the person behind the Trakt account. "
                 "You choose that person under People and viewing log.",
        "panels": [], "panels_after": [],
        "fields": [
            F("AI_PROFILE", "Statistical taste profile", "bool", "false",
              help="Adds locally computed taste statistics to the prompt."),
            F("AI_PROFILE_HALF_LIFE_DAYS", "Recency half-life (days)", "int", "90", min=1,
              help="A watch this many days ago counts half as much as one today."),
        ],
    },
    {
        "id": "cascade", "nav": "stays", "title": "New shows and seasons",
        "intro": "How much of a new show is fetched, how seasons unlock as people watch, and how "
                 "downloads are prioritised.",
        "panels": ["shows"], "panels_after": [],
        "fields": [
            F("NEW_SHOW_FIRST_EPISODES", "First episodes of a new show", "int", "0", min=0, max=100, group=START,
              help="A new show starts with this many episodes of the requested season; the rest follows "
                   "when somebody starts watching. 0 = the whole season at once. Shows that are set up "
                   "already stay as they are."),
            F("NEW_SHOW_LAST_EPISODE", "Also the last episode", "bool", "false", group=START,
              help="Fetch the last episode of the requested season too, as soon as it is known. "
                   "Only counts while the number above is not 0."),
            F("NEW_SHOW_PREVIEWS", "Episode 1 of the other seasons", "bool", "true", group=START, blank="default",
              help="A preview of every other season. Only counts while the number of first episodes "
                   "is not 0; with 0 the previews always come."),
            F("NEW_SHOW_REST_TRIGGER", "What fetches the rest", "select", "play", group=START,
              choices=["play", "last-start", "watched"],
              labels={"play": "Any episode is started", "last-start": "The last of the first episodes is started",
                      "watched": "One episode is finished"},
              help="Starting counts even if it is only for a few seconds."),
            F("NEW_SHOW_REST_PRIORITY", "Priority of the rest", "select", "force", group=START,
              choices=["normal", "high", "force"], labels={"normal": "Normal", "high": "High", "force": "Force"},
              help="SABnzbd priority for the rest of a season somebody started watching. Force puts it "
                   "ahead of everything, in the order it will be watched. Force also downloads while "
                   "SABnzbd is paused or over its quota. Choose High if you want those brakes."),
            F("WATCH_THRESHOLD", "Watch threshold", "float", "0.75", min=0, max=1, restart=True, group=LATER,
              help="Share of a season that must be watched before the next one unlocks "
                   "(0.75 = 75%)."),
            F("INPROGRESS_BOOST_WINDOW_DAYS", "In-progress boost window (days)", "int", "7", min=0, restart=True,
              group=LATER,
              help="A new episode of a season someone played within this many days is bumped "
                   "to High priority in SABnzbd. 0 turns the boost off."),
            F("NEW_SERIES_LOOKBACK_HOURS", "New series lookback (hours)", "int", "48", min=1, restart=True,
              advanced=True, help="How far back each poll looks for newly added series, at least. After a longer "
                                  "break it looks back to the last poll that worked."),
        ],
    },
    {
        "id": "favorites", "nav": "stays", "title": "Keeping titles",
        "intro": "A heart in Jellyfin or enough stars on Trakt (or in Infuse) protect a title from "
                 "your cleanup tool, and a film also gets its better copy. With the stars switched "
                 "on, fewer stars or a heart you take off let it go again; the newest one wins. "
                 "Needs Radarr under Connections. Whose hearts count is under People and viewing "
                 "log.",
        "panels": ["keep"], "panels_after": [],
        "fields": [
            F("FAVORITES_ENABLED", "Enable favorites job", "bool", "false", restart=True, group=HEARTS,
              help="Looks for new hearts (web page or phone app) and handles each title once."),
            F("FAVORITES_DRY_RUN", "Favorites dry run", "bool", "true", restart=True, group=HEARTS,
              help="Only log what would be done. Turn the job on with this left on first, "
                   "read the log, then switch it off to go live. It also keeps the stars below "
                   "in dry run."),
            F("FAVORITES_TAG_SERIES", "Tag hearted shows too", "bool", "true", restart=True, group=HEARTS,
              help="Off = movies only. TV quality is never changed either way. A show that stars or "
                   "a removed heart decide about gets the tag in any case."),
            F("KEEP_MODE", "Stars, removed hearts and film profiles", "mode", "off", group=STARS,
              help="Dry run lists above what would change and changes nothing. On: a high star keeps "
                   "a title, a low one lets it go early, and a heart you take off ends its "
                   "protection. Thumbs from streaming apps never count, and stars given before you "
                   "switch this on do nothing."),
            F("KEEP_STAR_THRESHOLD", "Stars that keep a title", "select", "off", group=STARS,
              choices=["off"] + [str(n) for n in range(1, 11)],
              labels={"off": "Off", "1": "1 star or more", **{str(n): f"{n} stars or more" for n in range(2, 10)},
                      "10": "10 stars"},
              help="This many stars or more keep a title; fewer let it go early. Off = stars do nothing."),
            F("FAVORITES_FROM_PROFILE", "Upgrade movies from profile", "text", restart=True, group=QUALITY,
              suggest_from=PROFILES, placeholder="Auto - WEB 2160p",
              help="Radarr quality profile name, exactly as shown in Radarr > Settings > "
                   "Profiles. A hearted movie on this profile is upgraded; on any other "
                   "profile it is only tagged."),
            F("FAVORITES_TO_PROFILE", "Upgrade movies to profile", "text", restart=True, group=QUALITY,
              suggest_from=PROFILES, placeholder="Remux + WEB 1080p/2160p",
              help="Radarr quality profile name the movie is moved to."),
            F("KEEP_MANAGE_PROFILES", "Keep every film on the right profile", "bool", "false", group=QUALITY,
              help="Films with a Remux file or a favorites tag go to the \"to\" profile, all others "
                   "to the \"from\" profile. Films on any other profile are left alone. Follows the "
                   "dry run of the stars."),
            F("FAVORITES_SAB_PRIORITY", "Upgrade download priority", "select", "high", restart=True, group=QUALITY,
              choices=["low", "normal", "high", "force"],
              labels={"low": "Low", "normal": "Normal", "high": "High", "force": "Force"},
              help="SABnzbd priority for an upgraded movie's download. Normal leaves it alone."),
            F("FAVORITES_TAG", "Tag", "text", "favorites", restart=True, pattern=r"^[a-z0-9-]+$",
              pattern_hint="Lowercase letters, numbers and dashes only.", advanced=True,
              help="Written to Radarr and Sonarr (created if missing). Make your cleanup tool "
                   "(e.g. Maintainerr) skip titles with this tag. If you rename it while stars and "
                   "removed hearts are on, every title with the old tag gets the new one as well. It "
                   "must not start with a number and a dash, like the request tags of Seerr."),
            F("FAVORITES_CHECK_INTERVAL_SECONDS", "Check interval (seconds)", "int", "45", min=5,
              restart=True, advanced=True,
              help="How often to look for new hearts. It rides on the playback check, so "
                   "values below that interval have no extra effect."),
        ],
    },
    {
        "id": "downloads", "nav": "stays", "title": "Downloads",
        "intro": "What happens to downloads that Radarr or Sonarr do not import by themselves.",
        "panels": ["queue"], "panels_after": [],
        "fields": [
            F("QUEUE_GUARD", "Remove repeated and refused downloads", "mode", "off",
              help="Stops a release that was imported before for the same film or episode, and removes "
                   "finished downloads that Radarr or Sonarr refused an hour ago because they are no better "
                   "than the file you have. Downloads you picked by hand are never touched. Start with a dry "
                   "run: it only lists what it would remove."),
            F("AUTO_IMPORT_BLOCKED", "Auto-import \"matched by ID\" blocks", "bool", "true",
              help="Resolve Sonarr/Radarr \"matched by ID, manual import required\" blocks "
                   "automatically. Files the *arr itself rejected are never forced."),
        ],
    },
    {
        "id": "estimator", "nav": "stays", "title": "Storage estimator",
        "intro": "What a number of new films and shows a week means for your disks. It informs you and never "
                 "stops a download.",
        "panels": ["estimator"], "panels_after": [], "fields": [],
    },
    {
        "id": "people", "nav": "household", "title": "People and viewing log",
        "intro": "Whose watching counts for what.",
        "panels": ["people"], "panels_after": [],
        "fields": [
            F("AI_PROFILE_JELLYFIN_USER", "Whose Trakt account this is", "text", suggest_from=PEOPLE,
              help="Jellyfin name or ID of the person behind the Trakt sign-in. Their plays feed "
                   "the taste profile, and a low star takes off only their heart. Empty = nobody."),
            F("JELLYFIN_USER_IDS", "Whose watching unlocks seasons", "list", required=True, restart=True,
              suggest_from=PEOPLE, advanced=True,
              help="Save the address and key of Jellyfin under Connections, then choose the people by name. "
                   "If you type instead, only IDs work, not names: Jellyfin > Dashboard > Users > click a "
                   "user, the ID is in the page URL."),
            F("FAVORITES_JELLYFIN_USER_IDS", "Whose hearts count", "list", restart=True, suggest_from=PEOPLE,
              advanced=True,
              help="Choose the people by name. Empty = the people whose watching unlocks seasons, so "
                   "it never means nobody. Hearts are switched off under Keeping titles."),
            F("HISTORY_USERS", "Whose history counts for the picks", "list", suggest_from=PEOPLE, advanced=True,
              help="Choose the people by name. If you type instead, only IDs work, not names. "
                   "Only they are recorded in the viewing log. Ask them first: "
                   "once the weekly picks are on, their history goes to the AI provider you chose. "
                   "Empty = nobody is recorded."),
        ],
    },
    {
        "id": "connections", "nav": "system", "title": "Connections",
        "intro": "The services Cascade talks to. Use the container name when a service "
                 "shares this container's Docker network, otherwise the server's IP and port. "
                 "When Jellyfin is saved, choose under People and viewing log whose watching "
                 "unlocks seasons.",
        "panels": [], "panels_after": [],
        "fields": [
            F("SONARR_URL", "Sonarr URL", "url", required=True, restart=True,
              placeholder="http://192.168.1.10:8989"),
            F("SONARR_API_KEY", "Sonarr API key", "secret", required=True, restart=True,
              help="Sonarr > Settings > General > API Key."),
            F("RADARR_URL", "Radarr URL", "url", restart=True, placeholder="http://192.168.1.10:7878",
              help="Optional. Needed for hearts, film upgrades, stuck film downloads, and to tell "
                   "the AI which films you own."),
            F("RADARR_API_KEY", "Radarr API key", "secret", restart=True,
              help="Radarr > Settings > General > API Key. Leave unset to skip Radarr entirely."),
            F("JELLYFIN_URL", "Jellyfin URL", "url", required=True, restart=True,
              placeholder="http://192.168.1.10:8096"),
            F("JELLYFIN_API_KEY", "Jellyfin API key", "secret", required=True, restart=True,
              help="Jellyfin > Dashboard > API Keys. 32 hex characters, no trailing ==."),
            F("SEERR_URL", "Seerr URL", "url", required=True, restart=True,
              placeholder="http://192.168.1.10:5055"),
            F("SEERR_API_KEY", "Seerr API key", "secret", restart=True,
              help="Seerr > Settings > General > API Key. Needed to see which season was "
                   "requested; without it Cascade falls back to Season 1."),
            F("SABNZBD_URL", "SABnzbd URL", "url", restart=True, placeholder="http://192.168.1.10:8080",
              help="Optional. Needed for download priority boosts."),
            F("SABNZBD_API_KEY", "SABnzbd API key", "secret", restart=True,
              help="SABnzbd > Config > General > API Key."),
            F("MAINTAINERR_URL", "Maintainerr URL", "url", placeholder="http://192.168.1.10:6246",
              help="Optional, no key needed. After a star or heart changes what stays, Cascade "
                   "runs Maintainerr's rules at once."),
            F("SEERR_USER_ID", "Seerr user ID", "int", min=0, advanced=True,
              help="Numeric Seerr user that discovery requests are attributed to "
                   "(/settings/users/16/edit means ID 16). Empty = the API key's owner."),
        ],
    },
    {
        "id": "trakt", "nav": "system", "title": "Trakt account",
        "intro": "The account whose lists and history are read, and whose stars count.",
        "panels": ["trakt"], "panels_after": [],
        "fields": [
            F("TRAKT_CLIENT_ID", "Trakt client ID", "secret",
              help="Create an app at https://developer.trakt.tv/apps, or open the one you have there."),
            F("TRAKT_CLIENT_SECRET", "Trakt client secret", "secret",
              help="Only if your app has one. It is on the same page as the client ID."),
        ],
    },
    {
        "id": "scheduler", "nav": "system", "title": "Schedule and safety",
        "intro": "The general dry run, how often Cascade looks, and the Sonarr webhook listener.",
        "panels": [], "panels_after": [],
        "fields": [
            F("DRY_RUN", "Dry run", "bool", "false", restart=True,
              help="Log what would happen without changing Sonarr, Radarr, Seerr or SABnzbd. "
                   "While on, nothing is requested or unlocked."),
            F("RUN_INTERVAL_MINUTES", "Poll interval (minutes)", "int", "15", min=1, restart=True,
              help="How often the backup poll runs. Webhooks handle new series instantly; "
                   "the poll catches anything they miss."),
            F("PLAYBACK_CHECK_INTERVAL", "Playback check interval (seconds)", "int", "45", min=5, restart=True,
              help="How often Jellyfin is checked for somebody starting an episode of a season that "
                   "waits for its first play."),
            F("RUN_CATCHUP_ON_START", "Run catch-up on start", "bool", "false", restart=True,
              help="Bulk-import series Cascade isn't tracking yet every time the container starts."),
            F("WEBHOOK_SECRET", "Webhook secret", "secret", restart=True,
              help="Required for Sonarr webhooks. A long random string; put the same value in "
                   "Sonarr > Settings > Connect > Webhook > Password. Unset = webhooks are "
                   "refused and new series wait for the poll."),
            F("LOG_LEVEL", "Log level", "select", "INFO", restart=True,
              choices=["DEBUG", "INFO", "WARNING", "ERROR"]),
            F("SCRIPT_TIMEOUT_MINUTES", "Poll run timeout (minutes)", "int", "30", min=1, restart=True,
              advanced=True, help="A poll or webhook run is stopped after this long."),
            F("TRAKT_SCRIPT_TIMEOUT", "Discovery run timeout (seconds)", "int", "300", min=30, restart=True,
              advanced=True,
              help="A discovery run is stopped after this long. With AI discovery on, keep it "
                   "at least the AI timeout + 120 (600 for the default AI timeout)."),
            F("MAX_WEBHOOK_CONNECTIONS", "Max webhook connections", "int", "8", min=2, restart=True,
              advanced=True, help="Concurrent connections the webhook listener accepts."),
            F("MAX_PENDING_WEBHOOKS", "Max pending webhooks", "int", "50", min=1, restart=True,
              advanced=True, help="Series allowed to queue for a worker before the listener answers 503."),
            F("WEBHOOK_PORT", "Webhook port", "int", "9191", readonly=True, advanced=True,
              help="Part of the container's port mapping: change it in .env / the Unraid "
                   "template and recreate the container."),
            F("WEBUI_PORT", "Web GUI port", "int", "9292", readonly=True, advanced=True,
              help="Part of the container's port mapping: change it in .env / the Unraid "
                   "template and recreate the container."),
        ],
    },
    {
        "id": "alerts", "nav": "system", "title": "Alerts",
        "intro": "Sent when Trakt needs a new sign-in, the database can't be written, AI "
                 "discovery or the favorites job fails, or something stops without a word: no "
                 "discovery run, a service that doesn't answer, a playback check that hangs. "
                 "Webhook and email are independent; configure either, both or neither.",
        "panels": [], "panels_after": [],
        "fields": [
            F("ALERT_WEBHOOK_URL", "Alert webhook URL", "secret",
              help="Discord, Slack or ntfy.sh webhook URL."),
            F("ALERT_EMAIL_TO", "Email to", "text"),
            F("ALERT_EMAIL_FROM", "Email from", "text"),
            F("ALERT_EMAIL_SUBJECT_PREFIX", "Subject prefix", "text", "[Cascade Media Alert]"),
            F("SMTP_HOST", "SMTP host", "text", placeholder="smtp.gmail.com"),
            F("SMTP_PORT", "SMTP port", "int", "587", min=1, max=65535),
            F("SMTP_USER", "SMTP user", "text"),
            F("SMTP_PASS", "SMTP password", "secret",
              help="For Gmail, an App Password (needs 2FA)."),
            F("SMTP_USE_TLS", "Use TLS", "bool", "true", blank="default"),
        ],
    },
]

FIELDS = {f["key"]: f for s in SECTIONS for f in s["fields"]}

MAX_VALUE_LENGTH = 2000
# The tag of a title that may leave early (keep.LEAVE_TAG); the other one protects.
LEAVE_TAG = "leave-early"


def normalize(field, value):
    """Canonical stored form of a submitted value."""
    value = value.strip()
    if field["type"] in ("bool", "mode"):
        return value.lower()
    if field["type"] == "list":
        return ",".join(p.strip() for p in value.split(",") if p.strip())
    return value


def validate(field, value):
    """Return an error message for `value` (already normalized), or None."""
    if len(value) > MAX_VALUE_LENGTH:
        return f"Too long (max {MAX_VALUE_LENGTH} characters)."
    if any(c in value for c in "\r\n\x00"):
        return "Must be a single line."
    kind = field["type"]
    if value == "":
        # Empty is always storable: it means "unset" to the app.
        return None
    if kind == "url":
        if not re.match(r"^https?://[^\s/]+", value):
            return "Must start with http:// or https://."
    elif kind in ("int", "float"):
        try:
            number = int(value) if kind == "int" else float(value)
        except ValueError:
            return "Must be a whole number." if kind == "int" else "Must be a number."
        if number != number or number in (float("inf"), float("-inf")):
            return "Must be a number."
        if "min" in field and number < field["min"]:
            return f"Must be at least {field['min']}."
        if "max" in field and number > field["max"]:
            return f"Must be at most {field['max']}."
    elif kind == "bool":
        if value not in ("true", "false"):
            return "Must be true or false."
    elif kind == "select":
        if value not in field["choices"]:
            return "Choose one of: " + ", ".join(field["choices"]) + "."
    elif kind == "mode":
        if value not in MODES:
            return "Choose off, dry-run or on."
    elif kind == "time":
        m = re.match(r"^(\d{1,2}):(\d{2})$", value)
        if not m or int(m.group(1)) > 23 or int(m.group(2)) > 59:
            return "Use 24-hour HH:MM, e.g. 03:30."
    if field.get("pattern") and not re.match(field["pattern"], value):
        return field.get("pattern_hint", "Not in the expected format.")
    if field.get("validator") == "tz":
        try:
            ZoneInfo(value)
        except Exception:
            return "Not a known IANA timezone (e.g. America/Chicago)."
    return None


def cross_check(value, changed):
    """Rules over several settings, or against the rest of the program.

    value(key) is what the setting would be after this save, `changed` the keys
    that would change. Only these are judged, so an old mistake does not stand in
    the way of an unrelated change. Returns {key: message}."""
    errors = {}
    if "FAVORITES_TAG" in changed and value("FAVORITES_TAG").lower() == LEAVE_TAG:
        errors["FAVORITES_TAG"] = f"'{LEAVE_TAG}' is the tag that lets a title go. Choose another word."
    elif "FAVORITES_TAG" in changed and re.match(r"\d+-", value("FAVORITES_TAG")):
        errors["FAVORITES_TAG"] = "A number and a dash first is how Seerr marks who asked for a title. Choose another word."
    return errors
