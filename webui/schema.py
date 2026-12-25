"""Catalogue of every setting the web GUI can show or edit.

This is the GUI's single source of truth: one entry per environment variable,
grouped into the sections the page renders. tests/test_webui.py fails if a
variable is added to .env.example without an entry here (or in COMPOSE_ONLY),
so the GUI can't silently fall behind the documented configuration.
tests/test_docs_sync.py compares names and defaults with the README, the Unraid
template and SYSTEM_DOCUMENTATION.md.

Field types: url, secret, text, int, float, bool, select, list, time.
`restart=True` marks settings the long-running scheduler process reads (its own
schedule, or the in-process playback monitor) — they apply after a restart.
Everything else is read fresh by each poll / discovery run.
"""

import re
from zoneinfo import ZoneInfo

# In .env.example but consumed by docker compose itself, not by the app — they
# shape the container (volume mapping) and can't be changed from inside it.
COMPOSE_ONLY = frozenset({"DATA_DIR"})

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
    field.update(extra)
    return field


SECTIONS = [
    {
        "id": "connections", "title": "Connections",
        "intro": "The services Cascade talks to. Use the container name when a service "
                 "shares this container's Docker network, otherwise the server's IP and port.",
        "fields": [
            F("SONARR_URL", "Sonarr URL", "url", required=True, restart=True,
              placeholder="http://192.168.1.10:8989"),
            F("SONARR_API_KEY", "Sonarr API key", "secret", required=True, restart=True,
              help="Sonarr > Settings > General > API Key."),
            F("RADARR_URL", "Radarr URL", "url", restart=True, placeholder="http://192.168.1.10:7878",
              help="Optional. Used to auto-import movies stuck on \"matched by ID\", by the "
                   "favorites job, and to tell the AI which movies you already have."),
            F("RADARR_API_KEY", "Radarr API key", "secret", restart=True,
              help="Radarr > Settings > General > API Key. Leave unset to skip Radarr entirely."),
            F("JELLYFIN_URL", "Jellyfin URL", "url", required=True, restart=True,
              placeholder="http://192.168.1.10:8096"),
            F("JELLYFIN_API_KEY", "Jellyfin API key", "secret", required=True, restart=True,
              help="Jellyfin > Dashboard > API Keys. 32 hex characters, no trailing ==."),
            F("JELLYFIN_USER_IDS", "Jellyfin user IDs", "list", required=True, restart=True,
              help="Users whose watching unlocks seasons. Must be user UUIDs, not display names: "
                   "Dashboard > Users > click a user, the ID is in the page URL."),
            F("SEERR_URL", "Seerr URL", "url", required=True, restart=True,
              placeholder="http://192.168.1.10:5055"),
            F("SEERR_API_KEY", "Seerr API key", "secret", restart=True,
              help="Seerr > Settings > General > API Key. Needed to see which season was "
                   "requested; without it Cascade falls back to Season 1."),
            F("SEERR_USER_ID", "Seerr user ID", "int", min=0,
              help="Numeric Seerr user that discovery requests are attributed to "
                   "(/settings/users/16/edit means ID 16). Empty = the API key's owner."),
            F("SABNZBD_URL", "SABnzbd URL", "url", restart=True, placeholder="http://192.168.1.10:8080",
              help="Optional. Needed for download priority boosts."),
            F("SABNZBD_API_KEY", "SABnzbd API key", "secret", restart=True,
              help="SABnzbd > Config > General > API Key."),
            F("MAINTAINERR_URL", "Maintainerr URL", "url", placeholder="http://192.168.1.10:6246",
              help="Optional, no key needed. After a star or heart changes what stays, Cascade "
                   "runs Maintainerr's rules at once."),
        ],
    },
    {
        "id": "cascade", "title": "Cascade behaviour",
        "intro": "How seasons unlock as people watch, and how downloads are prioritised.",
        "fields": [
            F("WATCH_THRESHOLD", "Watch threshold", "float", "0.75", min=0, max=1, restart=True,
              help="Share of a season that must be watched before the next one unlocks "
                   "(0.75 = 75%)."),
            F("NEW_SERIES_LOOKBACK_HOURS", "New series lookback (hours)", "int", "48", min=1, restart=True,
              help="How far back each poll looks for newly added series."),
            F("INPROGRESS_BOOST_WINDOW_DAYS", "In-progress boost window (days)", "int", "7", min=0, restart=True,
              help="A new episode of a season someone played within this many days is bumped "
                   "to High priority in SABnzbd. 0 turns the boost off."),
            F("SABNZBD_QUEUE_WAIT_SECONDS", "SABnzbd queue wait (seconds)", "int", "120", min=0, restart=True,
              help="How long to wait for a grabbed episode to appear in SABnzbd's queue "
                   "before giving up on prioritising it."),
            F("AUTO_IMPORT_BLOCKED", "Auto-import \"matched by ID\" blocks", "bool", "true", restart=True,
              help="Resolve Sonarr/Radarr \"matched by ID, manual import required\" blocks "
                   "automatically. Files the *arr itself rejected are never forced."),
            F("DRY_RUN", "Dry run", "bool", "false", restart=True,
              help="Log what would happen without changing Sonarr, Radarr, Seerr or SABnzbd. "
                   "While on, nothing is requested or unlocked."),
        ],
    },
    {
        "id": "scheduler", "title": "Scheduler & webhook",
        "intro": "The long-running loop: polling, playback checks, and the Sonarr webhook listener.",
        "fields": [
            F("RUN_INTERVAL_MINUTES", "Poll interval (minutes)", "int", "15", min=1, restart=True,
              help="How often the backup poll runs. Webhooks handle new series instantly; "
                   "the poll catches anything they miss."),
            F("PLAYBACK_CHECK_INTERVAL", "Playback check interval (seconds)", "int", "45", min=5, restart=True,
              help="How often Jellyfin is checked for someone starting a preview episode."),
            F("RUN_CATCHUP_ON_START", "Run catch-up on start", "bool", "false", restart=True,
              help="Bulk-import series Cascade isn't tracking yet every time the container starts."),
            F("WEBHOOK_SECRET", "Webhook secret", "secret", restart=True,
              help="Required for Sonarr webhooks. A long random string; put the same value in "
                   "Sonarr > Settings > Connect > Webhook > Password. Unset = webhooks are "
                   "refused and new series wait for the poll."),
            F("MAX_WEBHOOK_CONNECTIONS", "Max webhook connections", "int", "8", min=2, restart=True,
              advanced=True, help="Concurrent connections the webhook listener accepts."),
            F("MAX_PENDING_WEBHOOKS", "Max pending webhooks", "int", "50", min=1, restart=True,
              advanced=True, help="Series allowed to queue for a worker before the listener answers 503."),
            F("SCRIPT_TIMEOUT_MINUTES", "Poll run timeout (minutes)", "int", "30", min=1, restart=True,
              advanced=True, help="A poll or webhook run is stopped after this long."),
            F("TRAKT_SCRIPT_TIMEOUT", "Discovery run timeout (seconds)", "int", "300", min=30, restart=True,
              advanced=True,
              help="A discovery run is stopped after this long. With AI discovery on, keep it "
                   "at least the AI timeout + 120 (600 for the default AI timeout)."),
            F("LOG_LEVEL", "Log level", "select", "INFO", restart=True,
              choices=["DEBUG", "INFO", "WARNING", "ERROR"]),
            F("WEBHOOK_PORT", "Webhook port", "int", "9191", readonly=True,
              help="Part of the container's port mapping: change it in .env / the Unraid "
                   "template and recreate the container."),
            F("WEBUI_PORT", "Web GUI port", "int", "9292", readonly=True,
              help="Part of the container's port mapping: change it in .env / the Unraid "
                   "template and recreate the container."),
        ],
    },
    {
        "id": "discovery", "title": "Trakt discovery",
        "intro": "Daily discovery of new shows and movies from Trakt lists, requested through Seerr.",
        "fields": [
            F("TRAKT_DISCOVERY_ENABLED", "Enable discovery", "bool", "false", restart=True),
            F("TRAKT_CLIENT_ID", "Trakt client ID", "secret",
              help="Create an app at https://developer.trakt.tv/apps, or open the one you have there."),
            F("TRAKT_CLIENT_SECRET", "Trakt client secret", "secret",
              help="Only if your app has one. It is on the same page as the client ID."),
            F("TRAKT_DISCOVERY_TIME", "Daily run time", "time", "00:00", restart=True,
              help="24-hour HH:MM, in the timezone below."),
            F("TRAKT_DISCOVERY_TZ", "Timezone", "text", "UTC", restart=True, validator="tz",
              placeholder="America/Chicago", help="IANA timezone name, e.g. America/New_York."),
            F("TRAKT_DISCOVER_SHOWS", "Discover shows", "bool", "true"),
            F("TRAKT_DISCOVER_MOVIES", "Discover movies", "bool", "true"),
            F("TRAKT_LISTS", "Lists to pull from", "list",
              "recommended,watchlist,trending,popular,anticipated", suggest=TRAKT_LIST_NAMES,
              help="Processed in this order, so earlier lists get first claim on the request "
                   "budget. Add \"ai\" (usually first) to turn on AI discovery."),
            F("TRAKT_ITEMS_PER_LIST", "Items fetched per list", "int", "20", min=1),
            F("TRAKT_MAX_REQUESTS_PER_CYCLE", "Max requests per run", "int", "10", min=0,
              help="Split evenly between shows and movies while both limits below are 0."),
            F("TRAKT_MAX_SHOW_REQUESTS", "Max show requests per run", "int", "0", min=0,
              help="0 = no own limit: half of the overall maximum, or all of it if only the "
                   "movie limit is set."),
            F("TRAKT_MAX_MOVIE_REQUESTS", "Max movie requests per run", "int", "0", min=0,
              help="0 = no own limit: half of the overall maximum, or all of it if only the "
                   "show limit is set."),
            F("TRAKT_SEERR_RECHECK_DAYS", "Re-check owned titles after (days)", "int", "365", min=0,
              help="Titles skipped because Seerr already had them are reconsidered after this "
                   "long, so content an auto-deleter removed can come back. 0 = never."),
            F("TRAKT_CROSS_LIST_PRIORITY", "Cross-list priority", "bool", "true",
              help="Handle titles that appear on both a personal list and a popularity list first."),
            F("TRAKT_CROSS_LIST_SOURCES", "Personal-signal lists", "list", "recommended,watchlist",
              suggest=TRAKT_LIST_NAMES),
            F("TRAKT_CROSS_LIST_TARGETS", "Popularity-signal lists", "list", "trending",
              suggest=TRAKT_LIST_NAMES),
        ],
    },
    {
        "id": "filters", "title": "Discovery filters",
        "intro": "What a discovered title must pass before it is requested. Empty means no filter.",
        "fields": [
            F("TRAKT_MIN_RATING", "Minimum Trakt rating", "float", "7.0", min=0, max=10),
            F("TRAKT_MIN_VOTES", "Minimum Trakt votes", "int", "100", min=0),
            F("TRAKT_YEARS", "Release years", "text", pattern=r"^\d{4}-\d{4}$",
              pattern_hint="Use MIN-MAX, e.g. 2020-2026.", placeholder="2020-2026"),
            F("TRAKT_LANGUAGES", "Languages", "list", "en",
              help="ISO 639-1 codes. This is Trakt's metadata language; \"Original language\" "
                   "under TMDB filters is the more accurate one."),
            F("TRAKT_GENRES", "Only these genres", "list", suggest=GENRES),
            F("TRAKT_EXCLUDE_GENRES", "Exclude genres", "list", suggest=GENRES),
            F("FILTER_CONTENT_RATINGS", "Only these content ratings", "list",
              suggest=TV_RATINGS + MOVIE_RATINGS),
            F("FILTER_EXCLUDE_CONTENT_RATINGS", "Exclude content ratings", "list",
              suggest=TV_RATINGS + MOVIE_RATINGS),
            F("TRAKT_PREMIUM_BYPASS_ENABLED", "Premium bypass", "bool", "true",
              help="Let highly rated titles from the lists below skip the year and/or "
                   "show-status filters. The minimum rating above still applies."),
            F("TRAKT_PREMIUM_BYPASS_MIN_RATING", "Bypass minimum rating", "float", "8.0", min=0, max=10),
            F("TRAKT_PREMIUM_BYPASS_LISTS", "Bypass lists", "list", "recommended,watchlist",
              suggest=TRAKT_LIST_NAMES),
            F("TRAKT_PREMIUM_BYPASS_FILTERS", "Filters that can be bypassed", "list", "year,status",
              suggest=["year", "status"]),
        ],
    },
    {
        "id": "tmdb", "title": "TMDB filters",
        "intro": "Optional extra filters that need a free TMDB API key. Network and provider "
                 "names are case-sensitive and must match TMDB exactly.",
        "fields": [
            F("TMDB_API_KEY", "TMDB API key", "secret",
              help="themoviedb.org > Settings > API."),
            F("TMDB_ORIGINAL_LANGUAGE", "Original language", "list",
              suggest=["en", "ko", "ja", "fr", "de", "es", "pt", "zh"],
              help="Production language (ISO 639-1). Applies to shows and movies."),
            F("TMDB_MAX_EPISODES", "Max episodes", "int", "0", min=0, help="0 = no limit."),
            F("TMDB_MAX_SEASONS", "Max seasons", "int", "0", min=0, help="0 = no limit."),
            F("TMDB_ALLOWED_SHOW_STATUS", "Only these show statuses", "list",
              suggest=["Returning Series", "Planned", "In Production", "Ended", "Canceled", "Pilot"]),
            F("TMDB_EXCLUDE_SHOW_TYPES", "Exclude show types", "list",
              suggest=["Scripted", "Miniseries", "Documentary", "Reality", "News", "Talk Show"]),
            F("TMDB_DISALLOWED_PROVIDERS", "Skip shows streaming on", "list", suggest=PROVIDERS,
              help="Recommended over the network filters: uses who actually streams the show "
                   "in your region. Shows only. Matches the start of the provider name."),
            F("TMDB_PROVIDER_REGION", "Provider region", "text", "US", pattern=r"^[A-Za-z]{2}$",
              pattern_hint="Use a two-letter country code, e.g. US."),
            F("TMDB_ALLOWED_NETWORKS", "Only these networks", "list", suggest=NETWORKS),
            F("TMDB_DISALLOWED_NETWORKS", "Exclude networks", "list", suggest=NETWORKS,
              help="Shows only. Checks the network that made the show, not who streams it."),
        ],
    },
    {
        "id": "ai", "title": "AI discovery",
        "intro": "Gemini nominates titles from your watch history and what is trending; every "
                 "filter still applies. Turn it on by adding \"ai\" to the Trakt lists. Each "
                 "run sends your watch history and library titles to Google.",
        "fields": [
            F("GEMINI_API_KEY", "Gemini API key", "secret",
              help="aistudio.google.com/apikey. On the free tier Google may retain prompts."),
            F("AI_MODEL", "Model", "text", "gemini-flash-latest"),
            F("AI_WEB_SEARCH", "Ground with Google Search", "bool", "true",
              help="Lets the model see what is trending this week. One grounded call per run."),
            F("AI_HISTORY_ITEMS", "Watch-history items sent", "int", "50", min=0,
              help="Per type (shows and movies)."),
            F("AI_SUGGESTIONS_MULTIPLIER", "Candidates multiplier", "int", "3", min=1,
              help="Candidates requested, as a multiple of the per-type request limit."),
            F("AI_TIMEOUT_SECONDS", "AI timeout (seconds)", "int", "300", min=10,
              help="Keep the discovery run timeout at least 120 seconds above this."),
            F("AI_MIN_RATING", "AI minimum rating", "float", min=0, max=10,
              help="Empty = same as the Trakt minimum rating. Lower it (e.g. 6.5) to let "
                   "brand-new titles through."),
            F("AI_MIN_VOTES", "AI minimum votes", "int", min=0,
              help="Empty = same as the Trakt minimum votes. New titles lag on votes; 20 is "
                   "a reasonable relaxed value."),
            F("AI_PROFILE", "Statistical taste profile", "bool", "false",
              help="Adds locally computed taste statistics to the prompt."),
            F("AI_PROFILE_JELLYFIN_USER", "Whose Trakt account this is", "text",
              help="Jellyfin name or ID of the person behind the Trakt sign-in. Their plays feed "
                   "the taste profile, and a low star takes off only their heart. Empty = nobody."),
            F("AI_PROFILE_HALF_LIFE_DAYS", "Recency half-life (days)", "int", "90", min=1,
              help="A watch this many days ago counts half as much as one today."),
        ],
    },
    {
        "id": "favorites", "title": "Favorites",
        "intro": "Heart a title in Jellyfin (web page or phone app) to protect it from cleanup "
                 "tools and, for a movie, upgrade its quality. Needs Radarr under Connections. "
                 "Each title is handled once; what a removed heart or a star does is set "
                 "under What stays.",
        "fields": [
            F("FAVORITES_ENABLED", "Enable favorites job", "bool", "false", restart=True),
            F("FAVORITES_DRY_RUN", "Favorites dry run", "bool", "true", restart=True,
              help="Only log what would be done. Turn the job on with this left on first, "
                   "read the log, then switch it off to go live."),
            F("FAVORITES_FROM_PROFILE", "Upgrade movies from profile", "text", restart=True,
              placeholder="Auto - WEB 2160p",
              help="Radarr quality profile name, exactly as shown in Radarr > Settings > "
                   "Profiles. A hearted movie on this profile is upgraded; on any other "
                   "profile it is only tagged."),
            F("FAVORITES_TO_PROFILE", "Upgrade movies to profile", "text", restart=True,
              placeholder="Remux + WEB 1080p/2160p",
              help="Radarr quality profile name the movie is moved to."),
            F("FAVORITES_TAG", "Tag", "text", "favorites", restart=True, pattern=r"^[a-z0-9-]+$",
              pattern_hint="Lowercase letters, numbers and dashes only.",
              help="Written to Radarr and Sonarr (created if missing). Make your cleanup tool "
                   "(e.g. Maintainerr) skip titles with this tag. If you rename it while \"What stays\" "
                   "is on, every title with the old tag gets the new one as well. It must not look "
                   "like a request tag of Seerr then (a number and a dash first)."),
            F("FAVORITES_TAG_SERIES", "Tag hearted shows too", "bool", "true", restart=True,
              help="Off = movies only. TV quality is never changed either way. A show kept by \"What "
                   "stays\" gets the tag in any case."),
            F("FAVORITES_SAB_PRIORITY", "Upgrade download priority", "select", "high", restart=True,
              choices=["low", "normal", "high", "force"],
              help="SABnzbd priority for an upgraded movie's download. Normal leaves it alone."),
            F("FAVORITES_CHECK_INTERVAL_SECONDS", "Check interval (seconds)", "int", "45", min=5,
              restart=True,
              help="How often to look for new hearts. It rides on the playback check, so "
                   "values below that interval have no extra effect."),
            F("FAVORITES_JELLYFIN_USER_IDS", "Jellyfin user IDs", "list", restart=True,
              help="Whose hearts count (user UUIDs). Empty = the same users as under Connections."),
        ],
    },
    {
        "id": "keep", "title": "What stays",
        "intro": "Stars on Trakt (or in Infuse) and hearts in Jellyfin decide which titles your "
                 "cleanup tool may remove. The newest one wins. Uses the profiles and the tag "
                 "under Favorites. Thumbs from streaming apps never count, and stars given "
                 "before you switch this on do nothing.",
        "fields": [
            F("KEEP_MODE", "Stars and removed hearts", "select", "off", choices=["off", "dry-run", "on"],
              help="Start with dry-run and read the log. On: a high star keeps a title, a low one "
                   "lets it go early, and a heart you take off ends its protection."),
            F("KEEP_STAR_THRESHOLD", "Stars that keep a title", "select", "off",
              choices=["off"] + [str(n) for n in range(1, 11)],
              help="This many stars or more keep a title; fewer let it go early. Off = stars do nothing."),
            F("KEEP_MANAGE_PROFILES", "Keep every film on the right profile", "bool", "false",
              help="Films with a Remux file or a favorites tag go to the \"to\" profile, all others "
                   "to the \"from\" profile. Films on any other profile are left alone."),
        ],
    },
    {
        "id": "alerts", "title": "Alerts",
        "intro": "Sent when Trakt needs a new sign-in, the database can't be written, AI "
                 "discovery or the favorites job fails, or something stops without a word: no "
                 "discovery run, a service that doesn't answer, a playback check that hangs. "
                 "Webhook and email are independent; configure either, both or neither.",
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
            F("SMTP_USE_TLS", "Use TLS", "bool", "true"),
        ],
    },
]

FIELDS = {f["key"]: f for s in SECTIONS for f in s["fields"]}

MAX_VALUE_LENGTH = 2000


def normalize(field, value):
    """Canonical stored form of a submitted value."""
    value = value.strip()
    if field["type"] == "bool":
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
