# Media Automation for Unraid

Stop managing your media server manually. This system keeps your library stocked and your storage lean — automatically.

**It discovers content for you.** Connects to Trakt to pull in trending, popular, and personalised recommendations for both TV shows and movies, then requests them through Seerr without any intervention. A multi-stage filter pipeline (rating, votes, year, genre, show status, episode count) ensures only quality content makes it through — and high-rated classics on your watchlist won't get silently dropped just because they're older or finished airing.

**It downloads only what you'll actually watch.** For TV shows, only the requested season is downloaded, or just its first few episodes if you choose that. Every other season gets Episode 1 as a preview. As people watch, the rest follows in the background: press Play and the missing episodes of that season move to the top of the SABnzbd queue. For movies, Seerr handles the full download as usual — discovery just removes the need to go looking for them yourself.

## How It Works

### When someone requests a show in Seerr

1. Seerr tells Sonarr to add the series (Sonarr monitors ALL episodes by default)
2. This script intercepts the Sonarr webhook and immediately fixes the monitoring. How much is downloaded depends on `NEW_SHOW_FIRST_EPISODES`:

   | | `0` (default) | A number, for example `2` |
   |---|---|---|
   | **Requested season(s)** | All episodes | The first 2, plus the last one with `NEW_SHOW_LAST_EPISODE=true` |
   | **Every other season** | Episode 1 (as a preview) | Episode 1, or nothing with `NEW_SHOW_PREVIEWS=false` |
3. Unwanted downloads already queued in SABnzbd are automatically cancelled

### New shows that start small

*(v1.16.0+)* Off by default. Many seasons are downloaded and never opened. With `NEW_SHOW_FIRST_EPISODES` above 0, every new show starts with a few episodes, also one that somebody asked for by hand, and the rest of a season comes when somebody presses Play.

The page **New shows and seasons** of the [Web GUI](#web-gui) shows in one sentence what your choice means, and has two buttons that fill it in. For a show with 3 seasons of 8 episodes:

| Button | Starts with | Episodes |
|---|---|---|
| **First 2 episodes** | Episodes 1 and 2 of season 1, episode 1 of seasons 2 and 3 | 4 of 24 |
| **First 4 and the last one** | Episodes 1 to 4 and 8 of season 1, episode 1 of seasons 2 and 3 | 7 of 24 |

**What fetches the rest** (`NEW_SHOW_REST_TRIGGER`), always for that one season and by any user in `JELLYFIN_USER_IDS`:

- `play` (default): any episode is started, even for a few seconds. A play too short for the check every 45 seconds is found in Jellyfin's activity log at the next poll.
- `last-start`: the last of the first episodes is started. A season that has only its preview is fetched when the preview is started.
- `watched`: one episode is finished. This is noticed at the next poll.

Switching the season on in Sonarr, or asking for it again in Seerr, also fetches all of it, at the first poll once the show has been set up for 10 minutes.

**Good to know**

- **Shows that are set up already stay as they are.** A change of the number counts from the next new show on, without a restart.
- **A short season that is over** and has no more episodes than your choice is simply complete.
- **A running season:** first episodes that are announced later are added by themselves. After the first Play, new episodes arrive as they air.
- **A new season** of a show that started small gets a preview of episode 1 instead of arriving whole (nothing with `NEW_SHOW_PREVIEWS=false`).
- **While a season waits, an episode you delete is not fetched again.**
- **Plays from before the show was set up don't count,** not even for the 75% rule below. Neither does what you mark as watched in one go: three or more shows, or two or more seasons of such a show, within two minutes. Press Play to open a season. With the trigger `watched`, an episode you start within two minutes of marking others counts as marked too.
- **If nobody had the first episodes,** they are searched again after 3, 12 and 24 hours and then daily, for a week. A season so short that it was fetched whole is searched only once.
- **If more than 3 shows have waiting seasons switched on in Sonarr at once,** that looks like an accident: nothing is fetched and you get one [alert](#alerts).
- The command [`list`](#list-all-processed-series) shows which seasons wait and which are being fetched.

### As people watch

The script polls Jellyfin every 15 minutes and checks watch progress for each configured user. When someone watches **75% or more** of a season's aired episodes, the next season is automatically unlocked (all episodes monitored + search triggered), with **High priority** in SABnzbd. As soon as somebody presses Play in it, what is still missing gets the priority of `NEW_SHOW_REST_PRIORITY`, if that is higher (not with the trigger `watched`). Having watched the preview (Episode 1) of a locked season fetches the whole of that season, like starting it does.

### When someone starts playing a preview episode

Every 45 seconds, the script checks Jellyfin's active sessions. If a user starts **Episode 1** of a season that only has the preview, or an episode of a season that [started small](#new-shows-that-start-small), the rest of that season is switched on and searched at once.

Its downloads get the priority `NEW_SHOW_REST_PRIORITY`, for older shows too:

- `force` (default): they go to the top of the SABnzbd queue in the order they will be watched. Start episode 5 of 8 and you get 6, 7, 8, then the earlier ones that are missing. If two people start two shows, their episodes take turns. **Force also downloads while SABnzbd is paused or over its quota.** To stop one of these downloads, pause that download itself; a lower priority set by hand does not last. While SABnzbd stands still because its disk is full, nothing new is forced and you get one alert.
- `high` or `normal`: the downloads are only raised to that priority and never put in order. SABnzbd's pause and quota apply.

What does not arrive is looked for again, less and less often, for 7 days.

### "All seasons" requests

If someone requests every season of a show, the script treats it as a request for **Season 1**, with Episode 1 of the rest. This prevents downloading 15 seasons of a show nobody has started watching yet.

### In-progress weekly priority boost

When a new episode arrives for a season someone has been actively watching, it jumps the queue. On each polling cycle the script checks recent Jellyfin play activity: if the most-recent play of a season falls within `INPROGRESS_BOOST_WINDOW_DAYS` (default `7`), any newly grabbed episode of that season is bumped to **High priority** in SABnzbd so the next episode of a show you're mid-watch on doesn't sit behind bulk back-catalog downloads. Set `INPROGRESS_BOOST_WINDOW_DAYS=0` to disable.

### Matched-by-ID auto-import

Sonarr and Radarr sometimes park a perfectly good download in the queue with **"matched by ID — Manual Import required"**, waiting for a human to click Import. When `AUTO_IMPORT_BLOCKED` is `true` (the default), the script detects these blocked items each cycle and triggers the import automatically — Sonarr out of the box, and Radarr when `RADARR_URL`/`RADARR_API_KEY` are configured. Each instance is handled independently so a failure on one never blocks the other.

Safeguards (v1.11.0): a manual import bypasses the *arr's own import checks, so the script never forces through a file the *arr itself rejected (Sample, "Not an upgrade", not in the grabbed release, …), skips sample files, and skips the whole download if two files would map to the same movie or episode (one would silently replace the other). Each download is imported once per cycle, even when Sonarr lists a season pack once per episode, and only the *arr's own "matched to series/movie by ID" message triggers it — never the release name. Run with `DRY_RUN=true` to see exactly which files would be imported.

### No repeats, clean queue

Off by default (`QUEUE_GUARD`). It looks at the queues of Radarr and Sonarr about once a minute and takes two kinds of downloads out:

- **Repeats.** Radarr and Sonarr sometimes grab a release that they imported before for the same film or episode, delete it as an "upgrade" of itself and start again. The second download of the same release is stopped, also when it comes through another indexer.
- **Refused downloads.** A finished download that is "not an upgrade" stays in the queue for ever and fills the disk. It goes after 60 minutes, if you have a file for the film or for every episode in it.

**Never touched:** what you picked by hand in Radarr or Sonarr, a title without a file, a season pack with an episode you don't have yet, and every download with another message, such as "Not enough free space". If something can't be read, nothing is removed.

**It forgets when you want the release again:** after you deleted the file, and once after a heart or a high star that came later. A removed release is on the blocklist of Radarr or Sonarr; that entry is taken back within a day, and for a film with a new heart or star right before the search for the better copy. Entries you made yourself stay.

**Brake:** after 5 removals within 24 hours it stops, sends an alert and only looks. Let it go on with the button on the page **Downloads** or with `resume`.

Start with `dry-run`: the page and the log show what it would remove.

```bash
docker exec cascade-media python -u /app/queue_guard.py status   # what was removed, what waits
docker exec cascade-media python -u /app/queue_guard.py resume   # let it go on after it has stopped
docker exec cascade-media python -u /app/queue_guard.py replay   # how many past downloads were repeats; only reads, takes a while
```

### Favorites: heart a title to protect it (and upgrade a movie)

Off by default. When a tracked user hearts something in Jellyfin (its web page or phone app; another player only counts if it saves favorites in Jellyfin), the favorites job acts on it within about a minute:

| You heart… | What happens |
|---|---|
| A movie on your `FAVORITES_FROM_PROFILE` quality profile | Radarr: moved to `FAVORITES_TO_PROFILE`, tagged `favorites`, set monitored, searched once. When the better release is grabbed — now, or later via Radarr's own RSS sync — its download is raised to **High priority** in SABnzbd. |
| A movie on any other profile (including one already on the "to" profile) | Tagged `favorites` only. |
| A show, or any season or episode of it | The whole series is tagged `favorites` in Sonarr. Quality is never changed and nothing is downloaded. |

A Jellyfin favorite is a per-user flag that Radarr, Sonarr and cleanup tools can't see. The tag is what makes it visible: make your cleanup tool skip it and a hearted title is never swept. In Maintainerr, add a rule section "tag is not `favorites`" to both the movie and the show rule; in Jellysweep, add it to `exclude_tags` under both movies and TV.

By itself this job never downgrades a movie, undoes nothing when a heart is removed, handles each title once (so moving a movie back by hand sticks) and leaves titles alone that aren't in Radarr/Sonarr (logged and skipped). If you want a removed heart or a low star to count too, turn on [What stays](#what-stays-stars-and-hearts).

**Turning it on safely**

1. Set `FAVORITES_ENABLED=true`, `FAVORITES_FROM_PROFILE` and `FAVORITES_TO_PROFILE` (profile names exactly as Radarr shows them), and leave `FAVORITES_DRY_RUN=true`. Recreate the container.
2. Run `validate` ([below](#validate--check-every-integration)) — it confirms both profiles exist and lists the tracked users.
3. Read the log: every current favorite appears once as `[DRY RUN] Would upgrade …` or `[DRY RUN] Would tag …`. Nothing has been changed.
4. Happy with the list? Set `FAVORITES_DRY_RUN=false` and recreate the container. **Every title in that list is then processed on the first pass**, so if you have many hearted movies on the "from" profile, that is many large downloads at once.

There is no built-in size budget — a Remux is commonly 50–80 GB. Limit usage in your download client if you need a cap.

```bash
# One pass right now (dry run forced, whatever the container is set to)
docker exec -e FAVORITES_DRY_RUN=true cascade-media python -u /app/favorites.py run

# What has been processed so far
docker exec cascade-media python -u /app/favorites.py status
```

Cost: an idle check is one small Jellyfin request per tracked user every `FAVORITES_CHECK_INTERVAL_SECONDS` (default 45). Radarr and Sonarr are only contacted when a new heart shows up. If no better release exists yet, the job does not keep searching — the movie simply stays monitored on the new profile and Radarr picks the release up through its normal RSS sync; the job keeps watching for that download for 30 days so it can still raise its priority.

### What stays: stars and hearts

Off by default (`KEEP_MODE`). A cleanup tool such as [Maintainerr](https://maintainerr.info) removes titles nobody watched. With this switched on, your stars and hearts decide which titles it may take. **The container never deletes media itself**; it only writes two tags, `favorites` and `leave-early`.

Stars are read from the connected Trakt account after every poll, so every 15 minutes by default (`RUN_INTERVAL_MINUTES`). Infuse sends its star ratings there, so a star given on the TV counts.

| What you do | Movie | Show |
|---|---|---|
| Heart it, or give it `KEEP_STAR_THRESHOLD` stars or more | Tagged `favorites`, moved to `FAVORITES_TO_PROFILE` and searched once | Tagged `favorites` |
| Give it fewer stars | Your heart and the `favorites` tag come off, `leave-early` goes on | The same |
| Take your heart off | That heart's protection ends, the file stays; the normal rules of your cleanup tool apply again | The same |

- **The newest one wins:** a high star after a low one keeps the title again.
- **Somebody else's heart always keeps a title,** whatever you rate it.
- **`leave-early` only goes on titles that the container or the star-giver asked for** (it compares Seerr's request tags). For a title of another person, or without a request tag, a low star only takes your own heart and the protection off.
- **A heart you take off** counts after two looks 10 minutes apart. If it was the account's only heart, or several go within an hour, the title stays protected until you confirm it.
- **A `favorites` tag you write or remove by hand** in Radarr or Sonarr counts too. It is noticed within 15 minutes, and a removed one stays off until a newer heart or star.
- **Thumbs from streaming apps never count.** Trakt stores them as 3, 7 or 10 at exactly midnight.
- **Stars given before you switched it on do nothing.** `python /app/keep.py old-stars` lists the titles with an old high star, so you can heart what should stay.
- **A heart Jellyfin can't identify** (the title has no TMDB or TVDB number there) can't protect the title in Radarr or Sonarr. A title of the same name does not leave early, but if the names differ, the heart protects nothing until you identify the title in Jellyfin. `validate` names it.
- **Renaming `FAVORITES_TAG`** while this is on writes the new tag to every title that carries the old one, also to those held back. The old tag stays on them until you delete it; only a title that is let go loses both. If you ever go back to an earlier name, delete that tag in Radarr and Sonarr first: a title that still carries it counts as tagged by hand. Give your cleanup tool the new name as well.
- **Brakes:** more than 10 titles that would leave within a day, several hearts that vanish at once, or more than 10 profile moves in one go are held back until you confirm them (**Let them go** on the page **Keeping titles**, or `keep.py confirm`), with one alert. Keeping a title is never held back.
- **What can't be read never counts as gone.** While an account in Jellyfin can't be read, nothing is released (a wrong ID in `FAVORITES_JELLYFIN_USER_IDS` counts as such). While Radarr or Sonarr can't be read, its titles stay as they are. While Seerr or `SEERR_USER_ID` can't be read, nothing leaves early. With a typing error in `KEEP_MODE` or `KEEP_STAR_THRESHOLD` nothing changes at all, and you get an alert. `validate` names all of these.

**Turning it on**

1. Set up the [favorites job](#favorites-heart-a-title-to-protect-it-and-upgrade-a-movie) first; the profiles and the tag come from there. While `FAVORITES_DRY_RUN` is true, this is a dry run as well.
2. Set "Whose Trakt account this is" (`AI_PROFILE_JELLYFIN_USER`) to your Jellyfin name. A low star takes off only this person's heart.
3. Choose `KEEP_STAR_THRESHOLD` and set `KEEP_MODE=dry-run`. The log and the page **Keeping titles** of the [Web GUI](#web-gui) list what would change, `python /app/keep.py preview` shows it at any time.
4. In Maintainerr, set `MAINTAINERR_URL` here and add the rules below. Then set `KEEP_MODE=on`.

```bash
docker exec cascade-media python -u /app/keep.py preview     # what it would do now (only reads)
docker exec cascade-media python -u /app/keep.py status      # what was decided, and what is held back
docker exec cascade-media python -u /app/keep.py old-stars   # titles with an old high star
docker exec cascade-media python -u /app/keep.py confirm     # let the held titles go
docker exec cascade-media python -u /app/keep.py undo        # take leave-early off everywhere
```

**Rules in Maintainerr.** Both sections go *before* the last ones that protect titles, because Maintainerr works through them from top to bottom. The first adds titles tagged `leave-early` that nobody played for 7 days:

| Section | Rule |
|---|---|
| Leave early (section operator **OR**) | Jellyfin, last play date (including unfinished), before 7 days |
| | OR Jellyfin, last play date (including unfinished), does not exist |
| | AND Radarr/Sonarr tags contain `leave-early` |
| Protected (section operator **AND**) | Radarr/Sonarr tags do not contain `favorites` |

After a tag changed, the container starts Maintainerr's rules at once, so that a heart on the last evening still saves a title. Don't add titles to Maintainerr's collection by hand: neither a heart nor a star can save those.

**Keeping films on the right profile** (`KEEP_MANAGE_PROFILES`). Films that have a Remux file or the `favorites` tag belong on `FAVORITES_TO_PROFILE`, all others on `FAVORITES_FROM_PROFILE`. The container checks this every 15 minutes, never touches a film on any other profile or one with a download on its way, and starts no search.

**Switching it off again:** set `KEEP_MODE=off` and run `keep.py undo`, otherwise Maintainerr still removes the titles tagged `leave-early`.

### How long the disks last

*(v1.18.0+)* The page **Storage estimator** answers one question: with this many new films and shows a week, when are the disks full? Move the sliders for the weekly numbers, the first episodes of a show, how long unopened titles stay and the space you want to keep free. It uses the real sizes of your library, the keep times of Maintainerr and what came in during the last 90 days.

It informs you and never stops a download. **Use these numbers** only fills in the settings for new shows, and you still have to save them. How long titles stay is changed in Maintainerr.

**What it assumes:** one of ten new titles gets opened and then stays two months longer. An opened show stays for good while it is still running, and with hearts on, an opened film counts as one with a heart, so its better copy stays for good. The month it names is a good estimate and not a promise: if more gets opened or kept, the disks are full earlier, and the further away the month is, the more.

It tells the container's own new titles apart by the request tag of `SEERR_USER_ID`. Without that number they are counted twice, and the page says so.

```bash
docker exec cascade-media python -u /app/estimator.py show --films 10 --shows 10 --first 2 --keep 180 --reserve 5
```

### Viewing log

*(v1.19.0+)* Trakt is a poor clock: a list you imported carries the minute of the import, and nothing says for how long something was played. So the container can keep its own log. On the page **People and viewing log** you tick whose history counts (`HISTORY_USERS`). Nobody is ticked at first, and then nothing is recorded.

- **What is recorded:** films and episodes that a ticked person plays in Jellyfin, with the minutes really watched, without pauses, and how far they got. Ten minutes count as opened, 80 % as finished.
- **Trakt** of the person behind the sign-in (`AI_PROFILE_JELLYFIN_USER`) is copied every hour, if that person is ticked. A play you delete on Trakt disappears here too.
- **One play counts once,** also when it arrives from Jellyfin and from Trakt. Titles that were marked in one go count as seen, but their date means nothing.
- **`DRY_RUN` does not stop the log.** It writes only to its own database.

Older plays can be brought in once. Every import can be repeated safely, and `--dry-run` only counts:

```bash
docker exec cascade-media python /app/viewing_log.py import trakt                      # also a button on the page
docker exec cascade-media python /app/viewing_log.py import jellyfin-log <person>      # Jellyfin's activity log
docker exec cascade-media python /app/viewing_log.py status                            # rows per person, source and month
```

`<person>` is the ID of the Jellyfin account. **Ask people before you tick them:** once the weekly picks of a later version are on, their history goes to the AI provider you chose. Taking a tick off stops the recording; this deletes what is there, after you have typed the ID again:

```bash
docker exec -it cascade-media python /app/viewing_log.py erase --person <id>
```

## Trakt Content Discovery

Automatically discovers trending, popular, and recommended content via the Trakt API and requests it through Seerr. TV shows request only Season 1 — the core automation's E01-preview logic handles progressive unlocking as people watch.

### What it monitors
- **Trending** — Currently most-watched shows and movies
- **Popular** — All-time most popular
- **Anticipated** — Most anticipated upcoming releases
- **Recommended** — Personalized recommendations based on your Trakt watch history
- **Watchlist** — Your Trakt watchlist
- **AI** *(optional)* — Gemini-powered picks matched to your watch history and current cross-platform streaming trends — see [AI-Powered Discovery](#ai-powered-discovery-gemini)

### Filtering pipeline
Each discovered item — including AI nominations — goes through these filters before being requested:
1. **Already discovered** — Skips items seen in previous cycles
2. **Already watched on Trakt** — Skips your complete watch history (import your Netflix/Amazon/etc. history to Trakt for best results)
3. **Rating threshold** — Skips items below `TRAKT_MIN_RATING` (default: 7.0)
4. **Vote threshold** — Skips items with fewer than `TRAKT_MIN_VOTES` (default: 100)
5. **Year filter** — Skips items outside `TRAKT_YEARS` range (backup for API-level filter that some list types ignore)
6. **Genre exclusion** — Skips items matching `TRAKT_EXCLUDE_GENRES` (e.g., `animation,reality,talk-show`)
7. **Content rating** — `FILTER_CONTENT_RATINGS` (allow-list) and `FILTER_EXCLUDE_CONTENT_RATINGS` (deny-list) use Trakt's certification field directly — no `TMDB_API_KEY` required
8. **TMDB filters** (optional, requires `TMDB_API_KEY`) — Episode count (`TMDB_MAX_EPISODES`), show status (`TMDB_ALLOWED_SHOW_STATUS`), show type (`TMDB_EXCLUDE_SHOW_TYPES`), networks (`TMDB_ALLOWED_NETWORKS`, `TMDB_DISALLOWED_NETWORKS`), **streaming providers** (`TMDB_DISALLOWED_PROVIDERS`, shows only — recommended over networks for catching streaming distributors), season count (`TMDB_MAX_SEASONS`), original language (`TMDB_ORIGINAL_LANGUAGE`)
9. **Already in Seerr** — Skips items already requested or available
10. **Request limit** — Stops after the limits per type (`TRAKT_MAX_SHOW_REQUESTS` / `TRAKT_MAX_MOVIE_REQUESTS`, or an even split of `TRAKT_MAX_REQUESTS_PER_CYCLE`)

### Premium Content Bypass

High-rated content from personalised lists (`recommended`, `watchlist` by default) can bypass the year and show status filters. The original `TRAKT_MIN_RATING` floor still applies to everything — a show must clear 7.0 before bypass is even considered.

**Example:** Breaking Bad (2008, Ended, rating 9.3) on your recommended list passes through even with `TRAKT_YEARS=2020-2026` and `TMDB_ALLOWED_SHOW_STATUS=Returning Series`, because its 9.3 rating clears the 8.0 bypass bar.

| Variable | Default | Description |
|----------|---------|-------------|
| `TRAKT_PREMIUM_BYPASS_ENABLED` | `true` | Toggle the whole feature on/off |
| `TRAKT_PREMIUM_BYPASS_MIN_RATING` | `8.0` | Minimum rating to qualify for bypass (above the normal 7.0 floor) |
| `TRAKT_PREMIUM_BYPASS_LISTS` | `recommended,watchlist` | Comma-separated list sources that get the bypass |
| `TRAKT_PREMIUM_BYPASS_FILTERS` | `year,status` | Which filters are bypassable: `year`, `status`, or `year,status` |

### Cross-List Priority Discovery

When enabled (default), items appearing on both a **source list** (e.g. `recommended`) and a **target list** (e.g. `trending`) are processed first — these are the highest-confidence picks because they combine personal recommendation with current popularity.

After cross-list items are requested, remaining download slots are filled from individual lists in the normal `TRAKT_LISTS` order.

| Variable | Default | Description |
|----------|---------|-------------|
| `TRAKT_CROSS_LIST_PRIORITY` | `true` | Enable/disable the two-pass system |
| `TRAKT_CROSS_LIST_SOURCES` | `recommended,watchlist` | Lists providing the "personal signal" |
| `TRAKT_CROSS_LIST_TARGETS` | `trending` | Lists providing the "popularity signal" |

**How it works:** All configured lists are fetched upfront. Items found on both a source and target list are processed first (pass 1), using the source list for premium bypass eligibility. Remaining items are processed in the standard `TRAKT_LISTS` order (pass 2). Set `TRAKT_CROSS_LIST_PRIORITY=false` to revert to the original sequential behaviour.

### AI-Powered Discovery (Gemini)

An optional `ai` pseudo-source for `TRAKT_LISTS` that asks Google Gemini to nominate titles instead of reading a Trakt list. Place it first to give AI picks first claim on the request budget:

```
TRAKT_LISTS=ai,recommended,watchlist,trending,popular,anticipated
```

**How it works:** Once per discovery cycle, the script builds a taste profile from your recent Trakt watch history (titles, years, genres, play counts — `AI_HISTORY_ITEMS` per type), attaches Trakt trending + TMDB trending context and a do-not-suggest list (everything already watched, requested, or in your library), and makes **one** Gemini call covering both shows and movies. With `AI_WEB_SEARCH=true` the model also grounds its picks in live Google Search results — so "what's hot across Netflix/HBO Max/Apple TV/Disney+ this week" is real data, not model memory. Each suggestion is then resolved to a real Trakt/TMDB ID via Trakt search (suggestions that don't resolve are dropped), and the survivors enter the **same filtering pipeline as every other source** — the AI only nominates; your rating, year, genre, network, and dedup filters still decide.

| Variable | Default | Description |
|----------|---------|-------------|
| `GEMINI_API_KEY` | *(empty)* | Free API key from https://aistudio.google.com/apikey — keep it only in your local `.env` |
| `AI_MODEL` | `gemini-flash-latest` | Floating alias that tracks Google's latest stable Flash model — keeps working as Google ships new versions |
| `AI_WEB_SEARCH` | `true` | Ground picks in live Google Search (requires a current-generation model; free tier caps grounded calls per day) |
| `AI_HISTORY_ITEMS` | `50` | Recent watch-history items per type sent as the taste profile |
| `AI_SUGGESTIONS_MULTIPLIER` | `3` | Candidates requested per type, as a multiple of your request limit (more = more likely to fill the budget) |
| `AI_TIMEOUT_SECONDS` | `300` | Max wait for the Gemini response. Keep `TRAKT_SCRIPT_TIMEOUT` ≥ this + 120 (set `TRAKT_SCRIPT_TIMEOUT=600`) or the scheduler kills the run |
| `AI_MIN_RATING` | = `TRAKT_MIN_RATING` | AI-source-only rating floor. Lower it (e.g. `6.5`) to let newer titles through without loosening other lists |
| `AI_MIN_VOTES` | = `TRAKT_MIN_VOTES` | AI-source-only vote floor. Lower it (e.g. `20`) for brand-new titles that haven't accumulated Trakt votes yet |

The AI is also told about your `TMDB_DISALLOWED_NETWORKS` / `TMDB_DISALLOWED_PROVIDERS` so it avoids suggesting titles exclusive to platforms you filter out — without that, picks on blocked platforms (a common cause of "0 requests") waste the budget.

**Setup:** get a key at https://aistudio.google.com/apikey, set `GEMINI_API_KEY` in `.env`, add `ai` to `TRAKT_LISTS`, set `TRAKT_SCRIPT_TIMEOUT=600`, recreate the container. Test with a dry run:

```bash
docker exec cascade-media python -u /app/trakt_discovery.py discover --dry-run
```

**Failure behaviour (fail-loud):** if the Gemini call fails for any reason — invalid key, deprecated/renamed model, quota exhausted, network error — the cycle logs an error, fires **one** alert through the configured webhook/email channels (same channels as the Trakt token alerts), and falls through to the remaining `TRAKT_LISTS` sources. A broken AI config can never break discovery, and you'll know about it without checking logs.

**Notes:**
- A grounded call takes 10–30 s. If your cycle already runs near `TRAKT_SCRIPT_TIMEOUT` (default 300 s), raise it.
- A dry run sends no Seerr requests and records no titles, but it still makes the real Gemini call (that's the point of the test) — repeated dry runs count against the grounded-call free-tier daily cap.
- Rating/vote floors are hard floors: a title with no votes yet (rating 0) is skipped unless you set `AI_MIN_RATING=0` / `AI_MIN_VOTES=0` (or the global equivalents).
- Power-user options: add `ai` to `TRAKT_CROSS_LIST_SOURCES` to treat AI nominations as a "personal signal" in two-pass mode, or to `TRAKT_PREMIUM_BYPASS_LISTS` to let high-rated AI picks bypass year/status filters.
- `TRAKT_LANGUAGES` is an API-level list parameter, so it doesn't constrain AI suggestions (the prompt hints at it, but it's soft). If language filtering matters to you, set `TMDB_ORIGINAL_LANGUAGE` — that's a hard filter that applies to AI picks too.

**What is sent to Google (privacy):** each AI cycle sends one prompt containing, for the media types you have enabled only: recent watch history (title, year, genres, play count, last-watched *date*), the full do-not-suggest list (every title in Sonarr/Radarr, your entire Trakt watched history, and titles discovery has requested), Trakt/TMDB trending titles, and the platforms you block. With `AI_PROFILE=true` it also sends the distilled taste profile: genres, themes, actors/creators, typical runtimes, rewatches, the selected Jellyfin user's favorites and binged series, and — once your shared Trakt account has ≥10 ratings — titles rated 9–10 and ≤5. The exact text of the last prompt is saved as `ai_prompt_last.txt` next to the database. **Free (unpaid-tier) Gemini API keys:** per Google's Gemini API terms, prompts and responses on the unpaid tier may be retained, used to improve Google's products, and read by human reviewers. If that's not acceptable for your household's viewing data, use a paid (billing-enabled) key or leave `ai` out of `TRAKT_LISTS`.

### TMDB Filters — Practical Notes

TMDB filters run at **step 8**, after rating, votes, year, genre, and content rating checks. This means an item must survive all upstream filters before the TMDB lookup is even made. Keep this in mind when setting expectations:

**`TMDB_EXCLUDE_SHOW_TYPES`**
- **`Miniseries` is the most reliable value.** Limited series (Chernobyl, The Night Of, Ironheart, etc.) are common in Trakt trending/anticipated feeds and typically have high enough ratings to reach the TMDB check.
- **`Reality`, `Documentary`, and `Talk Show` are better handled by `TRAKT_EXCLUDE_GENRES`** (e.g., `reality,talk-show,documentary`). Genre exclusion runs earlier in the pipeline (step 6 vs. step 8), requires no TMDB API key, and is more likely to block these shows — because Reality and Talk Show content rarely clears the default 7.0 rating / 100 vote thresholds and gets eliminated before ever reaching the TMDB lookup. Using both is fine; `TRAKT_EXCLUDE_GENRES` acts as the first line of defence.
- **Syntax for values with spaces:** In your `.env` file, multi-word values like `Talk Show` are safe as-is — the entire line is read as a string:
  ```
  TMDB_EXCLUDE_SHOW_TYPES=Miniseries,Reality,Talk Show,Documentary
  ```
  No quoting needed in `.env`. Quoting is only required when passing the value inline in a shell command (e.g. `docker exec`).

**`TMDB_ALLOWED_NETWORKS`**
- This filter works reliably in production. Popular shows on mainstream networks (ABC, NBC, FOX, CBS, Hulu, etc.) do have high ratings and vote counts, so they routinely reach the TMDB check where they'll be blocked if their network isn't on your list.
- Network names must match TMDB exactly, including spacing and capitalisation — e.g. `Apple TV` not `Apple TV+`, `HBO Max` not `Max`, `Prime Video` not `Amazon Prime Video`, `The CW` not `CW`. TMDB renames networks now and then; the show's page on themoviedb.org has the current name.
- If a show has no network data in TMDB (rare), it passes through rather than being blocked.

**`TMDB_DISALLOWED_NETWORKS`**
- Inverse of `TMDB_ALLOWED_NETWORKS` — blocks any show whose TMDB networks include a disallowed name.
- Use this when you want to exclude a few specific networks rather than maintaining a large allow-list.
- Can be used independently of `TMDB_ALLOWED_NETWORKS`. Combining both works — a show must not be on the disallowed list AND must be on the allowed list.
- Same naming rules: network names must match TMDB exactly. Shows with no network data pass through.
- **Known limitation:** checks only the originating broadcast network, not the streaming distributor. A show like *Bodyguard* (BBC One on TMDB, Netflix in reality) slips through. Use `TMDB_DISALLOWED_PROVIDERS` below for the more reliable filter.

**`TMDB_DISALLOWED_PROVIDERS`** *(shows only — recommended)*
- Blocks shows currently streaming on the listed subscription providers in your configured region. Uses TMDB's Watch Providers API, which tracks the actual streaming distributor — so it catches shows the `networks` filter misses (e.g. *Bodyguard* via Netflix) and survives network rebrands.
- Only the `flatrate` (subscription-included) bucket is checked. Rent/buy providers are ignored, so the filter never blocks content you'd buy separately.
- Match is case-sensitive `startswith`, not exact — `Apple TV` catches `Apple TV Amazon Channel`, but `Max` does **not** catch `Cinemax`. Pick the most-specific prefix that catches all the bundle variants for a given service.
- **Movies are unaffected** — theatrical releases often have higher-quality non-streaming versions available (UHD Blu-ray rips), and you probably want those even when the streaming version is on a service you subscribe to. The filter is deliberately TV-only.
- Region is set via `TMDB_PROVIDER_REGION` (ISO 3166-1 country code, default `US`).
- Examples: `Netflix, Apple TV, HBO Max, Max, Disney Plus, Hulu, Amazon Prime Video`. Provider names are not always the network names above (`Disney Plus` here, `Disney+` there).

**`TMDB_ORIGINAL_LANGUAGE`**
- Use this instead of (or alongside) `TRAKT_LANGUAGES` when you need to filter by actual production language. `TRAKT_LANGUAGES=en` filters at the API level but matches metadata language — a Korean drama with an English localisation can pass through. `TMDB_ORIGINAL_LANGUAGE=en` checks TMDB's `original_language` field, which reflects what language the show or film was actually produced in.
- Uses ISO 639-1 two-letter codes: `en` (English), `ko` (Korean), `fr` (French), `ja` (Japanese), `de` (German), `es` (Spanish), `pt` (Portuguese), `zh` (Chinese).
- This is the **only TMDB filter that applies to both shows and movies** — all other TMDB filters are shows-only.
- If a TMDB record has no `original_language` value (extremely rare), the item passes through rather than being blocked.

### Setup
1. Create a Trakt API application at https://developer.trakt.tv/apps
   - **Redirect URI:** `urn:ietf:wg:oauth:2.0:oob`
   - **Permissions:** No special permissions needed (leave /checkin and /scrobble unchecked)
2. Add your Client ID to `.env` (and the Client Secret, if your app has one), and set `TRAKT_DISCOVERY_ENABLED=true`
3. Recreate the container so it reads them: `docker compose up -d`
4. Authenticate: `docker exec cascade-media python -u /app/trakt_discovery.py auth`
5. Visit the URL displayed, enter the code

With the [Web GUI](#web-gui) on, all of this works in the browser instead: enter the ID (and the secret, if there is one) on the page **System > Trakt account**, save, press **Connect Trakt**. Then switch on **Enable discovery** under **What gets picked > Picks and lists**, and restart the scheduler when the page asks for it.

### Commands

`--dry-run` needs v1.13.2 or newer ([details](#dry-run)).

```bash
# Authenticate with Trakt
docker exec cascade-media python -u /app/trakt_discovery.py auth

# Check token and discovery stats
docker exec cascade-media python -u /app/trakt_discovery.py status

# Dry run (see what would be requested without making changes)
docker exec cascade-media python -u /app/trakt_discovery.py discover --dry-run

# Run discovery now
docker exec cascade-media python -u /app/trakt_discovery.py discover

# Clear discovered items for a fresh start (keeps request log)
docker exec cascade-media python -u /app/trakt_discovery.py reset

# Re-authenticate (clear tokens and start over)
docker exec cascade-media python -u /app/trakt_discovery.py reauth

# Validate every integration's connection/config (see below)
docker exec cascade-media python -u /app/trakt_discovery.py validate

# Send a real test alert and assert each channel delivered (see below)
docker exec cascade-media python -u /app/trakt_discovery.py test-alert --verify
```

`discover` ends with exit code 0 after a normal run, 1 if a needed setting is missing or the run broke off with an error, 3 if the database is read-only, and 4 if none of your Trakt watch history could be read (nothing is requested then). The scheduler records the result and [alerts](#alerts) if no run succeeds for 26 hours.

### `validate` — check every integration

`validate` probes each service the stack depends on and prints a `✓`/`✗` line per integration:

```bash
docker exec cascade-media python -u /app/trakt_discovery.py validate
```

It checks **Trakt** (token presence/validity + an authed ping), **TMDB**, **Seerr**, **Sonarr**, **Radarr**, **Jellyfin** (server reachability plus that each `JELLYFIN_USER_IDS` entry is a real UUID, not a display name), **SABnzbd**, **alert channels**, and — when `FAVORITES_ENABLED=true` — the **favorites job** settings (both quality profile names exist in Radarr, the tag, the tracked users, the SABnzbd priority, and whether it is in dry-run or live mode). Required services (Trakt, Sonarr, Jellyfin) failing makes the command exit non-zero; optional services that aren't configured (TMDB, Seerr, Radarr, SABnzbd, alerts) are reported as skipped and don't fail the run. Add `--send` to fire a real test alert as part of the run. Secrets in any echoed URL or error are redacted.

### `test-alert --verify` — confirm alert delivery

```bash
docker exec cascade-media python -u /app/trakt_discovery.py test-alert --verify
```

Sends a test alert and prints a per-channel delivery status (`✓`/`✗` for webhook and email). It exits non-zero if any configured channel failed to deliver, so it's safe to use in a health script.

---

## Setup

### 1. Configure Sonarr Webhook

First pick a webhook secret and set it as `WEBHOOK_SECRET` in your `.env` (or the Unraid template), e.g. `openssl rand -hex 24`. **Since v1.11.0 webhooks are refused until it is set** — new series are still picked up by the regular poll, just up to `RUN_INTERVAL_MINUTES` later.

In Sonarr, go to **Settings > Connect > Add > Webhook**:
- **Name**: Media Automation
- **URL**: `http://<your-server-ip>:9191`
- **Method**: POST
- **Username**: anything (e.g. `sonarr`)
- **Password**: the same value as `WEBHOOK_SECRET`
- **Events**: Check "On Series Add"

Click **Test** — a 200 means the secret matches; 401 means it doesn't. (If your Sonarr version has no Username/Password fields, use the URL `http://<your-server-ip>:9191/?token=<WEBHOOK_SECRET>` instead.)

### 2. Disable Jellyseerr/Overseerr "Enable Automatic Search" on Sonarr

In Jellyseerr (or Overseerr), go to **Settings > Services > Sonarr**, edit each Sonarr server entry (pencil icon), and **uncheck "Enable Automatic Search"**. Save. Repeat for every Sonarr server you have configured (e.g. a 4K-only instance).

**Why:** the cascade only works correctly if cascade-media controls when searches fire. With "Enable Automatic Search" on, Sonarr fires its own `MissingEpisodeSearch` the instant Seerr creates a multi-season series and grabs every episode of every season before cascade-media's monitoring can take effect. With it off, Seerr tells Sonarr to skip that search, and cascade-media's own searches (the requested season or its first episodes, and the previews) at ~T+17 seconds are the only searches that run.

**Cost:** ~15 seconds of extra delay between Seerr "Request" and the first NZB grab. Movies (Radarr) are unaffected.

Leave the other settings of that Sonarr entry (Default Server, Quality Profile, Root Folder, Enable Scan, etc.) unchanged.

### 3. Get API Keys

| Service | Where to find it |
|---------|-----------------|
| Sonarr | Settings > General > API Key |
| Jellyfin | Dashboard > API Keys > Create |
| Seerr | Settings > General > API Key |
| SABnzbd | Config > General > API Key |
| Jellyfin User IDs | Dashboard > Users > click user > ID is in the URL |

### 4. Configure Environment Variables

Copy the example configuration file and edit it with your API keys and server details:

```bash
cp .env.example .env
nano .env  # or use your preferred editor
```

Fill in your actual values for the API keys and service URLs.

### 5. Start the Container

```bash
docker compose pull && docker compose up -d
```

## Web GUI

The settings page: every setting in `.env.example` can be viewed and changed from a browser instead of editing `.env`. It also shows what the container does right now, and what it only pretends to do.

**Turn it on:** set a password in `.env` and recreate the container (the GUI can change API keys, so it never runs without one):

```bash
WEBUI_PASSWORD=<long random string>   # e.g. from: openssl rand -hex 16
```

Then open `http://<server-ip>:9292` and log in with any username and that password. On Unraid the container's icon menu in the Docker tab gets a **WebUI** entry that opens it.

**The pages**

| Group | Page | What you find there |
|---|---|---|
| Overview | At a glance | The last check of your library, the last search for new titles, what is wrong right now, and every part with its state |
| What gets picked | Picks and lists | The nightly search: on or off, when, which lists, how many requests |
| | Rules for picks | Ratings, votes, years, languages, genres, content ratings |
| | Networks and streaming | The rules that need a TMDB key |
| | AI model | The Gemini key and the model |
| | Taste | The taste profile |
| What stays and downloads | New shows and seasons | How a new show starts, when a season unlocks, the priority boost |
| | Keeping titles | Hearts, stars and film profiles, and what they decided |
| | Downloads | Repeated and refused downloads: what was removed and why, what waits. Stuck imports |
| | Storage estimator | When the disks are full with this many new titles a week. Information only |
| Household | People and viewing log | Whose watching, hearts and history count, whose Trakt account this is, and the copy of the Trakt history |
| System | Connections | Addresses and keys of the other services |
| | Trakt account | Is Trakt connected? Connect it here |
| | Schedule and safety | The general dry run, how often Cascade looks, the webhook secret |
| | Alerts | Where alerts are sent |

Settings you rarely need are folded away under **Advanced**. The search box finds every setting, folded or not. On a phone the menu is one list at the top, and **Test connections** and **Restart scheduler** are below the page.

**Live, Dry run or Off**

A page with a part that works by itself says on top what that part does:

- **Live:** it changes things by itself.
- **Dry run:** it only lists what it would do. Nothing is changed.
- **Off:** it does nothing.

This is what runs now. A saved change that waits for a restart does not count yet, and the page says so. The menu marks a page with a part in dry run, and every page shows a bar while the general `DRY_RUN` is on. A dashed border always means: this has not happened.

**Keeping titles** also shows how many titles are kept and why. In dry run it lists what would happen, live it lists the last 20 decisions. Titles that are no longer in Radarr or Sonarr are not counted. When a [brake](#what-stays-stars-and-hearts) holds titles back while the part is live, you see which ones and why. **Let them go** tells you what will happen, asks once more, and then does the same as `keep.py confirm`. If something else is held back by then than the page has shown you, nothing goes and you get the new list.

**How saved settings work**

- Settings saved in the GUI are stored in `gui_settings.json` next to the database (inside your data folder) and **take precedence over `.env`**. Each setting shows where its current value comes from (`From .env`, `Set here`, or the default), and anything set in the GUI can be reverted to its `.env` value with one click.
- Poll and discovery runs read settings fresh every time, so most changes apply on the next run. Settings marked **Needs restart** (service URLs/keys, schedules, the webhook secret) are read by the long-running scheduler; after you save one, the GUI names it and shows a **Restart now** button. The notice goes away when you restart, or when you change the setting back. The restart happens inside the container — no `docker compose` needed.
- People and film profiles are chosen by name. The names come from Jellyfin and Radarr, so save their address and key first; if one of them doesn't answer, the setting is a plain text field. The Jellyfin IDs are under **Show the IDs**. A name saved where only an ID works is marked "not an ID, take it out"; press it to do so. While one is in the list of people whose hearts count, no title is let go, because that person's hearts can't be read.
- API keys and passwords are write-only: the page shows whether one is set, never its value.
- **System > Trakt account** shows whether Trakt is connected. If it has never been connected, or the sign-in expired or was revoked, press **Connect Trakt** or **Reconnect Trakt**: the page shows a short code and the address to enter it at, and updates itself once you approve it. This replaces `docker exec ... trakt_discovery.py auth`, and works straight after saving the client ID — no restart.
- **Test connections** runs the same checks as the [`validate`](#validate--check-every-integration) command against the saved settings.
- `WEBHOOK_PORT`, `WEBUI_PORT`, `WEBUI_PASSWORD` and `DATA_DIR` are part of how the container is created (port and volume mappings), so they stay in `.env`.

**Who can see what:** whoever has the page password can see film and show titles and the names of your Jellyfin accounts, and for people in the viewing log how many plays are recorded and when the last one was. The GUI speaks plain HTTP, like the webhook listener, so all of this and the password travel unencrypted: keep it on your LAN, or put it behind your reverse proxy if you want it reachable elsewhere.

### Unraid: icon, WebUI link and Compose Manager

`docker-compose.yml` carries the labels Unraid's Docker tab reads: `net.unraid.docker.icon` (the logo) and `net.unraid.docker.webui` (the WebUI menu entry). Unraid caches the icon the first time it sees a container; if an old or blank icon sticks after updating, remove the cached copies and reload the Docker tab:

```bash
rm -f /var/lib/docker/unraid/images/cascade-media-icon.png /usr/local/emhttp/state/plugins/dynamix.docker.manager/images/cascade-media-icon.png
```

To manage the stack from the **Compose Manager** plugin (Compose Up / Down / Update buttons on the Docker tab) instead of the command line, register the existing folder once.

> These steps are **not verified on a current Unraid version**; names and buttons in the plugin may differ.


1. Stop the copy that was started from the command line: `docker compose down` in the folder that holds `docker-compose.yml` (your data folder is untouched).
2. Docker tab → **Add New Stack** → name it `cascade-media` → open **Advanced** and set the stack directory to that same folder (e.g. `/mnt/user/appdata/media-automation`) → **OK**. This makes the plugin use the `docker-compose.yml` and `.env` already there rather than a new copy on the flash drive.
3. Press **Compose Up** on the new stack, and switch **Auto Start** on.

---

## Environment Variables

All configuration is done via the `.env` file (see `.env.example` for a template), and every setting below can also be changed from the [Web GUI](#web-gui).

> **Maintainers — critical rule:** `.env.example` and the Web GUI change together. A pull request that adds, removes or renames a variable, or changes its default, allowed values or meaning, must update `webui/schema.py` in the same pull request (along with this table, `SYSTEM_DOCUMENTATION.md` and `templates/cascade-media.xml`). `tests/test_webui.py` and `tests/test_docs_sync.py` fail CI when names or defaults drift apart; help text is not machine-checked, so review it by hand.

| Variable | Default | Description |
|----------|---------|-------------|
| `SONARR_URL` | Required | Sonarr server URL |
| `SONARR_API_KEY` | | Sonarr API key |
| `RADARR_URL` | | Radarr server URL (enables movie auto-import and the favorites job, and tells AI discovery which movies you have) |
| `RADARR_API_KEY` | | Radarr API key |
| `AUTO_IMPORT_BLOCKED` | `true` | Auto-resolve Sonarr/Radarr "matched by ID — Manual Import required" queue blocks (Radarr handling needs `RADARR_URL`/`RADARR_API_KEY`). Files the *arr rejected (sample, not an upgrade, …) and ambiguous multi-file downloads are never forced — see [Matched-by-ID auto-import](#matched-by-id-auto-import) |
| `QUEUE_GUARD` | `off` | `off`, `dry-run` or `on`: remove a release that was imported before for the same film or episode, and finished downloads that Radarr or Sonarr refused because they are no better. |
| `JELLYFIN_URL` | Required | Jellyfin server URL |
| `JELLYFIN_API_KEY` | | Jellyfin API key |
| `SEERR_URL` | Required | Seerr server URL |
| `SEERR_API_KEY` | | Seerr API key (required to detect which season was requested) |
| `SEERR_USER_ID` | | Seerr user ID to attribute Trakt discovery requests to (see below) |
| `JELLYFIN_USER_IDS` | | Comma-separated Jellyfin user IDs to monitor for watch progress |
| `WATCH_THRESHOLD` | `0.75` | How much of a season must be watched before the next unlocks (0.75 = 75%) |
| `RUN_INTERVAL_MINUTES` | `15` | How often the polling loop runs (in minutes) |
| `NEW_SERIES_LOOKBACK_HOURS` | `48` | How far back to look for newly added series, at least. After a longer break it looks back to the last poll that worked |
| `DRY_RUN` | `false` | Set to `true` to log what would happen without making changes: nothing is written to Sonarr, Radarr, Seerr or SABnzbd, and nothing is recorded that would change a later real run. For one command, use [`--dry-run`](#dry-run) instead |
| `LOG_LEVEL` | `INFO` | Logging level (DEBUG, INFO, WARNING, ERROR) |
| `RUN_CATCHUP_ON_START` | `false` | Process all existing series on container start |
| `WEBHOOK_PORT` | `9191` | Port for the webhook listener |
| `WEBHOOK_SECRET` | *(required for webhooks)* | Shared secret Sonarr must send (webhook **Password** field, or `?token=` on the URL). Unset = webhooks refused (403); the poll still runs |
| `MAX_WEBHOOK_CONNECTIONS` | `8` | Concurrent webhook connections; extra connections are dropped |
| `MAX_PENDING_WEBHOOKS` | `50` | Distinct series waiting for a webhook worker; beyond this the server answers 503 and the poll picks the series up |
| `SABNZBD_URL` | | SABnzbd server URL (optional, needed for download priorities) |
| `SABNZBD_API_KEY` | | SABnzbd API key (optional, needed for download priorities) |
| `INPROGRESS_BOOST_WINDOW_DAYS` | `7` | Weekly priority boost window. A new episode of a season you watched within this many days is bumped to High in SABnzbd. `0` = disabled. See [In-progress weekly priority boost](#in-progress-weekly-priority-boost) |
| `PLAYBACK_CHECK_INTERVAL` | `45` | How often to check for active playback (in seconds) |
| `TRAKT_CLIENT_ID` | | Trakt API client ID (from https://developer.trakt.tv/apps) |
| `TRAKT_CLIENT_SECRET` | | Trakt API client secret. Only if your app has one |
| `TRAKT_DISCOVERY_ENABLED` | `false` | Enable/disable automated Trakt discovery loop |
| `TRAKT_DISCOVERY_TIME` | `00:00` | Time of day to run discovery, in `HH:MM` 24-hour format (local time in `TRAKT_DISCOVERY_TZ`) |
| `TRAKT_DISCOVERY_TZ` | `UTC` | IANA timezone for `TRAKT_DISCOVERY_TIME` (e.g. `America/Chicago`, `America/New_York`, `America/Los_Angeles`) |
| `TRAKT_DISCOVER_SHOWS` | `true` | Discover TV shows |
| `TRAKT_DISCOVER_MOVIES` | `true` | Discover movies |
| `TRAKT_LISTS` | `recommended,watchlist,trending,popular,anticipated` | Which Trakt lists to check (processed in order; personalized lists first ensures they get priority). Also accepts `ai` — see [AI-Powered Discovery](#ai-powered-discovery-gemini) |
| `TRAKT_MIN_RATING` | `7.0` | Minimum Trakt rating to request |
| `TRAKT_MIN_VOTES` | `100` | Minimum vote count to request |
| `TRAKT_MAX_REQUESTS_PER_CYCLE` | `10` | Max new requests per discovery cycle, split evenly between shows and movies while both limits below are `0` |
| `TRAKT_MAX_SHOW_REQUESTS` | `0` | Max show requests per cycle. `0` = no own limit: half of the maximum above, or all of it if only the movie limit is set |
| `TRAKT_MAX_MOVIE_REQUESTS` | `0` | Max movie requests per cycle. `0` = no own limit: half of the maximum above, or all of it if only the show limit is set |
| `TRAKT_ITEMS_PER_LIST` | `20` | How many items to fetch per list |
| `TRAKT_CROSS_LIST_PRIORITY` | `true` | Process items appearing on both a source and target list first (highest-confidence picks) |
| `TRAKT_CROSS_LIST_SOURCES` | `recommended,watchlist` | Lists providing the "personal signal" for cross-list priority |
| `TRAKT_CROSS_LIST_TARGETS` | `trending` | Lists providing the "popularity signal" for cross-list priority |
| `TRAKT_LANGUAGES` | `en` | Language filter |
| `TRAKT_GENRES` | | Genre inclusion filter (comma-separated, leave empty for all) |
| `TRAKT_EXCLUDE_GENRES` | | Genre exclusion filter (comma-separated, e.g., `animation,reality,talk-show`) |
| `TRAKT_YEARS` | | Year filter (e.g., `2020-2026`) — applied at both API and application level |
| `FILTER_CONTENT_RATINGS` | | Allow-list for content ratings using Trakt certification — no `TMDB_API_KEY` needed (e.g., `TV-14,TV-MA,PG-13,R`). TV values: `TV-Y`, `TV-Y7`, `TV-G`, `TV-PG`, `TV-14`, `TV-MA`. Movie values: `G`, `PG`, `PG-13`, `R`, `NC-17`. Empty = all ratings allowed. |
| `FILTER_EXCLUDE_CONTENT_RATINGS` | | Deny-list for content ratings — blocks items with these ratings (e.g., `TV-Y,TV-Y7,G,PG`). Runs alongside the allow-list; either can block an item. |
| `TMDB_API_KEY` | | TMDB API key (enables all `TMDB_*` filters below — get a free key at https://www.themoviedb.org/settings/api) |
| `TMDB_MAX_EPISODES` | `0` | Skip shows with more than this many total episodes (0 = disabled, requires `TMDB_API_KEY`) |
| `TMDB_ALLOWED_SHOW_STATUS` | | Only allow shows with these statuses (comma-separated, requires `TMDB_API_KEY`). Values: `Returning Series`, `Planned`, `In Production`, `Ended`, `Canceled`, `Pilot`. Empty = all statuses allowed. |
| `TMDB_EXCLUDE_SHOW_TYPES` | | Skip shows of these TMDB types (comma-separated, requires `TMDB_API_KEY`). Values: `Scripted`, `Miniseries`, `Documentary`, `Reality`, `News`, `Talk Show`. Note: values with spaces (e.g. `Talk Show`) are safe in `.env` — the whole line is read as-is. |
| `TMDB_ALLOWED_NETWORKS` | | Only allow shows from these networks (comma-separated, requires `TMDB_API_KEY`). Examples: `HBO`, `HBO Max`, `Netflix`, `AMC`, `FX`, `Apple TV`, `Hulu`, `Disney+`, `Prime Video`. |
| `TMDB_DISALLOWED_NETWORKS` | | Skip shows from these networks (comma-separated, requires `TMDB_API_KEY`). Inverse of `TMDB_ALLOWED_NETWORKS`. Examples: `Netflix`, `Hulu`, `Disney+`. Note: only checks originating network — for streaming distributors use `TMDB_DISALLOWED_PROVIDERS`. |
| `TMDB_DISALLOWED_PROVIDERS` | | Skip **shows only** that are currently streaming on these subscription providers in `TMDB_PROVIDER_REGION` (comma-separated, requires `TMDB_API_KEY`). Uses TMDB Watch Providers API — more reliable than `TMDB_DISALLOWED_NETWORKS` for catching streaming distributors and surviving network rebrands. Case-sensitive `startswith` match (so `Apple TV` catches `Apple TV Amazon Channel` but `Max` does not catch `Cinemax`). Movies are unaffected. Examples: `Netflix, Apple TV, HBO Max, Max`. |
| `TMDB_PROVIDER_REGION` | `US` | ISO 3166-1 country code for the Watch Providers lookup (used by `TMDB_DISALLOWED_PROVIDERS`). |
| `TMDB_MAX_SEASONS` | `0` | Skip shows with more than this many seasons (0 = disabled, requires `TMDB_API_KEY`). Complements `TMDB_MAX_EPISODES` — use one or both. |
| `TMDB_ORIGINAL_LANGUAGE` | | Filter by original production language (comma-separated ISO 639-1 codes, requires `TMDB_API_KEY`). More accurate than `TRAKT_LANGUAGES` which uses metadata language. Applies to both shows and movies. Examples: `en`, `en,fr`, `ko,ja`. Empty = all languages allowed. |
| `TRAKT_SEERR_RECHECK_DAYS` | `365` | Days before a `skipped_exists` record expires and the item is re-evaluated. Useful with cleanup tools (e.g. Maintainerr or Jellysweep) — content deleted from your library will re-enter the discovery pipeline after this window and may be re-requested. `0` = permanent (never re-check). |
| `TRAKT_PREMIUM_BYPASS_ENABLED` | `true` | Allow high-rated content from configured lists to bypass year/status filters |
| `TRAKT_PREMIUM_BYPASS_MIN_RATING` | `8.0` | Minimum rating to qualify for bypass |
| `TRAKT_PREMIUM_BYPASS_LISTS` | `recommended,watchlist` | List sources eligible for bypass |
| `TRAKT_PREMIUM_BYPASS_FILTERS` | `year,status` | Which filters the bypass can override (`year`, `status`, or both) |
| `GEMINI_API_KEY` | | Google Gemini API key — enables the `ai` discovery source (free key at https://aistudio.google.com/apikey) |
| `AI_MODEL` | `gemini-flash-latest` | Gemini model for AI discovery. The default floating alias tracks Google's latest stable Flash model. |
| `AI_WEB_SEARCH` | `true` | Ground AI picks in live Google Search results (current-generation models only; free tier caps grounded calls per day) |
| `AI_HISTORY_ITEMS` | `50` | Recent watch-history items per type (shows/movies) sent to the AI as the taste profile |
| `AI_SUGGESTIONS_MULTIPLIER` | `3` | Candidates the AI returns per type, as a multiple of the per-type request limit |
| `AI_TIMEOUT_SECONDS` | `300` | Max wait for the Gemini call. Pair with `TRAKT_SCRIPT_TIMEOUT` ≥ this + 120 |
| `AI_MIN_RATING` | `TRAKT_MIN_RATING` | AI-source-only rating floor (lower to admit newer titles) |
| `AI_MIN_VOTES` | `TRAKT_MIN_VOTES` | AI-source-only vote floor (lower for brand-new titles with few Trakt votes) |
| `AI_PROFILE` | `false` | Add a locally computed statistical taste profile to the AI prompt (see [AI-Powered Discovery](#ai-powered-discovery-gemini)) |
| `AI_PROFILE_JELLYFIN_USER` | | Jellyfin display name or GUID whose play state feeds the profile's binge/favourite signals, and whose heart a low star takes off ([What stays](#what-stays-stars-and-hearts)). On the settings page: "Whose Trakt account this is". Unset = nobody: the profile uses Trakt + TMDB signals only |
| `AI_PROFILE_HALF_LIFE_DAYS` | `90` | Recency half-life for the taste profile: a watch this many days ago counts half as much as one today |
| `NEW_SHOW_FIRST_EPISODES` | `0` | A new show starts with this many episodes of the requested season; the rest follows when somebody starts watching it. `0` = the whole season at once. Shows that are set up already stay as they are |
| `NEW_SHOW_LAST_EPISODE` | `false` | Also fetch the last episode of that season, as soon as it is known. Only counts while `NEW_SHOW_FIRST_EPISODES` is not `0` |
| `NEW_SHOW_PREVIEWS` | `true` | Episode 1 of every other season as a preview. With `NEW_SHOW_FIRST_EPISODES=0` the previews always come |
| `NEW_SHOW_REST_TRIGGER` | `play` | What fetches the rest of a season: `play` (any episode is started, even for a few seconds), `last-start` (the last of the first episodes is started) or `watched` (one episode is finished) |
| `NEW_SHOW_REST_PRIORITY` | `force` | SABnzbd priority of the rest of a season somebody started: `normal`, `high` or `force`. Force also downloads while SABnzbd is paused or over its quota. Choose `high` if you want those brakes |
| `SCRIPT_TIMEOUT_MINUTES` | `30` | A poll or webhook run is stopped after this many minutes |
| `TRAKT_SCRIPT_TIMEOUT` | `300` | A discovery run is stopped after this many seconds. With AI discovery, keep it ≥ `AI_TIMEOUT_SECONDS` + 120 |
| `ALERT_WEBHOOK_URL` | | Discord / Slack / ntfy.sh webhook that receives [alerts](#alerts) |
| `ALERT_EMAIL_TO` | | Address that receives alert emails |
| `ALERT_EMAIL_FROM` | | From address for alert emails |
| `ALERT_EMAIL_SUBJECT_PREFIX` | `[Cascade Media Alert]` | Subject prefix for alert emails (handy for mail filters) |
| `SMTP_HOST` | | SMTP server for alert emails |
| `SMTP_PORT` | `587` | SMTP port |
| `SMTP_USER` | | SMTP username |
| `SMTP_PASS` | | SMTP password (for Gmail, an App Password) |
| `SMTP_USE_TLS` | `true` | `true` = STARTTLS, `false` = encrypted from the first byte (SMTPS, usually port 465) |
| `WEBUI_PASSWORD` | *(GUI off when unset)* | Password for the [Web GUI](#web-gui) (any username). Only settable in `.env` |
| `WEBUI_PORT` | `9292` | Port the Web GUI listens on (part of the container's port mapping) |
| `FAVORITES_ENABLED` | `false` | Turn on the [favorites job](#favorites-heart-a-title-to-protect-it-and-upgrade-a-movie). Needs `RADARR_URL`/`RADARR_API_KEY`. |
| `FAVORITES_DRY_RUN` | `true` | With the job enabled, only log what it would do — no Radarr/Sonarr/SABnzbd change, no database write. Set `false` to go live. The global `DRY_RUN=true` also forces a dry run. |
| `FAVORITES_FROM_PROFILE` | | Radarr quality profile **name** a hearted movie must be on to be upgraded. Required when the job is enabled. |
| `FAVORITES_TO_PROFILE` | | Radarr quality profile **name** a hearted movie is moved to. Required when the job is enabled. |
| `FAVORITES_TAG` | `favorites` | Tag written to Radarr and Sonarr (created if missing). Lowercase `a-z`, `0-9`, `-`. Not `leave-early`, which lets a title go. With `KEEP_MODE` it must not look like a Seerr request tag (`3-name`): then nothing is decided, and new hearts still write that tag, so take it off by hand afterwards. |
| `FAVORITES_TAG_SERIES` | `true` | Also tag hearted shows (and shows with a hearted season/episode) in Sonarr. `false` = movies only. |
| `FAVORITES_SAB_PRIORITY` | `high` | SABnzbd priority for an upgraded movie's download: `low`, `normal`, `high`, `force`. `normal` leaves it alone; `high` and `force` only ever raise a job. A paused job is not touched. |
| `FAVORITES_CHECK_INTERVAL_SECONDS` | `45` | How often to look for new hearts. Rides on the playback check, so values below `PLAYBACK_CHECK_INTERVAL` have no extra effect. |
| `FAVORITES_JELLYFIN_USER_IDS` | `JELLYFIN_USER_IDS` | Comma-separated Jellyfin user IDs whose hearts count. |
| `HISTORY_USERS` | | Comma-separated Jellyfin user IDs whose plays are recorded in the [viewing log](#viewing-log). Empty = nobody. |
| `KEEP_MODE` | `off` | `off`, `dry-run` or `on`: stars and removed hearts decide what a cleanup tool may remove, see [What stays](#what-stays-stars-and-hearts). |
| `KEEP_STAR_THRESHOLD` | `off` | `1` to `10`: this many stars or more keep a title, fewer let it go early. `off` = stars do nothing. |
| `KEEP_MANAGE_PROFILES` | `false` | Keep films with a Remux file or the favorites tag on `FAVORITES_TO_PROFILE` and all others on `FAVORITES_FROM_PROFILE`. |
| `MAINTAINERR_URL` | | Optional, no key. Maintainerr's rules run at once after a star or heart changes what stays. |

### Finding Your Seerr User ID

The `SEERR_USER_ID` setting controls which Seerr user Trakt discovery requests are attributed to. This matters if you use a cleanup tool (e.g. Maintainerr or Jellysweep) that acts on content based on who requested it.

**Option A — Seerr web UI:**
1. Go to **Settings → Users**
2. Click **Edit** on the user you want
3. The numeric ID is in the page URL: `.../settings/users/16/edit` → ID is `16`

**Option B — API:**
```bash
curl -s -H "X-Api-Key: YOUR_SEERR_API_KEY" "http://YOUR_SEERR_URL/api/v1/user" | python3 -c "
import sys, json
data = json.load(sys.stdin)
for u in data.get('results', []):
    print(f'  ID: {u[\"id\"]}, Name: {u.get(\"displayName\", \"?\")}, Email: {u.get(\"email\", \"?\")}')
"
```

Set `SEERR_USER_ID` in your `.env` to the numeric ID of the desired user. If not set, requests are attributed to the API key owner (typically the admin account).

---

## CLI Commands

Run these from your server terminal:

### View Logs
```bash
docker logs -f cascade-media
```

### List All Processed Series
```bash
docker exec cascade-media python /app/media_automation.py list
```
Shows every series the script has processed, with Sonarr IDs and timestamps, and the seasons that wait for their first play or are being fetched.

### Reprocess a Specific Series
```bash
docker exec cascade-media python /app/media_automation.py reprocess <sonarr_id>
```
Clears the series from the database and reprocesses it. Use this if monitoring got set wrong or you want to re-run the logic. If new shows start small, episodes watched before it no longer count for the next season; without previews, switch that season on in Sonarr.

**How to find the Sonarr ID:**
1. **From the list command:** Run `docker exec cascade-media python /app/media_automation.py list` to see all processed series with their IDs
2. **From Sonarr UI:** Go to the series page in Sonarr and look at the URL - it will be `http://your-sonarr:8989/series/<series-name>`. Click on the series to open the detail page, then check the browser's address bar or network tab for the numeric ID
3. **From Sonarr API:** Visit `http://your-sonarr:8989/api/v3/series?apikey=<your-api-key>` and search for your series in the JSON response - the `id` field is the Sonarr ID

### Manually Trigger a Full Run
```bash
docker exec cascade-media python /app/media_automation.py
```
Runs the full polling cycle immediately: checks for new series, checks watch progress, cleans up stale DB entries. If one step fails, the others still run, and the last log line names it.

### Process a Single Series (Webhook Mode)
```bash
docker exec cascade-media python /app/media_automation.py webhook <sonarr_id>
```
Processes a single series as if it just arrived via webhook. Queries Seerr for the requested season(s) and sets monitoring accordingly.

### Check Active Playback
```bash
docker exec cascade-media python /app/media_automation.py playback
```
Checks Jellyfin once for somebody who starts an episode, and goes on with the seasons that are being fetched.

### Run Catch-up for Existing Series
```bash
docker exec cascade-media python /app/media_automation.py catchup
```
One-time processing for series that were already in Sonarr before this script was installed. Respects seasons that already have downloaded files. If new shows [start small](#new-shows-that-start-small), a season that has no more files than such a start waits for its first Play like a new one; nothing is searched for it.

### Dry Run
```bash
docker exec cascade-media python /app/media_automation.py --dry-run
```
Logs what changes would be made without actually modifying anything. `--dry-run` works with `media_automation.py`, `trakt_discovery.py`, `favorites.py` and `keep.py undo`, and only for that one command; the running container is not affected. It also wins over a `DRY_RUN` value saved in the Web GUI, which `docker exec -e DRY_RUN=true` does not.

> **Needs v1.13.2 or newer.** Older versions ignore the flag and run for real; use `docker exec -e DRY_RUN=true cascade-media …` there.

Not covered: `auth`, `reauth` and `reset`. They always change the stored data, so they refuse `--dry-run`.

### Show Help
```bash
docker exec cascade-media python /app/media_automation.py help
```

### Back Up, Check and Restore
`ops.py` *(v1.13.2+)* looks after the data folder. It never prints a password, a key or a title.

```bash
docker exec cascade-media python /app/ops.py backup before-update     # database + saved settings, keeps the newest 14
docker exec cascade-media python /app/ops.py verify                   # compare with the newest backup; exit code 1 if something is lost or a setting differs
docker exec cascade-media python /app/ops.py report --hours 26        # version, runs, open alerts, counts
docker exec cascade-media python /app/ops.py set LOG_LEVEL=DEBUG      # save settings through the Web GUI's own checks
docker exec cascade-media python /app/ops.py restart                  # restart the scheduler and wait until it is healthy
```

A backup is a folder in `<data>/backups/`, named after its time (UTC) and label, with the database, `gui_settings.json` and a list of row counts and non-secret settings. It is safe while the container runs. The files hold your Trakt sign-in and API keys, so treat them like the originals. Don't copy the `.db` file yourself instead: the newest rows are in the `-wal` file next to it.

```bash
docker exec cascade-media python /app/ops.py restore <backup> --settings   # the saved settings only
```

Restoring the database (`restore <backup> --db`) needs a stopped container. It keeps your current Trakt sign-in if it is newer than the one in the backup, and puts the replaced files aside instead of deleting them:

```bash
docker compose stop
docker compose run --rm cascade-media python /app/ops.py restore <backup> --db
docker compose up -d
```

`<backup>` is the folder's name or its label. `verify` also reports a setting you changed yourself since the backup.

`set` and `restart` need the Web GUI (`WEBUI_PASSWORD`). `rehearsal /data/<new folder>` writes a copy of the database and the saved settings for a trial container (delete it afterwards): always a dry run, without AI or alerts, and unable to renew your Trakt sign-in.

## Update to Latest Version

The easiest way to update is the bundled helper script, which pulls the latest code **and** image, recreates the container, and cleans up the old image:

```bash
./update.sh
```

**Why not just `docker compose pull`?** `docker compose pull` updates only the container *image*. It does **not** touch the on-disk files in your checkout — `.env.example`, this `README.md`, the `docker-compose.yml`, and `CHANGELOG.md` all live in git, not the image. To get new env-var defaults, docs, and compose changes you need a `git pull` as well. `update.sh` does both:

- fetches upstream and shows the incoming commits;
- **stops and shows the diff** if `docker-compose.yml` or `update.sh` itself changed upstream (they decide how the container — and this root-run script — execute), so you review them before re-running with `./update.sh --yes`;
- fast-forwards the checkout (`git merge --ff-only`), then `docker compose pull`, `docker compose up -d --force-recreate`, `docker image prune -f`.

If you prefer to do it by hand (image only, no on-disk file updates):

```bash
docker compose pull && docker compose up -d
```

Verify the new image is healthy:

```bash
docker compose ps                            # wait for STATUS to show (healthy) — 30-60s
docker logs cascade-media --tail 20       # confirm no startup errors
```

To pin to a specific version instead of `:latest`, edit the `image:` line in `docker-compose.yml`:

```yaml
image: ghcr.io/normalee1993/cascade-media:1.13.2   # any version in CHANGELOG.md, without the "v"
```

Released versions and their changes are documented in [CHANGELOG.md](./CHANGELOG.md).

## Container Operations

The container is designed to run unattended. Several operator-facing behaviors were added in v1.2.0 — none require configuration, but knowing they exist helps when something goes wrong.

### Health checks
A built-in Docker `HEALTHCHECK` probes the webhook HTTP server (`WEBHOOK_PORT`, default 9191) every 30 seconds. If the scheduler or its webhook listener wedges, or the playback check stalls, the container is marked unhealthy and surfaces in `docker compose ps` (and Unraid's container view).

```bash
docker compose ps                                                   # column "STATUS" shows (healthy)
docker inspect cascade-media --format '{{.State.Health.Status}}' # → "healthy"
docker inspect cascade-media --format '{{json .State.Health}}'   # full probe history
```

### Alerts
With a webhook or email configured (`ALERT_*`, `SMTP_*`), the container tells you when it needs you:

| Alert | When |
|---|---|
| Trakt sign-in | The sign-in is missing or has ended, Trakt refuses to renew it, or it was renewed but could not be saved. The mail says whether you have to press **Reconnect** |
| Database readonly | Discovery cannot write to the database |
| The database cannot be used | User 99 has no rights to the data folder or the database file, or the file is damaged *(v1.13.2+)* |
| AI discovery failure | The AI call failed; the other lists still ran |
| Favorites job | A quality profile name does not exist, or a change in Radarr/Sonarr failed (at most once a day per kind) |
| No new titles since … | Discovery is on, but no run finished successfully for 26 hours. Not while `DRY_RUN` is on *(v1.13.2+)* |
| The nightly search asked for nothing | Discovery is on, and three good runs in a row requested no title. Not while `DRY_RUN` is on *(v1.13.2+)* |
| … has not answered for 3 hours | Sonarr, Radarr, Jellyfin, SABnzbd or Seerr cannot be reached or refuses the API key; you also hear when it works again *(v1.13.2+)* |
| The playback check hangs | The loop had to be restarted twice within a day, or is switched off *(v1.13.2+)* |
| Many seasons were switched on in Sonarr | Seasons that wait for their first play were switched on in more than 3 shows at once; nothing is fetched *(v1.16.0+)* |
| SABnzbd has stopped: its disk is full | Somebody waits for episodes, but SABnzbd is paused and has no room *(v1.16.0+)* |
| Many downloads were removed | The queue guard took 5 downloads out within 24 hours and found one more; it only looks until you let it go on *(v1.17.0+)* |
| The same title was refused three times | Within 24 hours; something keeps grabbing it *(v1.17.0+)* |

The last eight are remembered across restarts: one message, a reminder after three days if nothing changed, and at most six a day in total. Test your channels with [`test-alert --verify`](#test-alert---verify--confirm-alert-delivery).

### Memory
`docker-compose.yml` caps the container at 768 MB. Normal use is far below that; the room is for the poll, a webhook and discovery running at the same moment. If memory does run out, the kernel should stop such a run rather than the scheduler.

### Non-root user
The container runs as **UID 99 GID 100** — Unraid's `nobody:users` convention. On Unraid this matches `/mnt/user/appdata/*` ownership so the bind mount works without any host-side `chown`. On other Linux hosts you may need to make the data directory writable by UID 99:

```bash
chown -R 99:100 /path/to/your/data/dir
```

### Log rotation
Docker's `json-file` driver is configured in `docker-compose.yml` to cap logs at 10MB per file × 5 files (~50MB total). Rotation is automatic — `docker logs cascade-media` always works regardless of how long the container has been running.

### Graceful shutdown
The scheduler handles SIGTERM and SIGINT cleanly. `docker stop cascade-media` typically exits in ~1 second: the background loops wake from their sleeps, the webhook HTTP server is shut down, and the worker pool cancels pending tasks. If a Trakt renewal is on its way at that moment, the stop waits until the new sign-in is saved, 25 seconds at most *(v1.13.3+)*. `docker-compose.yml` sets `stop_grace_period: 30s` to give the scheduler room to drain in-flight subprocess work before Docker escalates to SIGKILL.

## How the Database Works

The container keeps its memory in a SQLite database at `/data/media_automation.db` (persisted via Docker volume): which series are set up, which seasons are unlocked, wait for their first play or are being fetched, which downloads were moved up, what discovery has looked at and requested, your Trakt sign-in, which hearts were handled, and when the background runs last worked. Every table is described in [SYSTEM_DOCUMENTATION.md](./SYSTEM_DOCUMENTATION.md#database-schema).

Entries for series that no longer exist in Sonarr (e.g. removed by a cleanup tool) are deleted automatically. You never need to edit the database by hand under normal operation.

### Where the data lives (and why renaming the container is safe)

The SQLite database **and** the Trakt OAuth token live on the **host** data folder — the path you bind-mount to `/data` — not inside the container. In `docker-compose.yml` that mapping is `${DATA_DIR:-./data}:/data`; on Unraid the template default is `/mnt/user/appdata/cascade-media`. Because all persistent state is on the host, the container itself is disposable:

- **Renaming the container is non-destructive.** The container was historically named `media-automation` and is now standardized on `cascade-media`. Renaming does **not** touch or orphan your data — just keep the **same** `/data` mapping when you recreate. The safe sequence is **stop → rm → recreate** with the identical volume mapping:

  ```bash
  docker stop cascade-media
  docker rm cascade-media
  docker compose up -d        # recreates as cascade-media, same ${DATA_DIR}:/data mapping
  ```

  Your DB and Trakt token persist across the rename — no re-authentication needed. (If you previously set `DATA_DIR`, keep it pointed at the same host folder.)

- **Keep the data dir on a cache-backed path, not the FUSE share.** Point `DATA_DIR` at a pool/cache-backed location (e.g. `/mnt/cache/appdata/cascade-media`) rather than the Unraid FUSE user share (`/mnt/user/...`). SQLite uses WAL mode, and WAL's memory-mapped locking can be flaky on `shfs`/FUSE, which can surface as intermittent "database is locked" or readonly errors — exactly the kind of write failure that can lose a rotated Trakt token. A cache/pool path avoids the FUSE layer entirely.

## Security

cascade-media holds full-admin API keys for Sonarr, Radarr, Seerr, Jellyfin and SABnzbd, so treat the container and its `/data` folder as sensitive.

- **Webhook secret.** `WEBHOOK_SECRET` is required for webhooks (see [Setup](#1-configure-sonarr-webhook)). Without it anyone who can reach port 9191 — including a malicious web page opened on your LAN — could make the scheduler re-process arbitrary series. The listener also rejects non-JSON bodies, validates the series id, limits request headers to 32 KiB, caps concurrent connections (`MAX_WEBHOOK_CONNECTIONS`) and queued series (`MAX_PENDING_WEBHOOKS`), and tears down connections after 30 s.
- **Network.** API keys travel in request headers (SABnzbd's in the query string). Use `https://` URLs for any service outside your LAN; `validate` flags plain-`http://` URLs to public hosts. Redirects to another host are refused rather than followed with the key attached.
- **Files.** The database (Trakt access + refresh tokens, viewing history) and the `ai_*.txt` artifacts are created group-only (`umask 007`; DB `0660`, artifacts `0640`). Don't share the appdata folder over SMB/NFS to untrusted users.
- **Logs.** URLs and errors are redacted (API keys, tokens, `user:pass@` in URLs) even at `LOG_LEVEL=DEBUG`, and the full Gemini prompt is never logged — it is written to `ai_prompt_last.txt` instead.
- **Container hardening.** `docker-compose.yml` (and the Unraid template's Extra Parameters) run the image read-only with `/tmp` as tmpfs, all capabilities dropped and `no-new-privileges`. The application code in `/app` is root-owned and not writable by the runtime user.
- **Supply chain.** Python dependencies are hash-pinned in `requirements.txt`, the base image is digest-pinned, GitHub Actions are pinned to commit SHAs, and Dependabot proposes updates. `update.sh` refuses to apply upstream changes to `docker-compose.yml`/`update.sh` without review.
- **AI discovery** sends your library and viewing history to Google — see the privacy note under [AI-Powered Discovery](#ai-powered-discovery-gemini).

## Troubleshooting

**Show downloaded all seasons instead of just the requested one**
- Check that `SEERR_API_KEY` is set. Without it, the script can't determine which season was requested and falls back to Season 1.
- Check logs for "Seerr: Found request for..." to verify the lookup worked.

**Webhook was skipped**
- "Poll script already running, skipping" in the logs is about polling runs, not webhooks. Webhooks have their own queue and run up to three at a time.
- "Webhook refused" or "Webhook rejected" says what is wrong, usually the [secret](#1-configure-sonarr-webhook).
- The series will still be picked up on the next poll cycle (every 15 minutes by default).

**Download stuck in the Sonarr/Radarr queue ("Manual Import required")**
- Symptom: a completed download sits in Activity → Queue as `importBlocked`/`importPending` with *"Found matching series/movie via grab history, but release was matched to series/movie by ID. Automatic import is not possible."*
- Cause: the release name doesn't parse to the title in your library (e.g. `Battlestar.Galactica.2005.S02E01...` is stamped with the season's air-year and doesn't map to library entry `Battlestar Galactica (2003)`), so the *arr can only match by grab-history ID and refuses to auto-import as a safety measure. There is no "force import by ID" toggle in stable Sonarr/Radarr.
- Manual fix: Activity → Queue → click the ⚠️ on the item → **Manual Import** → tick the file (series/episode are pre-filled) → **Import**.
- Stop it re-grabbing the same offender: add a Release Profile *Must Not Contain* rule or a Custom Format that scores down the mis-named release group / wrong-year releases.
- Automatic: with `AUTO_IMPORT_BLOCKED=true` (default) the scheduler clears these itself each cycle — see [Matched-by-ID auto-import](#matched-by-id-auto-import). Items it skips (rejected files, samples, two files for one episode) are logged and still need the manual fix above.

**Hearted a movie and nothing happened**
- The job is off unless `FAVORITES_ENABLED=true`, and logs only (`[DRY RUN] Would upgrade …`) until `FAVORITES_DRY_RUN=false`. The startup log line `Favorites job: …` shows which mode it is in.
- Run `validate`: a `✗ Favorites profiles` line means a profile name doesn't match Radarr (it lists the names Radarr has).
- `… is not in Radarr; skipping` — the movie is matched by TMDB id and isn't in Radarr. It is re-checked every 15 minutes.
- The heart must belong to a user in `FAVORITES_JELLYFIN_USER_IDS` (default: `JELLYFIN_USER_IDS`).
- Without `KEEP_MODE` a movie is handled once. `docker exec cascade-media python -u /app/favorites.py status` shows what was already processed; a movie upgraded earlier and moved back by hand is deliberately left alone.
- Upgraded but still the old file: no better release was available at search time. Radarr keeps the movie monitored on the new profile and grabs one when it appears.

**A new show has only a few episodes**
- That is [how new shows start](#new-shows-that-start-small) if `NEW_SHOW_FIRST_EPISODES` is not 0. Press Play on any of them, or switch the season on in Sonarr, and the rest follows.

**Want to change what season is downloaded**
- Use the `reprocess` command after adjusting the request in Seerr.

**Some episodes of an unlocked season are missing**
- Up to v1.13.3, episodes that were announced *after* a season was unlocked were never fetched. v1.13.4 fixes that and fetches the missed ones once, by itself, at the first poll after the update. It leaves episodes alone whose files were deleted.
- If the log says that too many were found and nothing was changed, switch on the season and its episodes in Sonarr and start a search there.

**Watch progress not triggering next season**
- Verify the user's Jellyfin ID is in `JELLYFIN_USER_IDS`.
- Check that the watch threshold has been met (default 75%).
- Run `docker exec cascade-media python /app/media_automation.py` to trigger a manual check.

**Got an alert email about the Trakt sign-in or "Database readonly"**
- "Trakt needs a new sign-in", "Token persistence failure" or "The Trakt sign-in has ended": sign in again (below). "Trakt refuses to renew the sign-in": the mail names Trakt's reason, usually a wrong client ID or secret. "The Trakt sign-in could not be renewed": nothing to do, it is tried again.
- Check who owns the database file on the host, in the folder that is mapped to `/data` (`DATA_DIR`): `stat <data folder>/media_automation.db` — it should say uid 99, gid 100, mode 0660. If the container can't write to the DB, the new sign-in is lost *after* Trakt has already replaced the old one, locking you out until you sign in again.
- Fix it in the server's own terminal: `chown 99:100 <data folder>/media_automation.db*` and `chmod 660 <data folder>/media_automation.db*`. This can't be done with `docker exec`: since v1.11.0 even root inside the container has no right to change file owners.
- Sign in again (~1 min): **Reconnect Trakt** under **System > Trakt account** in the [Web GUI](#web-gui), or `docker exec cascade-media python -u /app/trakt_discovery.py auth`. Visit the address it shows, enter the 8-character code, approve. The new sign-in is saved automatically.
- Confirm with `docker exec cascade-media python -u /app/trakt_discovery.py discover --dry-run` — should show "Loaded N watched shows / movies from Trakt history" with no readonly errors.

**Got a "has not answered for 3 hours" alert** *(v1.13.2+)*
- The message says what went wrong: no connection (the service is off, or its address changed), or it refuses the API key. Fix it, then press **Test connections** in the [Web GUI](#web-gui). A second message confirms that the service works again.

**Container reports unhealthy** *(v1.2.0+)*
- Read the probe history: `docker inspect cascade-media --format '{{json .State.Health}}'`. Repeated non-zero `ExitCode` entries mean the webhook server is not responding on port 9191, or answers 503 because the playback check has stalled (v1.11.0+; a fresh check is started automatically).
- Verify port 9191 isn't being claimed by another process on the host.
- Check container logs: `docker logs cascade-media --tail 50`. A wedged Trakt discovery loop or stalled subprocess will usually show up here.
- Recover by restarting: `docker compose restart cascade-media`.

**Permission denied errors on /data after upgrading to v1.2.0+**
- The container now runs as UID 99 GID 100 (non-root). On Unraid this matches `/mnt/user/appdata` ownership by default — no action needed.
- On other Linux hosts where the data directory is owned by a different UID, fix with `chown -R 99:100 /path/to/your/data/dir` then `docker compose restart`.
