# Cascade Media - Complete System Documentation

> Purpose: reference for how the Cascade Media automation system works inside: files, processes, tables, API calls and flows.
>
> What each fact's home is: settings (name, default, meaning) → `webui/schema.py`, copied into the [README table](./README.md#environment-variables); what changed when → [CHANGELOG.md](./CHANGELOG.md); how to use a feature → [README.md](./README.md). `tests/test_docs_sync.py` fails when a setting or a table is missing here.

---

## Table of Contents

1. [Required external configuration](#required-external-configuration)
2. [System Overview](#system-overview)
3. [Architecture](#architecture)
4. [File Inventory](#file-inventory)
5. [scheduler.py - The Orchestrator](#schedulerpy---the-orchestrator)
6. [media_automation.py - Core TV Automation](#media_automationpy---core-tv-automation)
7. [season_starts.py - New shows start small](#season_startspy---new-shows-start-small)
8. [force_queue.py - The order in SABnzbd](#force_queuepy---the-order-in-sabnzbd)
9. [queue_guard.py - No repeats, clean queue](#queue_guardpy---no-repeats-clean-queue)
10. [estimator.py - How long the disks last](#estimatorpy---how-long-the-disks-last)
11. [viewing_log.py - What was played](#viewing_logpy---what-was-played)
12. [trakt_discovery.py - Content Discovery Engine](#trakt_discoverypy---content-discovery-engine)
13. [favorites.py - Favorites Job](#favoritespy---favorites-job)
14. [keep.py - What stays](#keeppy---what-stays)
15. [webui/ - Settings Web GUI](#webui---settings-web-gui)
16. [Shared modules: settings, db, alerts, ops](#shared-modules-settings-db-alerts-ops)
17. [Environment Variables - Complete Reference](#environment-variables---complete-reference)
18. [Database Schema](#database-schema)
19. [API Integrations](#api-integrations)
20. [Execution Flows](#execution-flows)
21. [Filter Pipeline](#filter-pipeline)
22. [Docker and Deployment](#docker-and-deployment)

---

## Required external configuration

cascade-media relies on two settings outside its own `.env` to work correctly. Both must be configured before the cascade behaves as designed.

### 1. Sonarr webhook → cascade-media :9191

Sonarr → Settings → Connect → add a new **Webhook**:

- **Name:** cascade-media (anything)
- **URL:** `http://<cascade-media-host>:9191`
- **Method:** POST
- **Username / Password:** any username; the password must equal `WEBHOOK_SECRET` (v1.11.0+). Alternatively append `?token=<WEBHOOK_SECRET>` to the URL.
- **Triggers:** check **On Series Add** only (the only event cascade-media handles)

Without this, new series in Sonarr are only picked up by the next poll (`RUN_INTERVAL_MINUTES`). Without `WEBHOOK_SECRET` set, every webhook is answered 403 — same effect.

Webhook server hardening (v1.11.0): auth checked before the body is read (401 wrong/missing secret, 403 none configured); `Content-Type: application/json` required (415 otherwise — blocks cross-site form posts); bodies over 1 MiB refused (413); `series.id` must be a positive 32-bit int (400); already-queued ids are deduplicated and at most `MAX_PENDING_WEBHOOKS` (50) distinct series wait for a worker (503 beyond); request line + headers limited to 32 KiB (431); at most `MAX_WEBHOOK_CONNECTIONS` (8) concurrent connections, each torn down after 30 s total; all logged fields are control-character-escaped and truncated.

### 2. Jellyseerr/Overseerr → "Enable Automatic Search" UNCHECKED

Jellyseerr → Settings → Services → Sonarr → [your Sonarr server] → edit (pencil icon) → **uncheck "Enable Automatic Search"** → Save. Repeat for each Sonarr server (e.g. a 4K-only instance).

**Why this is required.** When Seerr creates a series in Sonarr with `addOptions.searchForMissingEpisodes: true` (the Seerr default), Sonarr immediately queues a `MissingEpisodeSearch` command. That command snapshots every monitored episode ID at queue time — when Sonarr's default makes every episode `monitored=true` — and serially grabs them over ~60–120 seconds. The running command does NOT re-check episode `monitored` state per iteration, and Sonarr returns `409 Conflict` for any `DELETE /api/v3/command/{id}` against a command in `started` status (and commands transition `queued → started` in <1 second). No code-level fix in cascade-media can intercept this in time.

With auto-search disabled at the Seerr layer, Seerr passes `searchForMissingEpisodes: false` when creating the series in Sonarr. No `MissingEpisodeSearch` fires. cascade-media's own searches (`SeasonSearch` for the target season and `EpisodeSearch` for the previews, or one `EpisodeSearch` if the show starts small) at ~T+17 s are the ONLY searches that run, with monitoring already correct before they trigger.

**Cost:** ~15 second delay between Seerr "Request" and first NZB grab (vs. ~2 s with auto-search on). Movies (Radarr) are unaffected — different setting, different code path.

**History.** Initially attempted in cascade-media code: v1.2.2 (bulk PUT + reorder, narrowed window to 250 ms) and v1.2.3 (`cancel_sonarr_auto_search`, DELETE the command on webhook arrival). Both insufficient — v1.2.2 left Sonarr's enumerated snapshot intact; v1.2.3 hit 409 Conflict because the command was already `started` by the time cascade-media's webhook handler completed its `GET /api/v3/command` + targeted `DELETE`. Moved to the Seerr config layer in v1.2.4 (2026-05-25) and validated end-to-end on Jellyseerr v3.2.0.

---

## System Overview

Cascade Media is an automated media management system that:

1. **Discovers** new movies and TV shows via Trakt (trending, popular, anticipated, recommended, watchlist) and, optionally, an AI model
2. **Requests** discovered content through Seerr (which routes to Sonarr/Radarr for downloading)
3. **Manages TV show downloads intelligently** - only downloads the requested season, or its first episodes, + Episode 1 of other seasons as "previews"
4. **Monitors watch progress** via Jellyfin - when a user watches enough of a season, automatically unlocks the next
5. **Detects active playback** - when a user starts an episode of a season that is not complete yet, fetches the rest of it at once
6. **Boosts download priority** in SABnzbd for actively-watched content
7. **Protects favorites** (optional) - a Jellyfin heart tags the title for cleanup tools and upgrades a movie
8. **Says when something is wrong** - by mail or webhook, also when a part of it silently stops

### The "Cascade" Philosophy

Instead of downloading entire series upfront, the system creates a cascade effect:
- The requested season downloads immediately: all of it, or only its first episodes (`NEW_SHOW_FIRST_EPISODES`)
- Episode 1 of every other season downloads as a preview
- When a user watches ~75% of a season, the next season auto-unlocks
- When a user starts playing a preview, or an episode of a season that started small, that full season unlocks immediately
- This continues cascading through all seasons as the user watches

---

## Architecture

```
                    +-----------------+
                    |   Trakt API     |  (Content Discovery)
                    +--------+--------+
                             |
                    +--------v--------+
                    | trakt_discovery  |  Discovers and filters content
                    |     .py          |  Requests via Seerr
                    +--------+--------+
                             |
                    +--------v--------+
                    |     Seerr       |  (Request Management)
                    +--------+--------+
                             |
               +-------------+-------------+
               |                           |
      +--------v--------+        +--------v--------+
      |     Sonarr      |        |     Radarr      |
      |   (TV Shows)    |        |    (Movies)     |
      +--------+--------+        +--------+--------+
               |                          |
      +--------v--------+        +--------v--------+
      | media_automation |        |  favorites.py   |  Heart -> profile, tag
      |       .py        |        +-----------------+
      +--------+--------+   Monitors, unlocks, boosts
               |
     +---------+---------+----------+
     |                   |          |
+----v-----+    +--------v---+  +--v----------+
| Jellyfin |    |  SABnzbd   |  |   Sonarr    |
| (Watch   |    | (Download  |  | (Episode    |
|  Progress|    |  Priority) |  |  Monitoring)|
+----------+    +------------+  +-------------+


SCHEDULER (scheduler.py) orchestrates everything:
  In child processes, one Python start each:
  - Main poll loop: every 15 min -> media_automation.py
  - Sonarr webhook on port 9191 -> media_automation.py webhook <id>
  - Trakt discovery: daily at the configured time -> trakt_discovery.py discover
  - Small jobs: after every poll -> housekeeping.py
  - Startup catch-up (off by default): once -> media_automation.py catchup
  In its own process:
  - Playback loop: every 45 s -> steps "playback", "season-fetch", "force-queue",
    "queue-guard", "favorites" and "keep"
  - Watchdog: every 60 s, and every 15 min the check for silent stops (alerts.py)
  - Settings web GUI on port 9292 (webui/)
```

---

## File Inventory

| File | Purpose |
|------|---------|
| `scheduler.py` | Orchestrator - scheduling, authenticated webhook server, playback loop and its watchdog, concurrency |
| `media_automation.py` | TV show lifecycle - monitoring, unlocking, queue management; matched-by-ID auto-import (Sonarr and Radarr); the HTTP helpers for all services in the house |
| `season_starts.py` | New shows start small, and the fetch of every unlocked season (v1.16.0) |
| `force_queue.py` | The order of those downloads in SABnzbd (v1.16.0) |
| `queue_guard.py` | Takes repeated and refused downloads out of the queues of Radarr and Sonarr (v1.17.0) |
| `estimator.py` | What the weekly numbers mean for the disks (v1.18.0). Informs only |
| `viewing_log.py` | What the chosen people watched, and for how long (v1.19.0) |
| `trakt_discovery.py` | Content discovery - Trakt + TMDB + Seerr with 13-stage filter + AI (Gemini) source, `validate`, `test-alert` |
| `taste_profile.py` | Statistical taste profile for AI discovery (v1.10.0) - Trakt/TMDB/Jellyfin stats rendered into the prompt |
| `favorites.py` | Favorites job (v1.12.0) - Jellyfin hearts -> Radarr profile upgrade + tag, Sonarr tag, SABnzbd priority |
| `keep.py` | What stays (v1.14.0) - stars, hearts and hand-written tags -> `favorites` and `leave-early` tags, film profiles |
| `trakt_ratings.py` | Copy of the Trakt ratings; tells stars from thumbs of streaming apps (v1.14.0) |
| `people.py` | Jellyfin accounts, the star-giver, Seerr numbers (v1.14.0) |
| `maintainerr.py` | Client for Maintainerr: rules, "Leaving Soon", rule run (v1.14.0) |
| `housekeeping.py` | Small background jobs in a child process after every poll (v1.14.0) |
| `security_utils.py` | Shared helpers (v1.11.0) - log/exception redaction, Retry-After clamp, safe logging, prompt sanitizing, private file writes |
| `version.py` | The version of this code (added in v1.13.2); equals the newest section of CHANGELOG.md |
| `settings.py` | Live, typed access to the settings (v1.13.2) |
| `db.py` | Shared database helpers and the tables added from v1.13.2 on |
| `alerts.py` | Mail and webhook delivery, alerts that remember across restarts, the check for silent stops (v1.13.2) |
| `trakt_client.py` | The Trakt sign-in (v1.13.3): addresses, headers, stored tokens, and the only place that renews them |
| `ops.py` | Operator commands: backup, verify, report, set, restart, rehearsal, restore (v1.13.2) |
| `webui/overlay.py` | GUI settings overlay (v1.13.0) - layers `gui_settings.json` over the container environment; called first by every entrypoint |
| `webui/schema.py` | Catalogue of every setting, by page: type, default, limits, help, restart flag. **Must change with `.env.example`** |
| `webui/server.py` | Password-protected GUI HTTP server (thread of the scheduler): login, cross-site check, route tables, configuration, restart |
| `webui/features.py` | Which part is live, in dry run or off, and what waits for a restart (v1.15.0) |
| `webui/panels/` | Routes of the page's panels: `status.py`, `trakt.py`, `keep.py`, `shows.py` (v1.16.0), `queue.py` (v1.17.0), `estimator.py` (v1.18.0), `people.py` (v1.19.0), and `lookup.py` for names (v1.15.0) |
| `webui/runs.py` | The last poll, in memory (v1.15.0) |
| `webui/db.py` | Read-only database queries for the panels (v1.15.0) |
| `webui/jobs.py` | Longer work in child processes, with progress (v1.15.0) |
| `webui/trakt_auth.py` | Trakt connection status + device-code sign-in for the GUI |
| `webui/static/` | The page: `index.html`, `app.css` (Dracula palette), `js/` (the scripts), `logo.svg`, `tmdb.svg` |
| `requirements.txt` | Hash-pinned Python dependencies used by the Dockerfile and CI |
| `docker-compose.yml` | Docker Compose service definition (read-only, capabilities dropped, 768 MB) |
| `Dockerfile` | Container build (digest-pinned python:3.11-slim + hash-pinned deps; copies every `*.py` in the root and `webui/`; `/app` root-owned) |
| `.dockerignore` | Keeps tests, docs, notes and local data out of the build |
| `update.sh` | Update helper - fast-forward only; asks for `--yes` when compose or the script itself changed |
| `.env.example` | Environment variable template |
| `.github/workflows/docker-build.yml` | CI/CD for GHCR publishing (tests, SHA-pinned actions) |
| `.github/dependabot.yml` | Weekly update PRs for actions, the base image and pip |
| `templates/cascade-media.xml` | Unraid Community Applications template |
| `tests/` | Unit tests (stdlib `unittest`, no network). `test_docs_sync.py` compares the documents with the code. `demo_data.py` writes a database of invented titles and can serve the page with it, `webui_fixtures.py` and `js/` run the page in a stub browser |
| `docs/roadmap/` | Hand-off files per release and the shared conventions |
| `README.md`, `CHANGELOG.md` | User documentation; what each release changed |
| `logo.svg` / `logo.png` | Icon. Unraid needs the PNG (it caches icons as `.png` and cannot show an SVG) |
| `LICENSE` | MIT License |

Files the container writes, all in the data folder (`/data`):

| File | Content |
|------|---------|
| `media_automation.db` (+ `-wal`, `-shm`) | SQLite database, see [Database Schema](#database-schema) |
| `gui_settings.json` | Settings saved in the web GUI, API keys included |
| `ai_prompt_last.txt`, `ai_response_last.txt`, `ai_taste_profile.txt` | What the last AI call sent and received |
| `backups/<UTC time>_<label>/` | Backup sets of `ops.py`, the newest 14 |
| `.lock-<name>` | Empty files for locks between processes (`db.lock`) |

---

## scheduler.py - The Orchestrator

### Purpose
Entry point for the Docker container. Manages scheduling, concurrency, and the webhook HTTP server.

### Threads

All but the main thread are daemon threads.

| Thread | Runs | Purpose |
|--------|------|---------|
| Main | always | Prepares the database, starts the others, then the poll loop every `RUN_INTERVAL_MINUTES` with housekeeping after each poll; handles SIGTERM/SIGINT |
| Webhook server | always | `BoundedThreadingHTTPServer` on `WEBHOOK_PORT`. Each connection gets a thread and a 30 s deadline timer, at most `MAX_WEBHOOK_CONNECTIONS` at once |
| Webhook workers (3) | always | One child process per queued series, so up to three webhooks run side by side |
| Playback loop (`playback-<n>`) | always | Every `PLAYBACK_CHECK_INTERVAL` seconds its steps, one after another: `viewing-log` (`viewing_log.record`, 10 s in total), `playback` (`media_automation.check_active_playback`, 30 s in total), `season-fetch` (`season_starts.drive`, 30 s), `force-queue` (`force_queue.enforce`, 20 s), `queue-guard` (`queue_guard.check`, 30 s), then `favorites` (`favorites.check_favorites`) and `keep` (`keep.check`), 60 s each. 10 s per call, one try. Owns one SQLite connection and one `requests.Session` |
| Playback watchdog | always | Every 60 s: starts a fresh loop if no step finished for max(10 × interval, 15 min); the stale one ends if it ever wakes. Every 15 min: `alerts.tick()` on its own short-lived connection |
| Trakt discovery | `TRAKT_DISCOVERY_ENABLED` | Sleeps until `TRAKT_DISCOVERY_TIME`, then runs discovery as a child process |
| Web GUI (`webui`) | `WEBUI_PASSWORD` set | HTTP server on `WEBUI_PORT`, one thread per request |
| `trakt-signin` | while a sign-in code waits | Asks Trakt every few seconds whether the code was approved |
| `job-<name>` | while a job of the settings page runs | Reads the progress of its child process |

**Steps of the playback loop** (`_loop_step`). Each step has its own error boundary: a failure is logged (with a traceback the first time in a row) and the next step still runs. A heartbeat before and after each step names it, so the watchdog can say which one hung. A step with a time limit runs inside `media_automation.call_policy()`. A database transaction a step left open is rolled back and logged as an error. The loop stops between steps on shutdown or when it was replaced. No step waits for a download (since v1.16.0): what is still to do for a season is in `season_starts`, and every pass goes on from there.

### Locks

| Lock | Kind | Protects |
|------|------|----------|
| `poll_lock` | in process, does not wait | One poll or catch-up at a time; a second one is skipped |
| `trakt_lock` | in process, does not wait | One scheduled discovery run at a time |
| `housekeeping_lock` | in process, does not wait | One housekeeping child at a time |
| `_pending_lock` | in process | The set of queued webhook series (no duplicates, at most `MAX_PENDING_WEBHOOKS`) |
| `_children_lock`, `_playback_state_lock` | in process | Bookkeeping: child processes to stop on shutdown; heartbeat and step |
| `_state_lock`, `_validate_lock` in `webui/server.py` | in process | Saving settings; one connection test at a time |
| `_lock` in `webui/jobs.py` | in process | The list of jobs, so that only one heavy job runs at a time |
| `claim_series_for_processing` | row in `processed_series` | One process sets up a series; a claim older than `STALE_CLAIM_MINUTES` can be taken over |
| `season_starts.claim` | row in `unlocked_seasons` | One caller fetches a season; poll, loop and two viewers can come at the same time |
| `db.claim_every`, `db.once` | row in `app_state` | One caller per interval; a thing that must happen once |
| `db.lock(name)` | file `.lock-<name>` in the data folder | One process at a time; the kernel frees it if the process dies |

There is deliberately no lock around webhooks: the claim in the database already keeps two processes from setting up the same series.

### Script Invocation Matrix

| Script | Command | Trigger | Stopped after |
|--------|---------|---------|---------|
| `media_automation.py` | (none) | Main loop, every `RUN_INTERVAL_MINUTES` | `SCRIPT_TIMEOUT_MINUTES` |
| `housekeeping.py` | (none) | After every poll | 15 min |
| `media_automation.py` | `catchup` | Startup, if `RUN_CATCHUP_ON_START` | `SCRIPT_TIMEOUT_MINUTES` |
| `media_automation.py` | `webhook <id>` | Sonarr SeriesAdd event | `SCRIPT_TIMEOUT_MINUTES` |
| `trakt_discovery.py` | `discover` | Daily at `TRAKT_DISCOVERY_TIME` | `TRAKT_SCRIPT_TIMEOUT` |
| `trakt_discovery.py` | `validate` | **Test connections** in the GUI | 180 s |
| `estimator.py` | `inputs` | The page Storage estimator, when it is opened | 180 s |
| `viewing_log.py` | `import trakt` | **Copy Trakt history** on the page People and viewing log | 15 min |

Child processes get `oom_score_adj` 500: if memory runs out, the kernel stops a child before the scheduler. SIGTERM is passed on to them, and to jobs of the settings page. The playback check runs inside the scheduler since v1.6.0; `media_automation.py playback` still exists for a check by hand.

**Runs are recorded** in `job_runs` (v1.13.2; `discovery`, and since v1.19.0 `import-<source>` with counts only): start, end, `ok` and, on failure, a reason: `timeout`, `database read-only` (exit code 3), `watched history unreadable` (4), otherwise `exit <n>`. Discovery itself adds how many titles it `requested`. Dry runs are not recorded, and a failure to record never stops a run.

### Webhook HTTP Server

- **POST /**: Sonarr webhooks
  - `SeriesAdd`: queued for a worker (200 `triggered` or `already_queued`, 503 `busy`)
  - `Test`: returns 200
  - `Grab`: logged, left to the next poll
  - Unknown: logged and ignored
- **GET /**: health check. 200 `{"status": "running"}`, or 503 `{"status": "degraded", "playback_loop": "stalled"}` while the playback loop is stalled

---

## media_automation.py - Core TV Automation

### Purpose
TV show download lifecycle: initial setup, watch progress monitoring, playback detection, season unlocking, priority boosting.

Movies go Trakt -> Seerr -> Radarr directly and need nothing from this script, with one exception: matched-by-ID auto-import (v1.8.0) also clears Radarr's queue. Its HTTP helpers for Sonarr, Radarr, Jellyfin, Seerr and SABnzbd are used by `favorites.py` and `alerts.py` too. It never imports `scheduler`, `favorites` or `trakt_discovery`, and nothing in the scheduler process imports `trakt_discovery`; `tests/test_imports.py` checks that.

### CLI Commands

| Command | Purpose |
|---------|---------|
| (none) | Run all polling tasks |
| `catchup` | Process all existing series (one-time) |
| `webhook <id>` | Process single series by Sonarr ID |
| `playback` | Check active Jellyfin sessions once, and go on with the seasons that are being fetched |
| `reprocess <id>` | Clear and reprocess a series, `season_starts` included. A dry run clears nothing |
| `list` | Display all processed series, and the seasons that wait or are being fetched |

`--dry-run` works with every command (v1.13.2).

### Core Task Flows

#### Task 1: Initial Monitoring for New Series
1. Fetch all Sonarr series, filter by the date they were added: at least `NEW_SERIES_LOOKBACK_HOURS` back, and back to the last poll that left no new show open (v1.16.0)
2. For each new series:
   - Query Seerr for requested seasons
   - Determine the target seasons: Seerr request > existing files > Season 1
   - Claim the series in the database (one process only)
   - Monitor: ALL episodes for target seasons, E01 only for others, no specials. With `NEW_SHOW_FIRST_EPISODES` above 0: what [`season_plan()`](#season_startspy---new-shows-start-small) says (season flags with `POST /seasonpass`, then bulk `PUT /episode/monitor`)
   - Wait 15s + re-apply monitoring (Sonarr's background tasks may re-monitor)
   - Search: SeasonSearch for targets, EpisodeSearch for E01s. A small start: the waiting rows are written, then one EpisodeSearch for everything it wants; if that fails, the whole set-up is repeated
   - 3x cleanup passes (after 10s, 20s, 30s): re-apply monitoring, cancel unwanted downloads
   - Record unlocked seasons (of a small start only those without a rest), mark the series done. If anything failed, the claim is dropped and the next poll tries again

> **REQUIRED setup for this flow to work correctly:** Jellyseerr/Overseerr must have "Enable Automatic Search" **unchecked** on each Sonarr server. Otherwise Sonarr fires its own `MissingEpisodeSearch` at series-add time and grabs every episode of every season before cascade-media's monitoring can take effect. See [Required external configuration](#required-external-configuration) for the why and the history.

#### `determine_target_season` Priority
1. Seerr request with specific seasons -> all requested seasons
2. Seerr request for every season -> Season 1 as the only target (prevents mass download)
3. Seerr "remaining" request -> lowest season without files
4. No Seerr request, an earlier try of this set-up did not get to its end -> the seasons it was about
5. No Seerr request, files exist -> every season with files
6. No data -> Season 1

Pending and declined Seerr requests are ignored.

**Catch-up** (`process_existing_series`): a season with files counts as unlocked and gets its season flag, so later episodes arrive (v1.16.0). If new shows start small, a season whose files are no more than such a start, while more has aired, becomes a waiting row instead; nothing is searched. Seasons that have a row already stay as they are.

#### Task 2: Watch Progress Monitoring
- For each Jellyfin user in `JELLYFIN_USER_IDS`: query watched episodes
- E01 of a locked season watched -> unlock that season. In a season that started small, any episode watched since then (see `NEW_SHOW_REST_TRIGGER`)
- What was marked as watched in one go unlocks nothing by these two rules, see `marks()` under [season_starts.py](#season_startspy---new-shows-start-small)
- For a show that started small only episodes watched since its set-up count (`processed_series.processed_at`), and for one whose set-up is still to come only those since it was added or, if later, since the set-up was first tried (`setup:<sonarr id>` in `app_state`)
- Season progress = watched / **aired** episodes according to Sonarr. If >= `WATCH_THRESHOLD` and the next season is not unlocked: unlock it
- Unlock = claim the season in the database, then switch on the season itself and all its episodes, SeasonSearch. The `season-fetch` step repeats whatever failed and looks for what is missing (v1.16.0). The season flag matters because Sonarr gives episodes announced later the state of their season (v1.13.4)

#### One-time repair of missed episodes (v1.13.4)
Until v1.13.3 an unlock left the season flag off, so episodes announced later were never fetched. The first poll after the update looks once at unlocked seasons whose flag is off, in shows that are monitored. An episode counts as **missed** if it aired after the unlock, has no file, is not monitored and has no history at all in Sonarr. A deleted file leaves a history, so what somebody deleted stays away.
- Up to 3 seasons and 20 episodes: the plan is stored in `app_state` (`repair:missed-episodes`), then per season the flag, the missed and the coming episodes are switched on and the missed ones searched. What fails is finished by the next polls; after 10 failed polls a season is given up with a warning in the log.
- More than that: nothing is changed, one alert (`season-repair`), and the log has the list.
- A failed read changes nothing and is tried again. A dry run only logs the list.

#### Task 3: Playback Detection
- Poll Jellyfin sessions every `PLAYBACK_CHECK_INTERVAL` seconds
- A tracked user plays E01 of a locked season, or any episode of a season that started small -> unlock immediately
- The downloads get `NEW_SHOW_REST_PRIORITY`

#### Task 4: SABnzbd Priority Boosting
- Match Sonarr queue -> SABnzbd queue by nzo_id
- Season that is being fetched (`force_queue.py`, every pass of the loop): with priority `force` its missing episodes stand on top of the queue, first those after the played one, then earlier gaps; two people's shows take turns. `high` and `normal` only raise. A next season unlocked by `WATCH_THRESHOLD` gets High
- While SABnzbd stands still because its disk is full, nothing is set to Force; one alert (`sabnzbd-disk-full`)
- Priorities are only ever raised, a paused job is not touched, and the whole queue is read (v1.13.4)
- In-progress boost: a new episode of an unlocked season someone played within `INPROGRESS_BOOST_WINDOW_DAYS` -> High, once per episode (`episode_boosts`)

#### Task 5: Blocked Imports
- With `AUTO_IMPORT_BLOCKED`: import downloads that Sonarr/Radarr hold back as "matched by ID", see the note under [Sonarr](#sonarr)

#### Task 6: Database Cleanup
- Remove entries for series deleted from Sonarr from `processed_series`, `unlocked_seasons`, `priority_boosts`, `episode_boosts` and `season_starts`. Skipped when Sonarr's answer looks incomplete

#### Task 7: Queue Cleanup
- While a new series is set up: cancel its downloads that hold only unmonitored episodes. A double episode with one wanted half stays. If the queue can't be read completely, nothing is cancelled

Each step of the poll has its own error boundary (v1.13.4). The last line is `Media Automation run complete`, with the names of failed steps if there were any.

### API Retry Logic
All calls use `_api_request_with_retry()`: 30 s timeout, up to 3 attempts.
- 429: Wait Retry-After (0-120 s), retry
- 5xx and connection errors: exponential backoff (2^attempt)
- Timeout: retry at once
- Redirects are only followed on the same host

**`call_policy(seconds, timeout=10, retries=1)`** (v1.13.2) limits the calls made inside its `with` block on this thread: at most `timeout` seconds each and never longer than the time left, `retries` attempts, no waiting after 429 or 5xx. Once the time is used up, the next call raises `BudgetExceeded`. Nested use keeps the shorter deadline. Outside of it nothing changes.

**Helpers added in v1.13.2:**

| Helper | Behaviour |
|---|---|
| `sonarr_delete`, `radarr_delete`, `jellyfin_delete` | 404 means already gone and is fine; other 4xx are not retried. Log only in a dry run |
| `jellyfin_post` | POST without a body; logs only in a dry run |
| `arr_queue(app)` | Every page of the Sonarr or Radarr queue, or `None` if a page failed or the queue changed twice while it was read |
| `sabnzbd_set_priority` | True only if SABnzbd confirms a position in the queue |
| `sabnzbd_raise_priority(slot, level)` | Never lowers a priority and never touches a paused job |
| `sabnzbd_switch(nzo_id, index)` | Moves a job to a position in the queue |

---

## season_starts.py - New shows start small

### Purpose
Added in v1.16.0. With `NEW_SHOW_FIRST_EPISODES` above 0 a new show starts with a few episodes, and the first play fetches the rest of the season. The rules for people are in the [README](README.md#new-shows-that-start-small). With `0` a new show gets the same requests as in v1.15.0.

The second half of the module is used with every setting: **every** unlock is claimed and carried out here, also for older shows and for a next season.

`media_automation.py` hands itself in as `api`; neither this module nor `force_queue.py` imports it. Table: `season_starts`, see [Database Schema](#database-schema). `unlocked_seasons` keeps its meaning, "the whole season was asked for", so a waiting season has no row there. An older image sees it as locked and still unlocks it on episode 1. It does not go on with a season that is just being fetched.

### Set-up
`season_plan()` is a pure function: for each season `kind` (`start`, `preview` or `whole`), the `wanted` episode numbers, the season `flag` and whether a rest exists.
- First episodes = the first N of the sorted list, without season 0 and episode 0. Episodes with a file stay switched on.
- The last episode is the highest number, but only if that is certain: it is marked as a season or series finale, a later season exists, the show has ended, or nothing aired for 14 days and nothing is announced. Otherwise it is added later.
- The season flag is off while a season waits: with the flag on, Sonarr would switch on every episode announced later.
- If all of a finished season is wanted anyway, it counts as unlocked and gets no row.

The settings of that moment are stored with the season (`first_count`, `want_last`), so changing the number later does not touch it.

### What starts the rest
| Trigger | Found by | `unlocked_by` |
|---|---|---|
| An episode is playing | Step `playback` of the loop, `check_active_playback()` | `playback:<name>` |
| A play the loop missed | Poll, `check_recent_plays()`: Jellyfin's activity log of the last 48 hours. Not with the trigger `watched` | `activity-log:<user id>` |
| An episode is marked as played | Poll, `check_user_progress()` | `watched-e<nn>:<name>` |
| The season flag is on, and the row is older than 10 minutes | Poll, `maintain()` | `monitored-in-sonarr` |

- `wakes()` applies `NEW_SHOW_REST_TRIGGER`. Plays before `started_at` never count.
- `marks()`: three or more shows of one user marked within 2 minutes are a list, not plays. For a show that started small, or whose set-up is not done yet, two of its seasons within 2 minutes are marks as well. The times are remembered per user in `app_state` (`marked:<user id>`), because the date of a show moves when it is really watched later. 
- `watching()`: the 75% rule opened the season and somebody presses Play in it while it is still being fetched. Once per season, its row gets the priority, the episode and the time of that play. Not with the trigger `watched`.
- Flags switched on in more than 3 shows at once: nothing is fetched, one alert (`seasons-switched-on`).
- `claim()` decides who fetches: one `INSERT … ON CONFLICT DO NOTHING` into `unlocked_seasons`, in the same transaction as the row's change to `fetching`. Poll, loop and two viewers can't start a season twice.

### The fetch
`advance()` does the next steps for one season. Each step is stored after it was done and is safe to repeat.
1. Season flag on, all episodes on, except a first episode that is off again and has no file: it was watched and deleted. If the season was opened without a play in it (75% rule, switched on in Sonarr), that one comes too. If only the flag fails, the episodes still come and the flag is tried again. Nothing happens while the show is still being set up.
2. One `SeasonSearch`, if something that has aired is missing.
3. Nothing aired is missing: `done`. Later episodes arrive through the season flag.
4. Still missing and not in Sonarr's queue: `EpisodeSearch` for at most 10 episodes, 30 minutes after the last search, then after 3, 12 and 24 hours, then every 24 hours.
5. A release that Sonarr holds back because SABnzbd was away is handed over as soon as SABnzbd answers, one per pass.
6. After 7 days: `done`, with a warning in the log.

`drive()` is the loop step around it: seasons younger than 30 minutes at every pass, older ones every 5 minutes.

### Looking after small shows
`maintain()`, at every poll:
- First episodes or a last episode announced later are switched on and searched, but only numbers that are not in `wanted` yet. So a deleted file does not come back while the season waits.
- A show that started small gets `monitorNewItems = none` in Sonarr, once. A season announced later gets a row and its episode 1 (none with `NEW_SHOW_PREVIEWS=false`).
- First episodes nobody had are searched again 3, 12 and 24 hours after the last search, then daily, for 7 days after the set-up. Only in seasons that wait: a season so short that the first episodes are all of it is searched once. Never one that was here before, and never those of a catch-up.
- A waiting season that an older image has unlocked is closed.

**Dry run:** no row and no request that writes; each trigger is logged once per process.

---

## force_queue.py - The order in SABnzbd

Added in v1.16.0. `enforce()` is the loop step after `season-fetch`. It looks only at downloads of seasons in state `fetching` that bring an episode nobody has yet.

- **Priority `force`:** `wanted_order()` puts the episodes from the played one on first, by distance, then earlier gaps; ties go to the latest play. A download with several episodes counts as its lowest. `moves()` compares this with the top of SABnzbd's queue and works from last to first: a job without Force gets it, which puts it on top; a job that has it is moved with `switch`. If the order is right, nothing is sent.
- **Priority `high` or `normal`:** jobs are only raised, without an order. A next season unlocked by `WATCH_THRESHOLD` starts with `high`. The first play in it raises it to `NEW_SHOW_REST_PRIORITY`, never lowers it; not with the trigger `watched`.
- **Left alone:** paused jobs. While a Repair job is in the queue nothing is switched, only raised.
- **Full disk:** Force would make a stopped SABnzbd go on. If its queue is paused and the free space is below its own limit plus the biggest job, or below 1 GB, nothing is forced and one alert is sent (`sabnzbd-disk-full`). SABnzbd has no field that says "disk full", so this is a conclusion: a pause by hand on a nearly full disk looks the same.

---

## queue_guard.py - No repeats, clean queue

### Purpose
Added in v1.17.0, off by default (`QUEUE_GUARD`: `off`, `dry-run`, `on`; read live). `DRY_RUN=true` turns `on` into `dry-run`. While it is off, no request is made.

### When
`check()` is a step of the playback loop after `force-queue` (30 s in total) and runs in every poll before the matched-by-ID imports. A lock (`queue-guard`) lets one process at a time do it. A download is looked at when it is new, when its refusal appears or disappears, when its hour is over, and otherwise every 10 minutes. With nothing new in the queues a pass costs one request per app.

### What goes
Each download is judged as a whole. It is left alone for good if Radarr or Sonarr has no grab record for it, or if the record does not say that it was chosen automatically (`releaseSource` is `Rss`, `Search`, `UserInvokedSearch` or `ReleasePush`).

- **Repeat** (`repeat_reason()`): another download of the same release was imported for the film, or for every episode, and there is a file now. Sonarr names the imports of a season pack after its files, so the grab of the same download says which release it was. Names are compared without case, separators and the endings reposters add. A file that was deleted for any reason but an upgrade forgets what came before. A heart or star given after the import allows one more, unless the file is this very release.
- **Refused** (`refusal()`): finished, waiting for import, and Radarr or Sonarr says it is not an upgrade, not a quality revision upgrade or not a custom format upgrade. It must stay refused for 60 minutes, and the film or every episode must have a file. Any other text leaves the download alone; for a repeat, the "matched by ID" text does not count as one.

### The removal
1. The queue and the files are read once more. If the download is importing, gone or no longer refused, or a file is missing now, nothing happens.
2. The row and a note (`queue-guard:removing`) are written, then one `DELETE /queue/{id}?removeFromClient=true&blocklist=true&skipRedownload=true` is sent, and the row is completed. After a crash, an error or a lost answer the next pass looks in the app's history: only a `downloadFailed` event proves the removal. A queue without the download proves nothing, because Radarr and Sonarr show an empty one while they can't reach SABnzbd; then it is looked at again for a day. So is a download that stays listed as failed.
3. Not more than 5 within 24 hours, both apps together, with those that are not proven yet. After `resume` it counts from zero. The next one stops the guard (`queue-guard:stopped`), with one alert (`queue-guard-stopped`). From then on it only looks, until `resume` or the button on the page.
4. Three refusals of the same film or episode within 24 hours send the alert `queue-guard-loop`.

`release_blocks()` runs once a day in `housekeeping.py` (step `blocks`, also after the guard was switched off; a dry run only logs). The entry that the guard put on the blocklist is taken back if the title has no file any more, or got a heart or a star after the removal, unless the release is the file that is there now, by today's history. An entry counts as ours by release, indexer and time, because a person's block has the same text. For a film, `favorites.py` calls `before_search()` right before it searches for the better copy, because an old post does not come back over RSS.

### CLI Commands
| Command | Description |
|---|---|
| `python queue_guard.py status` | What was removed, what waits for its hour, whether it has stopped |
| `python queue_guard.py resume` | Let it go on after it has stopped |
| `python queue_guard.py replay` | How many past downloads were repeats, from the whole history. Only reads. Hearts and stars are ignored, so the number is an upper limit |

---

## estimator.py - How long the disks last

### Purpose
Added in v1.18.0. Works out, month by month, how much space stays free with a number of new films and shows a week. **It only informs:** no other module reads its results to decide anything. No settings of its own.

### The formula
`estimate()`, `longest_keep()`, `show_sizes()` and `answer()` are pure functions. TB are decimal.

- A new film has the average size of all films on its quality profile, a new show the average of the newest shows for the chosen first episodes, last episode and previews.
- Unopened titles leave after keep days + notice. `OPENED_SHARE` (one of ten) is opened: a show then fetches the rest of its season, and the title stays `OPENED_EXTRA_DAYS` (60) longer. Both are assumptions; titles that are watched again and again stay longer.
- With `FAVORITES_ENABLED` and a `FAVORITES_TO_PROFILE`, an opened film counts as one with a heart: a copy of that profile's average size takes its place and stays for ever. It is part of what the films a week add.
- Opened shows that are still running always count as staying, also when the rule lets running shows go, because such rules often spare what somebody has opened.
- If Maintainerr's rule spares running shows, only ended ones leave. Films and shows have their own notice; a group that never deletes counts as for ever.
- What is on the disks now leaves on the day Maintainerr has planned, or when its own keep time is over.
- Everything else counts with its average of the last 90 days: imports minus the files they replaced. The container's own new titles are left out there; they are found by the request tag of `SEERR_USER_ID` (`picks_known`).

### Reading
`collect_inputs()` sends only GET requests to Radarr, Sonarr and Maintainerr (30 s each). What a service does not deliver keeps its last known value, and its name is in `stale`. The result is `estimator:inputs` in `app_state`, good for 6 hours. If neither Radarr nor Sonarr answers, it stays as it was.

### CLI Commands
| Command | Description |
|---|---|
| `python estimator.py show --films 10 --shows 10 --first 2 --keep 180 --reserve 5` | Says in words what these numbers mean; also `--last`, `--no-previews`, `--profile`. 0 = whole season, for ever, no reserve |
| `python estimator.py inputs` | Reads the services again and prints JSON lines. The page uses it |

---

## viewing_log.py - What was played

### Purpose
Added in v1.19.0. Owner of the table `watch_events`; everybody else reads the view `watch_plays`. Only people in `HISTORY_USERS` are stored (read live). Empty = nobody, and no request is made. `DRY_RUN` does not matter: other services are asked with GET only. No title, name or ID goes into the log at INFO, into `job_runs` or into an alert. (The shared request helper logs the address of a failed request, which can hold item IDs.)

### Recording
`record()` is the first step of the playback loop. One `GET /Sessions` a pass, one row per play.

- A play goes on as long as a good answer shows it. A failed or odd answer changes nothing. Not seen for 3 hours: it ended when it was seen last. Stopped and started again within 30 minutes: the same play goes on, and the break counts only if the position moved on by just that time. A better copy that replaces the file in the middle of a film makes two rows, of which the longer one is shown.
- **Minutes:** the smaller one of the time since the last look and the way the position moved. After a jump, a rewind or a gap at most two passes count, while paused none, and never more than the runtime plus a tenth.
- **TMDB number:** of a film from the session, of an episode from its show (`/Items`), never from the episode's own `ProviderIds`. Not found: asked again every 10 minutes while it plays.

### Trakt
`upkeep()` is the step `viewing` of `housekeeping.py`, once an hour. `sync_trakt()` asks `/sync/last_activities` and reads `/sync/history` from 14 days before the newest play if something changed. Once a day it compares the number of plays; if they differ, and once a month anyway, it reads everything (250 a page, at most once a day), adds what is new and marks what is gone. When the Trakt account belongs to somebody else from now on, the rows of the person before are hidden. An incomplete list changes nothing. A list with less than half of the known plays counts only if it says the same a day later.

### One play from several sources
Every source keeps its rows. `merge()` works out anew, for one person in one transaction, which rows are the same play (`dup_of`). The order of the imports does not matter.

- 3 or more titles of Trakt in the same minute are `bulk`: seen, but the date means nothing. A `bulk` row counts only while the title has no real play; a look that is too short to count as opened is none.
- The same play: from 15 minutes before the start to 30 minutes after the end of the other; two rows with only one time each within 3 hours, or the runtime of the film plus 30 minutes.
- Kept is the first of: `jellyfin`, `jellystat`, `jellyfin_log`, `correction`, Trakt `scrobble`, `watch`, `bulk`. A look too short to count as opened comes after every real play. Two `correction` rows are never the same play.
- `identify()` looks for missing title numbers: in Jellyfin once a day per row, then by the exact name among the known ones. A number found by name stays, so import Trakt first.

Imports, sync, `merge` and `erase` hold the lock `viewing-log`; `record()` never waits for it.

### CLI Commands
| Command | Description |
|---|---|
| `python viewing_log.py status` | Rows per person, source and month |
| `python viewing_log.py import trakt` | The whole history, as the button on the page does |
| `python viewing_log.py import jellyfin-log <person> [-]` | Jellyfin's activity log, live or as JSON lines on stdin |
| `python viewing_log.py import jellystat <person> -` | JSON lines on stdin: `id`, `user`, `end`, `seconds`, `series`, `name`, `s`, `e`, `item`, `series_item`, `year`, `client`, `device` |
| `python viewing_log.py import corrections <file>` | Hides wrong rows and adds the real plays; a JSON file in the data folder |
| `python viewing_log.py merge` | Look for duplicates again |
| `python viewing_log.py erase --person <id>` | Delete everything of one person, after the ID was typed again (`docker exec -it`) |

With `--dry-run` nothing is written. An import prints one JSON line: `{"result": {counts}}` or `{"error": text}`. Exit codes: 0 good, 1 nothing was imported, 2 wrong usage.

---

## trakt_discovery.py - Content Discovery Engine

### Purpose
Discover movies and TV shows from Trakt, filter through 13-stage pipeline, request via Seerr.

### CLI Commands
| Command | Purpose |
|---------|---------|
| `auth` | OAuth device code flow |
| `reauth` | Clear tokens, re-authenticate |
| `status` | Token status + discovery stats |
| `reset` | Clear discovered table (the request log stays) |
| `discover` | Run discovery cycle (default) |
| `validate [--send]` | Check every integration; `--send` also sends a test alert. Exit code 1 if Trakt, Sonarr or Jellyfin fails |
| `test-alert [--verify]` | Send a test alert; `--verify` prints the result per channel and exits 1 if one failed |

`--dry-run` works with `discover` (v1.13.2); `auth`, `reauth` and `reset` refuse it, because they always change the stored data. Exit codes of `discover`: 0 = normal run, 1 = a needed setting is missing or the run broke off with an error, 3 = database read-only, 4 = the watched history could not be read for any of the enabled types (if only one fails, the other goes on and the run counts as normal).

### Trakt sign-in
OAuth device code, all of it in `trakt_client.py` (v1.13.3). Sign-in calls go to `https://auth.trakt.tv`, data calls to `https://api.trakt.tv`; both carry `User-Agent: cascade-media/<version>`, and sign-in calls follow no redirect. The client secret is sent only if one is set.

`renew()` is the only place that spends a renewal token, because each one works **once**:
- It starts with 3 days or less left, one process at a time (lock file `.lock-trakt-renew` in the data folder), and only after a test write to the database.
- It sends once. A stop of the container waits until the new tokens are stored: the renewing process holds the signal back, and the scheduler waits up to 25 seconds for the lock before it ends. This needs the 30 seconds that `stop_grace_period` (compose) or `--stop-timeout=30` (Unraid template) gives; Docker's own default is 10. The renewal call normally ends within 20 seconds; very slow answers can take longer.
- How it went is noted in `app_state` under `trakt:auth`, tied to that token by a short hash. The old access token stays in use until it ends.

| Answer | Next attempt | Alert |
|---|---|---|
| No connection | 1 hour | only when the sign-in has ended |
| Refused by a firewall, redirect, wrong address | 1 hour | yes |
| Too many requests (429) | as Trakt says, at most 1 hour | only when the sign-in has ended |
| `invalid_grant`: the token is used up | none until a new sign-in | yes, asks to press **Reconnect** |
| Other refusal, for example a wrong client ID | 20 hours (the next nightly run) | yes, with Trakt's reason |
| No clear answer (timeout, server error) | 6 hours | only when the sign-in has ended |

The next attempt happens in the first discovery run after that time. The same trouble is told once and repeated after 72 hours; when the sign-in really ends, that is told at once (`trakt-auth-ended`). `validate`, `status` and **Test connections** never renew. `DRY_RUN` does not stop a renewal, otherwise the sign-in would run out. A renewal that worked logs `Trakt sign-in renewed through auth.trakt.tv, valid until <date>`.

### Watched-history safety net
Trakt sends the watched list in pages; all pages are read. If any page fails, the history of that type counts as unknown and nothing of that type is requested in this run: better no new title than one you have already seen.

### AI Discovery (Gemini, v1.3.0)
The `ai` entry in `TRAKT_LISTS`. The prompt is fed `TMDB_DISALLOWED_NETWORKS` + `TMDB_DISALLOWED_PROVIDERS` so the
model avoids titles exclusive to blocked platforms (the dominant cause of AI
picks getting filtered to zero when a user blocks several big streaming services).

Flow: one Gemini call per cycle (covers shows + movies, cached in `_ai_cache`) →
taste profile from `/users/me/watched/*` + Trakt/TMDB trending + a do-not-suggest
list (Sonarr and Radarr library, watched history, earlier discoveries) →
prompt-enforced JSON (grounding is incompatible with Gemini's JSON mode, parser
is lenient) → two-pass Trakt `/search` resolution (year ±1, then year-relaxed) →
resolved items enter the standard filter pipeline with `source="ai"`, where
`AI_MIN_RATING` and `AI_MIN_VOTES` replace the Trakt floors. Failures
log + alert once per cycle (`_send_alert_once`) and fall through to the
remaining lists. With `ai` in `TRAKT_LISTS` but no key: one warning, skipped.

With `AI_PROFILE=true`, `taste_profile.py` adds locally computed statistics:
genres weighted by recency (`AI_PROFILE_HALF_LIFE_DAYS`), themes and people from
TMDB (cached in `ai_title_metadata`, at most 40 lookups per run), Trakt ratings
(once there are 10) and one Jellyfin user's binges, rewatches and favorites
(`AI_PROFILE_JELLYFIN_USER`).

### Discovery Modes

**Sequential** (TRAKT_CROSS_LIST_PRIORITY=false): Lists in order, stop at limits.

**Two-Pass** (TRAKT_CROSS_LIST_PRIORITY=true):
- Pass 1: Items on BOTH source AND target lists (highest confidence)
- Pass 2: Remaining items in list order

The `ai` source participates in both modes like any other list (its fetch is
cached, so the upfront two-pass fetch triggers only one Gemini call). Power
users may add `ai` to `TRAKT_CROSS_LIST_SOURCES` or `TRAKT_PREMIUM_BYPASS_LISTS`.

**Limits per type:** `TRAKT_MAX_SHOW_REQUESTS` and `TRAKT_MAX_MOVIE_REQUESTS`. Both 0 = `TRAKT_MAX_REQUESTS_PER_CYCLE` split evenly between the enabled types; one of them 0 = that type may use all of it.

### Seerr Request Behavior
- TV Shows: Season 1 only (cascade handles rest)
- Movies: Full movie
- 409 = already requested -> `skipped_exists`
- Any other failure -> nothing is recorded, the title is looked at again the next night (v1.13.2; before that it was stored as `skipped_exists` and blocked for `TRAKT_SEERR_RECHECK_DAYS`)

### Discovery State Machine

| Action | Terminal? | Re-evaluated? |
|--------|-----------|---------------|
| `requested` | Yes | Never |
| `skipped_watched` | Yes | Never |
| `skipped_no_tmdb` | Yes | Never |
| `skipped_exists` | Time-gated | After `TRAKT_SEERR_RECHECK_DAYS` (0 = never) |
| All `skipped_*` filters | No | Every cycle |
| (nothing recorded) | No | Every cycle: watched history or TMDB unreachable, request failed, limit reached |

A dry run records none of these (v1.13.2).

---

## favorites.py - Favorites Job

### Purpose
Added in v1.12.0, off by default. Turns a Jellyfin favorite (a per-user flag that Radarr, Sonarr and cleanup tools cannot see) into something they can act on: a quality-profile upgrade for movies and a tag for movies and shows.

### Behaviour

| Hearted item | Condition | Action |
|---|---|---|
| Movie | In Radarr on `FAVORITES_FROM_PROFILE` | `PUT /movie/editor` sets profile = `FAVORITES_TO_PROFILE`, `monitored = true`, adds the tag (one atomic call, verified by re-reading the movie) → `POST /command MoviesSearch` once → ledger row `upgraded` |
| Movie | In Radarr on any other profile (incl. the "to" profile) | Tag added → ledger row `tagged`. Profile, monitoring and files untouched |
| Movie | Not in Radarr (matched by TMDB id) | Logged, skipped, re-checked after 15 min. No ledger row |
| Series / Season / Episode | Parent series in Sonarr (matched by TVDB id) | `PUT /series/editor` adds the tag to the series → ledger row `tagged`. Quality profile, monitoring and searches untouched |
| Anything | Already in the ledger | Nothing: this job handles a title once and never downgrades. A heart that was taken off is `keep.py`'s business, which forgets the ledger row |

**Download priority.** An `upgraded` row starts with `priority_state = pending`. Each pass looks the movie up in Radarr's queue; the record's `downloadId` is the SABnzbd `nzo_id`, which is then raised to `FAVORITES_SAB_PRIORITY` (`priority_state = set`; `low` is the one value that lowers it). A paused job is left alone and looked at again later. The queue is read every pass for the first 30 minutes after an upgrade, then every 5 minutes, for up to 30 days (`expired` after that) — so a release Radarr grabs later through its own RSS sync is still prioritised. The job itself never re-searches (except to retry a search command that failed).

**Dry run.** `FAVORITES_DRY_RUN` (default `true`) or the global `DRY_RUN` makes the job log `[DRY RUN] Would upgrade …` / `Would tag …` once per title per process. No Radarr/Sonarr/SABnzbd write is made, the tag is not created, and the ledger table is not even created.

**Failures.** A profile name that does not resolve, or a failed Radarr/Sonarr write, changes nothing, is logged at ERROR, and sends one alert per kind per 24 h (`alerts.deliver`). The failed title is retried after 15 minutes. One user whose favorites can't be read does not block the others.

### Where it runs
As a step of `scheduler.playback_check_loop`, after each playback check, reusing that thread's SQLite connection and `requests.Session`. The call is a no-op unless enabled and self-throttles to `FAVORITES_CHECK_INTERVAL_SECONDS`. `favorites` imports `media_automation` for its HTTP helpers (retry, redaction, no cross-host redirects); `media_automation` never imports `favorites`.

**Cost of an idle pass:** one `GET /Users/{id}/Items?IsFavorite=true…` per tracked user plus one indexed SQLite read. Radarr/Sonarr are contacted only for a favorite with no ledger row.

Profile names and the tag are resolved by name on use (case- and whitespace-insensitive; profile ids cached 10 minutes). `trakt_discovery.py validate` checks the `FAVORITES_*` settings read-only when the job is enabled.

### CLI Commands
| Command | Purpose |
|---------|---------|
| `python favorites.py run` | One pass now, honouring `--dry-run`, `FAVORITES_DRY_RUN` and `DRY_RUN` |
| `python favorites.py status` | List the ledger |

---

## keep.py - What stays

### Purpose
Added in v1.14.0, off by default (`KEEP_MODE`). Decides from hearts, stars and hand-written tags which titles a cleanup tool may take, and writes the answer as tags to Radarr and Sonarr: `FAVORITES_TAG` protects, `leave-early` lets a title go sooner. It never deletes media. The rules for people are in the [README](README.md#what-stays-stars-and-hearts).

| Module | Part |
|---|---|
| `keep.py` | Signals, verdict, tags, film profiles, brakes, commands. Writes `keep_signals` and `keep_titles` |
| `trakt_ratings.py` | Copies the ratings of the Trakt account to `trakt_ratings`. A rating of 3, 7 or 10 at exactly 00:00:00 is a thumb of a streaming app and never decides anything |
| `people.py` | Who is who: the Jellyfin account behind `AI_PROFILE_JELLYFIN_USER`, and each account's number in Seerr. Cached for 10 minutes; a failed read is not cached |
| `maintainerr.py` | Client for Maintainerr: read the rules and "Leaving Soon", start a rule run. It never adds a title |
| `housekeeping.py` | Small background jobs in a child process of their own: `stars`, `blocks`, `viewing` and `prune` |
| `favorites.py` | Still does the work after a new heart; `keep.py` uses the same functions for a star |

### The decision
`verdict()` is a pure function. Signals per title: hearts per account, the `favorites` tag if a person wrote it, the newest star given by hand.

| Order | Situation | Verdict |
|---|---|---|
| 1 | A heart of anybody but the star-giver | keep |
| 2 | The newest signal is a heart, a tag or a star at or above `KEEP_STAR_THRESHOLD` (equal times keep) | keep |
| 3 | The newest signal is a lower star | let go |
| 4 | Nothing left | none: the tag comes off if the container wrote it |

"Let go" becomes `leave_early` only if there is a request tag and every request tag starts with the Seerr number of the container (`SEERR_USER_ID`) or of the star-giver. An unknown tag, another person's tag or none: `protection_off`, which takes off the star-giver's heart and the `favorites` tag, and `leave-early` if it is there.

These do nothing:
- a star from before `stars.on_since` (the moment `KEEP_MODE` first left `off`; a dry run counts),
- a low star that is older than the date the title was added to Radarr or Sonarr,
- a `favorites` tag that a person took off in Radarr or Sonarr stays off until a newer heart, star or tag.

### Safety
- **Unknown is not "gone".** While one Jellyfin account can't be read, nothing is released. While Radarr or Sonarr can't be read, its titles stay as they are. While Seerr or `SEERR_USER_ID` can't be read, nothing leaves early. Keeping goes on. Nothing is released either for a title whose name matches a hearted item without a TMDB or TVDB number, and for every show while a hearted episode has no known show.
- **A setting that can't be read** (`KEEP_MODE`, `KEEP_STAR_THRESHOLD`) stops the pass with one alert. Its default is `off`, which would release what the stars keep.
- **`FAVORITES_TAG` has a new name:** `app_state` (`keep:tag`) knows the present name, the ones titles may still carry instead of it (`movie` for Radarr, `show` for Sonarr) and all earlier ones (`old`). A new name is stored before the pass does anything, also in dry run and, once `KEEP_MODE` was used, while it is off. A title that carries only one of those counts as protected, and the new tag is written to it before anything is decided, also if it is held back. What fails is tried again after 1, 5 and then every 15 minutes, with one alert after 3 failures (`keep-rename`). Until every film has it, no film profile is moved. A service whose list can't be read or is empty, or that has no address at the moment, stays open. With a name like a Seerr request tag (`3-name`) `keep.py` does nothing and says so in the log, in `status` and in `validate`. The hearts job still writes such a tag; take it off by hand after correcting the name, or it counts as a request. Earlier names say nothing about who asked for a title, and they come off together with the present one.
- **Whose tag it is.** The hearts job notes in `app_state` before it writes a tag (`favorites:writing-tag`, counts for an hour after the last try; a note that can't be written does not stop the tag) and when it finds one that was there already (`favorites:found-tag`, written by hand; also under the earlier name while a new one is still being written). This note comes first in every question whose tag it is, and is dropped once the tag is seen to be gone. Once the container has taken its tag off, one that turns up later is somebody's wish (`tag_owner` = `taken`), even while a heart still has to come off.
- **A heart is gone** after two looks at least 10 minutes apart that find the title without it. If the title itself is missing in Jellyfin (a better copy replaces it), the heart counts as `missing` and still protects. A heart that was off for even one look and is on again is a new heart with a new time.
- **Stored first, done second.** The verdict is written to `keep_titles` before the first request, and a heart or tag the container takes off is stored as `removing` before that. So a crash never looks like something a person did, and the next pass goes on where it stopped.
- **Protection comes first:** all new kept titles get their tag in one request; the tag that lets go comes off last.
- **Brakes** (`keep.py confirm` lets the held ones go): more than 10 titles that would lose their place within 24 hours; two or more hearts, or all hearts of one account, gone within an hour; more than 10 profile moves in one pass; a film list of 20 or more files without a single Remux. One alert each. What is held stays held until `confirm`, also when only some of the hearts come back, a service was down in between or the tag gets a new name. `undo` ends the hold of titles that would leave early; they stay protected. Keeping is never held back.
- A title that failed is tried again after 1, 5 and then every 15 minutes, with one alert after 3 failures.

### Dry run
`KEEP_MODE=dry-run`, or `on` while `DRY_RUN` or `FAVORITES_DRY_RUN` is true. No request that writes. `keep_signals`, `trakt_ratings` and small notes in `app_state` are stored; `keep_titles` and `favorite_items` are not. Each planned change is logged once and kept in `keep:preview`.

### Where it runs
- `keep.check()` is a step of the playback loop, right after `favorites` (60 s in total, at most every `FAVORITES_CHECK_INTERVAL_SECONDS`). A quiet pass costs one Jellyfin request per account. The lists of Radarr and Sonarr are used for 15 minutes and read again before anything changes, or when a heart or star belongs to a title they don't have.
- Film profiles (`KEEP_MANAGE_PROFILES`) are looked at every 15 minutes. A film with a Remux file or the tag belongs on `FAVORITES_TO_PROFILE`, any other on `FAVORITES_FROM_PROFILE`. Films on another profile, with an unknown file quality or with a download in Radarr's queue are left alone. No search.
- `housekeeping.py` runs after every poll in a child process (never two at once, stopped after 15 minutes). `stars` asks Trakt whether a rating changed and reads the lists if so, once a day anyway, and while a removed star waits for its second look 10 minutes later. It is skipped while `KEEP_MODE` or `KEEP_STAR_THRESHOLD` is `off`. `blocks` gives back releases that `queue_guard.py` had blocked, `viewing` looks after the viewing log every hour, `prune` deletes old rows of `job_runs` and `queue_guard` once a day.
- After a tag changed, Maintainerr's rules are started for that type, at most every 10 minutes. 30 minutes after a title was kept, `keep.py` looks whether it has left "Leaving Soon" and alerts if not: Maintainerr does not look at tags again when it deletes.

### CLI Commands
| Command | Purpose |
|---------|---------|
| `python keep.py preview` | What a pass would do now, on a copy of the database in memory. Only reads |
| `python keep.py status` | Decisions, what is still to be written, what a brake holds |
| `python keep.py old-stars` | Titles you have with a star at or above the threshold from before the switch-on. Only reads |
| `python keep.py confirm` | Let go what the brakes hold; the loop does it within a minute, film profiles within 15 |
| `python keep.py undo` | Take `leave-early` off everywhere, for going back. Set `KEEP_MODE=off` first. The rows get the reason `undone` only after a second look has shown that the tag is really gone |
| `python housekeeping.py run` | Run the background jobs that are due |

---

## webui/ - Settings Web GUI

### Purpose
A browser page (v1.13.0, rebuilt in v1.15.0) for viewing and changing every setting in `.env.example`, seeing what is live, in dry run or off, connecting Trakt, testing connections and restarting the scheduler. Stdlib only; runs as a daemon thread inside the scheduler process. Off unless `WEBUI_PASSWORD` is set. How to use it is in the [README](README.md#web-gui). It informs and changes settings. It decides nothing about titles, with two exceptions: letting go what a brake of `keep.py` holds back, and letting `queue_guard.py` go on after its brake.

### How settings are stored and applied
- Saved settings go to `gui_settings.json` next to the SQLite DB (`/data`, mode 660, written atomically). The container's `.env` is never modified.
- `webui.overlay.apply()` is the first thing every entrypoint does (`scheduler.py`, `media_automation.py`, `trakt_discovery.py`, and `settings.py` for everything that imports it): it layers the file over `os.environ` before any configuration is read. **GUI values win over `.env`.** A missing or corrupt file is ignored (never blocks startup).
- `--dry-run` on the command line sets `DRY_RUN=true` after that (v1.13.2), so it also wins over a saved `DRY_RUN=false`. `scheduler.py --dry-run` hands the flag to every poll, webhook and discovery run it starts. An `-e DRY_RUN=true` given to `docker exec` does not. Older images ignore the flag and run for real.
- Poll, webhook, discovery and `docker exec` runs are fresh processes, so they pick up saved settings on their next run. Settings read by the long-running scheduler process (its schedule, the in-process playback monitor and favorites job, service URLs/keys, `WEBHOOK_SECRET`) carry `restart=True` in the schema and apply after **Restart scheduler**. `KEEP_*`, `MAINTAINERR_URL`, `NEW_SHOW_*`, `QUEUE_GUARD`, the Trakt app and the alert settings are read live, and `AUTO_IMPORT_BLOCKED` only by the poll, so these need no restart.
- **What waits for a restart** (`features.py`): `server.start()` calls `remember_running()`, which keeps the values of all `restart=True` settings. `waiting_keys()` returns those that differ from what a new process would read now, so changing a setting back takes it off the list. That is read from the file, not from the scheduler's environment, so a file that `ops.py restore` has replaced counts too.
- Restart = graceful shutdown (same path as SIGTERM) followed by `os.execv` of `scheduler.py`. It keeps PID 1, so it works with any container restart policy and never needs `docker compose`.
- Protected keys are never taken from the GUI file: `WEBUI_PASSWORD`, `WEBUI_PORT`, `WEBUI_ENABLED` (reserved, not used), `WEBHOOK_PORT`, `DATA_DIR`, `DB_PATH`, `CONFIG_OVERRIDES_PATH`.

### Pages and fields (`schema.py`)
`GROUPS` is the menu; a group without a page is not sent to the browser. A page is one entry of `SECTIONS`: `id`, `nav` (its group), `title`, `intro`, `panels` above its fields, `panels_after` below them, `fields`. Each setting is on exactly one page, and at most **12 fields** of a page are visible; the rest is `advanced`. `connections` may have more, because a first setup needs all of them (today it has 11).

| Key of a field | Meaning |
|---|---|
| `key`, `label`, `type`, `default`, `help` | Always there. Types: `url`, `secret`, `text`, `int`, `float`, `bool`, `select`, `list`, `time`, `mode` |
| `restart`, `required`, `readonly`, `placeholder`, `min`, `max`, `choices`, `suggest` | As before v1.15.0. A `readonly` field is under Advanced by itself |
| `pattern` with `pattern_hint`, `validator` | Checks on the server |
| `advanced` | Under the fold-out "Advanced" |
| `group` | Sub-heading; the fields of one group stand together |
| `labels` | `{value: text}` for a `select` |
| `show_if` | When the field is visible: a rule `{KEY: [values]}` or a list of rules. All keys of a rule must match, any rule shows the field. Only `select`, `mode` and `bool` may control others. Not used yet |
| `suggest_from` | Address of a list of names: people as buttons, film profiles as a selection. A plain text field while the list can't be read. In a `list` of people only IDs count, so a saved name is marked and never looks chosen |
| `free` | With `suggest_from`: own text is allowed next to the suggestions. Not used yet |

**`mode`** has the values `off`, `dry-run` and `on`, for a part that can only look or also act (today `KEEP_MODE`). The page shows three radio buttons, `settings.value()` returns the text.

**`cross_check(value, changed)`** holds the rules over several settings and returns `{key: message}`. `apply_changes()` calls it after each value has passed on its own and before anything is written. It judges only settings that this save changes, so an old mistake in `.env` does not block another setting. One rule so far: `FAVORITES_TAG` must not be `leave-early`.

The page never hides a changed or wrong field, whatever `show_if` or Advanced say, and the search finds every setting.

### Live, dry run or off (`features.py`)
`states()` returns one entry per part: `id`, `title`, `page`, `mode`, `note`, `waiting` (a saved change of this part needs a restart), `global` (`DRY_RUN` turned `on` into `dry-run`).

| Part | Page | Mode from |
|---|---|---|
| `discovery` | Picks and lists | `TRAKT_DISCOVERY_ENABLED` |
| `hearts` | Keeping titles | `FAVORITES_ENABLED`, `FAVORITES_DRY_RUN` |
| `keep` | Keeping titles | `KEEP_MODE`; `on` is a dry run while `FAVORITES_DRY_RUN` is on |
| `shows` | New shows and seasons | `season_starts.describe()`; no database. Its two buttons fill in fields and save nothing |
| `profiles` | Keeping titles | Like `keep` if `KEEP_MANAGE_PROFILES` is on, otherwise `off` |
| `queue` | Downloads | `QUEUE_GUARD` |
| `viewlog` | People and viewing log | On if somebody is in `HISTORY_USERS`. Never a dry run (`own`: it only writes its own table) |
| `imports` | Downloads | `AUTO_IMPORT_BLOCKED` |

`mode` is what runs now, not what was saved: a `restart=True` setting counts with its value from the start of the scheduler. `discovery` and `imports` run in new processes, so there `DRY_RUN` and `AUTO_IMPORT_BLOCKED` count as they are saved in the file at this moment. An empty switch is off, whatever its default is, as in the program.

### HTTP API (all behind HTTP Basic auth; any username, password = `WEBUI_PASSWORD`)
| Route | Purpose |
|---|---|
| `GET /`, `/app.css`, `/logo.svg`, `/tmdb.svg`, `/js/…` | The page. `STATIC_FILES` and `JS_FILES` are fixed lists; no file name comes from a request |
| `GET /api/config` | `groups`; `sections` with every setting: value, source (`default` / `env` / `gui`), metadata; an empty switch is sent as `false`; `features`; `waiting` (settings that wait for a restart) and `restart_pending`; `uptime_seconds`; `version`. Secrets are reported as set/not set, never returned |
| `POST /api/config` | `{"set": {KEY: value}, "reset": [KEY]}` — validated as a whole; nothing is written if any value is invalid (400 with `errors` per setting) |
| `POST /api/validate` | Runs `trakt_discovery.py validate` and returns its output (409 while one is running) |
| `POST /api/restart` | Restarts the scheduler in place (202). 409 with the names in `running` while a job of the page runs, unless the body is `{"force": true}` |
| `GET /api/overview` | At a glance: `last_poll`, `last_discovery`, `problems` (open alerts), `features`, `waiting` and `dry_run` (the saved general one), so that a change made in another window shows up |
| `GET /api/trakt` | Trakt state: `unconfigured` / `disconnected` / `expired` / `rejected` / `connected`, plus a pending sign-in code |
| `POST /api/trakt/connect`, `/api/trakt/cancel` | Start / abandon a Trakt device-code sign-in |
| `GET /api/keep` | Keeping titles: the mode, `counts`, `preview` (dry run only), the 20 `recent` decisions and what is `held` (live only), `leftover` (off, but titles were marked `leave-early`). Titles in `keep:not-there` are not counted. `held` has the `reasons` as sentences, `early` (so many will get `leave-early`) and a `fingerprint` of everything that is held |
| `POST /api/keep/confirm` | **Let them go**: `{"fingerprint"}` from the page's last `GET /api/keep`. Runs the function behind `keep.py confirm`, under the same lock. 409 if something else is held by now, while the part is not live, or while the scheduler is busy with the same titles for more than 20 s |
| `GET /api/shows/examples` | New shows and seasons: the sentence for each choice of first episodes, last episode and previews, for a show with 3 seasons of 8 episodes |
| `GET /api/queue` | Downloads: the mode, `stopped`, the last removals, what waits for its hour, in a dry run what it would remove, and the space saved |
| `POST /api/queue/resume` | Lets the queue guard go on after it has stopped. 409 while the database is busy |
| `GET /api/estimate/inputs` | Storage estimator: what was read last (averages, no single titles), the state of the reading, and the numbers of the settings |
| `POST /api/estimate/refresh` | Reads Radarr, Sonarr and Maintainerr again, as a job |
| `GET /api/estimate?films=&shows=&first=&last=&previews=&keep=&reserve=&profile=` | Calculates. What is left out counts as in the settings; numbers out of range are cut to it. `{"error"}` while there are no sizes |
| `GET /api/people` | People and viewing log: `recording`, `playing_now`, per person `plays` and `last_play`, the copy of the Trakt history, and its job. No titles, no names |
| `POST /api/people/trakt` | Reads the whole Trakt history again, as a job. 409 while nobody is ticked or no person is behind the Trakt account |
| `GET /api/lookup/people`, `/api/lookup/profiles` | `{"items": [{"value", "label"}]}`: Jellyfin accounts, Radarr's quality profiles. Good answers are kept for 60 s; 502 if the service doesn't answer or is not set up |

Errors are `{"error": "…"}`. A body over 256 KB gets 413. Any crash inside a route is a 500 with a neutral text; the log gets the path, the kind of error, file and line, never the query, the body or the error's own text.

### Panels
A panel is the part of a page that is no setting. It has two halves with the same name: `webui/panels/<name>.py` and `webui/static/js/panels/<name>.js` (`lookup` has only the first, it serves names for fields).

- A module has the tables `GET` and `POST`: `{path: fn}`. `fn(req)` returns `(status code, data)`. `req` offers `arg()`, `number()`, `raw(limit)` and `json()`; `BadRequest(message, code)` sends the message to the browser.
- `server.py` checks the password for every request, and header and origin for every POST, **before** it looks up the route. A path that is used twice stops the start.
- A GET reads only our own database and memory. What asks another service is a POST, except the names and the Trakt status, which are cached.
- Panels never import `trakt_discovery` (it freezes the settings at import) or `anthropic`. `tests/test_imports.py` checks it.
- `webui/db.py` opens a read-only connection per call and returns an empty list while the file or a table is missing, so a panel can show its empty state. `ask(fn)` gives such a connection to a function of another module (v1.19.0).
- A new panel needs its module in `MODULES` (`webui/panels/__init__.py`), its id in `panels` of a page in `schema.py`, its script in `JS_FILES` and a `<script>` tag in `index.html`, in the same order. The rules for the script are the comment at the top of `js/core.js`.

| Panel | Shows | Reads |
|---|---|---|
| `status` | At a glance | Last poll from memory (`runs.py`, empty after a restart), last discovery run from `job_runs` (dry runs are not recorded there), problems from the open alerts in `app_state` |
| `trakt` | Trakt account | `webui/trakt_auth.py` |
| `keep` | Keeping titles | `keep_titles`, `keep_signals`, and in `app_state` the preview of the dry run and what the brakes hold |
| `shows` | New shows and seasons | `season_starts.describe()` for an invented show; the size of an episode from the last reading of the estimator |
| `queue` | Downloads | `queue_guard`, and in `app_state` whether the brake stopped it |
| `estimator` | Storage estimator | `estimator:inputs` in `app_state`; everything is calculated at each request |
| `people` | People and viewing log | `viewing_log.summary()`. The three ticks of a person fill in the fields of three settings; saving stays a step of its own |

### Jobs (`jobs.py`)
For longer work that a page starts: `start(name, label, args, timeout, stdin, heavy)`, `status`, `cancel`, `running`. The work runs in a child process (`oom_score_adj` 500), one job per name and one heavy job in all at a time, with a time limit. The child prints one JSON object per line: `{"phase", "done", "total"}` while it works, `{"result"}` or `{"error"}` at the end. The state is in memory and ends with a restart; a stop of the container also stops the jobs. Each child leads a process group of its own (v1.18.0), so Cancel and the time limit also end what it has started; a restart only ends the job itself. The storage estimator and the copy of the Trakt history use it.

### The page script
No build step and no framework. `index.html` loads `js/core.js` (elements, server calls, panels, the line for a fault in the page), `js/fields.js` (controls), `js/page.js` (menu, notices, saving, dialog, restart), `js/charts.js` (the line chart, v1.18.0), `js/panels/*.js` and `js/main.js`, in the order of `JS_FILES`. Up to 820 px wide the menu is one selection list. The footer carries the notices that Trakt and TMDB ask for, word for word, and the version. How to test and preview the page is in [_shared-conventions.md](docs/roadmap/_shared-conventions.md).

### Security
- No password, no GUI. Failed logins are delayed and logged.
- State-changing requests need the `X-Cascade-Request: 1` header and a same-origin `Origin` (CSRF protection against a site riding the browser's saved Basic-auth login).
- Strict `Content-Security-Policy: default-src 'self'`; the page loads nothing from the internet, has no inline script or style and sets all content as text, never as markup.
- The page shows film and show titles and the names of the Jellyfin accounts to whoever has the password, and for people in the viewing log how many plays are recorded and when the last one was.
- Plain HTTP, like the webhook listener: LAN or reverse proxy only.

### Trakt sign-in
`webui/trakt_auth.py` uses `trakt_client.py`, which reads the client ID and secret at each call, so a first-time setup can save them and connect without a restart. It does not import `trakt_discovery`, whose settings are frozen at import. Saving waits for a running renewal, so the two cannot overwrite each other. A client ID is enough to connect. A reconnect replaces the row only on success, so cancelling leaves the existing sign-in intact.

### Keeping the GUI in sync with `.env.example` — CRITICAL RULE
`webui/schema.py` is the GUI's only list of settings. **Any change to `.env.example` (variable added, removed, renamed; default, allowed values or meaning changed) must change `webui/schema.py` in the same pull request.** `tests/test_webui.py::SchemaSyncTest` enforces the names in both directions in CI, `tests/test_docs_sync.py` the defaults and the copies in the README, the Unraid template and this file. Help text and the `restart` flag are reviewed by hand.

---

## Shared modules: settings, db, alerts, ops

Added in v1.13.2. Older modules keep reading their settings into constants at import; new code uses these.

### settings.py
`settings.value(KEY)` returns the current value of a setting, typed and clamped by its entry in `webui/schema.py`; empty or unreadable text gives the default. Called inside the function that needs it, it sees a value saved in the GUI at once, without a restart. `settings.is_set(KEY)` tells whether the setting has a value of its own.

### db.py
`connect()` opens the database like `init_db()` does and creates missing tables from `db.SCHEMA`. Helpers: `get_state` / `set_state` / `del_state` (small remembered facts), `claim_every` (one caller per interval, across processes), `once` (exactly once in the life of a database), `job_start` / `job_note` / `job_end` (background runs; the run and the scheduler can both add facts), `lock` (one process at a time), `prune`.

Rules that keep an older image able to open a newer database: only `CREATE … IF NOT EXISTS`; a new table instead of a new column in an old one; nothing is dropped or renamed; never `PRAGMA user_version` (`check_db_writable()` rewrites it). One module owns and writes a table, others only read it.

### alerts.py
`deliver()` sends to every configured channel now: webhook (`ALERT_WEBHOOK_URL`, a POST with `content` and `text`) and mail (`SMTP_*`, `ALERT_EMAIL_*`). Texts are redacted. Trakt, AI and favorites alerts go through it too, with their own limits: once per run, or once a day.

`notify(conn, key, …)` remembers in `app_state` under `alert:<key>` what was sent: the first alert goes out at once, a reminder after 72 hours, at most 6 alerts in 24 hours over all keys (a held-back one is logged and tried again). Two processes with the same key at the same moment send one alert. If every channel fails, it is tried again after an hour. `resolve()` forgets the key and can say once that all is well again.

`tick()` runs every 15 minutes in the watchdog thread and looks for **silent stops**:

| Key | When | Subject |
|---|---|---|
| `discovery-silent` | Discovery is on, `DRY_RUN` is off, and no run finished successfully in the last 26 hours. Switching discovery on or `DRY_RUN` off starts the 26 hours again | `No new titles since <date>` |
| `discovery-empty` | Discovery is on, `DRY_RUN` is off, and the last 3 good runs all requested nothing | `The nightly search asked for nothing` |
| `service-<name>` | Sonarr, Radarr, Jellyfin, SABnzbd or Seerr gave no good answer for 3 hours; a refused key counts too | `<Name> has not answered for 3 hours`, later `Working again: <Name>` |
| `database` | The database can't be opened, read or written (remembered in memory only, so a restart sends it again). No other check runs meanwhile | `The database cannot be used`, later `The database can be used again` |
| `playback-loop` | Two or more restarts of the playback loop within 24 hours, or the loop is switched off | `The playback check hangs` |

Each service that is configured gets one small GET (5 s, no retry). After the first start the clock begins at the first tick, so an update never sends a message by itself. Time in which nobody looked does not count: after a gap of more than an hour a service that was already failing gets its 3 hours again, after more than 26 hours the discovery clock starts again too. Alerts that are already open stay open. The texts contain no titles and no names of people.

### ops.py
Operator commands, standard library only. Run them with `docker exec cascade-media python /app/ops.py …`, or pipe the file into an older container: `docker exec -i cascade-media python - backup LABEL < ops.py`.

| Command | Effect |
|---|---|
| `backup LABEL` | A backup set in `<data>/backups/<UTC time>_<label>/`: database (SQLite's own backup, then checked), `gui_settings.json`, `manifest.json` (version, rows per table, non-secret settings). Keeps the newest 14 |
| `verify [SET]` | Read-only: database check, tables that lost rows, settings that differ. Exit code 1 if it finds any of these, also after a setting was changed on purpose. Rows of a show that was removed from Sonarr are only a note, unless every show is gone, or more than five and more than a tenth of them |
| `report [--hours 26]` | Read-only: version, runs, open alerts, counts |
| `set KEY=VALUE …` | Saves settings through the GUI's own API; `KEY=` saves an empty value, `--reset KEY` goes back to `.env` |
| `restart` | Asks the GUI for a restart and waits until the health check answers |
| `rehearsal DIR` | A neutralised copy of the data folder for a trial container: cannot renew the Trakt sign-in, dry run on, no AI keys, no alerts |
| `restore SET --settings` | Puts the saved settings back |
| `restore SET --db` | Puts the database back. Refuses while a scheduler runs, keeps the current files in `<time>_replaced/`, keeps a newer Trakt sign-in |

---

## Environment Variables - Complete Reference

> **Critical rule:** every variable here and in `.env.example` must also be a field in `webui/schema.py`, changed in the same pull request. See [webui/ - Settings Web GUI](#webui---settings-web-gui).

Defaults and meaning are in the [README table](./README.md#environment-variables), in `.env.example` and on the settings page. This list says which part reads what.

| Area | Variables | Read by |
|---|---|---|
| Services | `SONARR_URL`, `SONARR_API_KEY`, `RADARR_URL`, `RADARR_API_KEY`, `JELLYFIN_URL`, `JELLYFIN_API_KEY`, `SEERR_URL`, `SEERR_API_KEY`, `SABNZBD_URL`, `SABNZBD_API_KEY` | `media_automation.py`, `trakt_discovery.py` (requests, AI do-not-suggest list, `validate`) |
| Users | `JELLYFIN_USER_IDS` | `media_automation.py`, `favorites.py`, `validate` |
| | `SEERR_USER_ID` | `trakt_discovery.py` |
| Cascade | `WATCH_THRESHOLD`, `NEW_SERIES_LOOKBACK_HOURS`, `INPROGRESS_BOOST_WINDOW_DAYS`, `AUTO_IMPORT_BLOCKED` | `media_automation.py` |
| Downloads | `QUEUE_GUARD` | `queue_guard.py`; read live, no restart |
| | `DRY_RUN` | every script |
| New shows | `NEW_SHOW_FIRST_EPISODES`, `NEW_SHOW_LAST_EPISODE`, `NEW_SHOW_PREVIEWS`, `NEW_SHOW_REST_TRIGGER`, `NEW_SHOW_REST_PRIORITY` | `season_starts.py`, `media_automation.py`; read live, no restart |
| Scheduler and webhook | `RUN_INTERVAL_MINUTES`, `PLAYBACK_CHECK_INTERVAL`, `RUN_CATCHUP_ON_START`, `WEBHOOK_PORT`, `WEBHOOK_SECRET`, `MAX_WEBHOOK_CONNECTIONS`, `MAX_PENDING_WEBHOOKS`, `SCRIPT_TIMEOUT_MINUTES`, `TRAKT_SCRIPT_TIMEOUT` | `scheduler.py` |
| | `LOG_LEVEL` | `media_automation.py`, `trakt_discovery.py` |
| Web GUI | `WEBUI_PASSWORD` (unset = GUI off; only settable in `.env`), `WEBUI_PORT` | `webui/server.py`, `ops.py` |
| Discovery schedule | `TRAKT_DISCOVERY_ENABLED`, `TRAKT_DISCOVERY_TIME`, `TRAKT_DISCOVERY_TZ` | `scheduler.py`; `alerts.py` reads the switch and the time zone |
| Trakt app | `TRAKT_CLIENT_ID`, `TRAKT_CLIENT_SECRET` | `trakt_client.py`; `trakt_discovery.py` checks the ID |
| Discovery | `TRAKT_DISCOVER_SHOWS`, `TRAKT_DISCOVER_MOVIES`, `TRAKT_LISTS`, `TRAKT_ITEMS_PER_LIST`, `TRAKT_MAX_REQUESTS_PER_CYCLE`, `TRAKT_MAX_SHOW_REQUESTS`, `TRAKT_MAX_MOVIE_REQUESTS`, `TRAKT_SEERR_RECHECK_DAYS`, `TRAKT_CROSS_LIST_PRIORITY`, `TRAKT_CROSS_LIST_SOURCES`, `TRAKT_CROSS_LIST_TARGETS` | `trakt_discovery.py` |
| Filters (Trakt data) | `TRAKT_MIN_RATING`, `TRAKT_MIN_VOTES`, `TRAKT_YEARS`, `TRAKT_LANGUAGES`, `TRAKT_GENRES`, `TRAKT_EXCLUDE_GENRES`, `FILTER_CONTENT_RATINGS`, `FILTER_EXCLUDE_CONTENT_RATINGS` | `trakt_discovery.py` |
| Premium bypass | `TRAKT_PREMIUM_BYPASS_ENABLED`, `TRAKT_PREMIUM_BYPASS_MIN_RATING`, `TRAKT_PREMIUM_BYPASS_LISTS`, `TRAKT_PREMIUM_BYPASS_FILTERS` | `trakt_discovery.py` |
| Filters (TMDB) | `TMDB_API_KEY`, `TMDB_MAX_EPISODES`, `TMDB_MAX_SEASONS`, `TMDB_ALLOWED_SHOW_STATUS`, `TMDB_EXCLUDE_SHOW_TYPES`, `TMDB_ALLOWED_NETWORKS`, `TMDB_DISALLOWED_NETWORKS`, `TMDB_DISALLOWED_PROVIDERS`, `TMDB_PROVIDER_REGION`, `TMDB_ORIGINAL_LANGUAGE` | `trakt_discovery.py` |
| AI discovery | `GEMINI_API_KEY`, `AI_MODEL`, `AI_WEB_SEARCH`, `AI_HISTORY_ITEMS`, `AI_SUGGESTIONS_MULTIPLIER`, `AI_TIMEOUT_SECONDS`, `AI_MIN_RATING`, `AI_MIN_VOTES` | `trakt_discovery.py` |
| Taste profile | `AI_PROFILE`, `AI_PROFILE_JELLYFIN_USER`, `AI_PROFILE_HALF_LIFE_DAYS` | `trakt_discovery.py`, `taste_profile.py`; `people.py` reads the Jellyfin user |
| Favorites | `FAVORITES_ENABLED`, `FAVORITES_DRY_RUN`, `FAVORITES_FROM_PROFILE`, `FAVORITES_TO_PROFILE`, `FAVORITES_TAG`, `FAVORITES_TAG_SERIES`, `FAVORITES_SAB_PRIORITY`, `FAVORITES_CHECK_INTERVAL_SECONDS`, `FAVORITES_JELLYFIN_USER_IDS` | `favorites.py` |
| Viewing log | `HISTORY_USERS` | `viewing_log.py`; read live, no restart |
| What stays | `KEEP_MODE`, `KEEP_STAR_THRESHOLD`, `KEEP_MANAGE_PROFILES`, `MAINTAINERR_URL` | `keep.py`, `trakt_ratings.py`, `maintainerr.py` |
| Alerts | `ALERT_WEBHOOK_URL`, `ALERT_EMAIL_TO`, `ALERT_EMAIL_FROM`, `ALERT_EMAIL_SUBJECT_PREFIX`, `SMTP_HOST`, `SMTP_PORT`, `SMTP_USER`, `SMTP_PASS`, `SMTP_USE_TLS` | `alerts.py`, `trakt_discovery.py` |

Not on the settings page, because they shape the container or are only meant for tests and rescue work:

| Variable | Default | Meaning |
|---|---|---|
| `DATA_DIR` | `./data` | Host folder mapped to `/data`; read by `docker-compose.yml`, not by the code |
| `DB_PATH` | `/data/media_automation.db` | Where the database is; the other files go next to it |
| `CONFIG_OVERRIDES_PATH` | `gui_settings.json` next to the database | Where the GUI's settings are stored |
| `STALE_CLAIM_MINUTES` | `30` | After how many minutes an unfinished series setup counts as abandoned and may be taken over |
| `APP_DIR` | `/mnt/user/appdata/media-automation` | Folder `update.sh` works in |

### Format Examples

| Variable | Format | Example |
|----------|--------|---------|
| `TRAKT_YEARS` | `MIN-MAX` | `2020-2026` |
| `TRAKT_GENRES` | lowercase slugs | `drama,comedy,thriller` |
| `TRAKT_LANGUAGES` | ISO 639-1 | `en,es,fr` |
| `TRAKT_DISCOVERY_TIME` | HH:MM (24h) | `22:00` |
| `TRAKT_DISCOVERY_TZ` | IANA timezone | `America/New_York` |
| `JELLYFIN_USER_IDS` | UUIDs | `a1b2c3d4...,e5f6a7b8...` |
| `FILTER_CONTENT_RATINGS` | certifications | `TV-MA,TV-14,R,PG-13` |

### TMDB Network Names (case-sensitive)

| Service | TMDB Name |
|---------|-----------|
| Netflix | `Netflix` |
| Apple TV+ | `Apple TV` (without the `+`) |
| HBO Max | `HBO Max` (for a while `Max`, which matches nothing any more) |
| HBO, the channel | `HBO` |
| Amazon | `Prime Video` (as a *provider* it is `Amazon Prime Video`) |
| Hulu | `Hulu` |
| Disney+ | `Disney+` |
| Peacock | `Peacock` |
| Paramount+ | `Paramount+` |
| AMC | `AMC+`, `AMC` |
| Showtime | `Showtime` |
| Starz | `Starz` |
| FX | `FX`, `FXX` |
| CBS | `CBS` |
| NBC | `NBC` |
| ABC | `ABC (US)` |
| FOX | `FOX` |
| The CW | `The CW` |
| BBC | `BBC One`, `BBC Two`, `BBC Three` |
| Crunchyroll | `Crunchyroll` |

> TMDB renames networks when a service is rebranded, and the filter then silently stops matching. Netflix, Hulu, HBO, HBO Max, Apple TV, Disney+ and Prime Video were checked against TMDB on 2026-12-24.

### Networks vs Watch Providers

Two filters target streaming services; they answer different questions and miss different things:

| Filter | Source | What it checks | Matching | Misses |
|--------|--------|----------------|----------|--------|
| `TMDB_DISALLOWED_NETWORKS` | `tv.networks[]` | The show's *originating* broadcast network | Exact, case-sensitive | Shows distributed by streaming services but originating elsewhere (e.g. Bodyguard — BBC One on TMDB, Netflix in reality); also misses rebrand variants |
| `TMDB_DISALLOWED_PROVIDERS` | `tv/{id}/watch/providers` `flatrate` | What's *currently streaming* the show in your region | Case-sensitive `startswith` | Anything not on a subscription tier in `TMDB_PROVIDER_REGION` (rent/buy providers are intentionally ignored) |

Both filters are **shows only** — movies are deliberately excluded because theatrical releases often have higher-quality non-streaming versions (UHD Blu-ray rips, theatrical remuxes) available even when the streaming version is on a subscription you have.

Both filters run if both are set. Either skip wins. Skip reasons recorded in `trakt_discovered.action`: `skipped_disallowed_network` and `skipped_disallowed_provider` respectively.

Premium bypass (`TRAKT_PREMIUM_BYPASS_FILTERS`) applies to neither: subscription overlap isn't quality-dependent. A show whose *status* is bypassed is still checked against every other filter (until v1.13.4 the filters after the status were skipped for it).

---

## Database Schema

SQLite, `/data/media_automation.db`. "Owner" is the module that creates and writes the table.

### Tables

**`processed_series`** - Series whose monitoring is set up. Owner: `media_automation.py`
```sql
sonarr_id INTEGER PRIMARY KEY, title TEXT, processed_at TEXT, status TEXT
-- status: "in_progress" (claimed by a running process) | "done"
```

**`unlocked_seasons`** - Seasons unlocked for download. Owner: `media_automation.py`
```sql
sonarr_id INTEGER, season_number INTEGER, unlocked_by TEXT, unlocked_at TEXT
PRIMARY KEY (sonarr_id, season_number)
-- unlocked_by: "initial_setup", "existing_content" (catch-up), username (next season),
--              "watched-e01:username" (the number of the watched episode), "playback:username", "activity-log:user id" (a play the loop
--              missed), "monitored-in-sonarr" (somebody switched the season on by hand)
-- A row means the whole season was asked for. A season that started small gets it at its first play.
```

**`season_starts`** (v1.16.0) - Seasons that wait for their first play or are being fetched. Owner: `season_starts.py`
```sql
sonarr_id INTEGER, season_number INTEGER, title TEXT, kind TEXT, first_count INTEGER, want_last INTEGER,
wanted TEXT, known_total INTEGER, start_complete INTEGER, state TEXT, started_at TEXT,
triggered_at TEXT, triggered_by TEXT, trigger_episode INTEGER, priority TEXT,
monitored_at TEXT, searched_at TEXT, search_rounds INTEGER, finished_at TEXT
PRIMARY KEY (sonarr_id, season_number)
-- kind: "start" (requested season) | "preview" (episode 1 only) | "unlock" (an older show, or a next season)
-- state: "waiting" -> "fetching" -> "done"
-- first_count, want_last: the settings when the show was set up
-- wanted: JSON list of the episode numbers that were switched on once; they are never fetched a second
--         time, so a deleted file stays away
-- known_total: episodes known at the last look; start_complete: 1 = nothing can be added to the start any more
-- started_at: plays before it do not count
-- monitored_at, searched_at, search_rounds: the steps of the fetch that are done
```

**`queue_guard`** (v1.17.0) - Downloads that were removed from the queue, or wait for it. Owner: `queue_guard.py`

| Column | Type | Description |
|---|---|---|
| `app`, `download_id` | TEXT | `radarr` or `sonarr`, and the download's ID there. Primary key |
| `arr_id`, `episode_ids` | INTEGER, TEXT | Film or series; the episodes as a JSON list |
| `title`, `release`, `indexer`, `size_bytes` | | What it was |
| `reason`, `detail` | TEXT | `repeat` or `refused`, and why |
| `first_seen`, `last_seen` | TEXT | ISO times. Rows go after 90 days, a removal only once its block was given back (`released_at`) |
| `dry` | INTEGER | 1 = only noted in a dry run |
| `removed_at`, `released_at` | TEXT | When it was removed; when its blocklist entry was taken back |

**`watch_events`** (v1.19.0) - What was played, one row per play and source. Owner: `viewing_log.py`

| Column | Description |
|---|---|
| `person` | Jellyfin user ID, lower case, no dashes |
| `source`, `source_ref` | `jellyfin` (recorded here), `jellyfin_log`, `jellystat`, `trakt`, `correction`, and the key there. Unique together with `person` |
| `media_type`, `tmdb_id`, `season`, `episode` | `movie` or `episode`; for an episode `tmdb_id` is the show. NULL = not known yet |
| `title`, `episode_title`, `year`, `item_id`, `series_item_id`, `app`, `device` | As the source gave them |
| `started_at`, `ended_at`, `time_quality` | Either time may be NULL. `exact`, `minute`, `day` or `bulk` (the date means nothing) |
| `minutes`, `runtime_min`, `max_pct` | Watched without pauses; the furthest point in percent |
| `is_open`, `last_seen_at`, `last_position` | A play that is going on |
| `removed` | 0 shown, 1 no longer at the source, 2 hidden by a correction |
| `dup_of` | The row that stands for the same play |
| `looked_up_at`, `created_at` | Last question for the title number; when the row was written |

**`watch_plays`** (v1.19.0) - View on `watch_events` without duplicates and hidden rows. **Read this one.** Adds `played_at` (start, else end), `opened` (1 from 10 minutes or half of a short runtime; without minutes 1 for `trakt` and `correction`; NULL = not known, always so for `bulk`) and `finished` (from 80 %, NULL = not known).

**`priority_boosts`** - Seasons whose downloads were moved up in SABnzbd. No longer written since v1.16.0. Owner: `media_automation.py`
```sql
sonarr_id INTEGER, season_number INTEGER, boosted_at TEXT
PRIMARY KEY (sonarr_id, season_number)
```

**`episode_boosts`** (v1.7.0) - Single episodes moved up by the in-progress boost. Owner: `media_automation.py`
```sql
sonarr_id INTEGER, season_number INTEGER, episode_number INTEGER, boosted_at TEXT
PRIMARY KEY (sonarr_id, season_number, episode_number)
```

**`trakt_tokens`** - The Trakt sign-in, one row. Owner: `trakt_client.py`; `reauth` in `trakt_discovery.py` clears it
```sql
id INTEGER PRIMARY KEY CHECK(id=1), access_token TEXT, refresh_token TEXT, expires_at TEXT, created_at TEXT
```

**`trakt_discovered`** - What discovery decided about each title. Owner: `trakt_discovery.py`
```sql
media_type TEXT, trakt_id INTEGER, tmdb_id INTEGER, title TEXT, source TEXT,
discovered_at TEXT, action TEXT, rating REAL
PRIMARY KEY (media_type, trakt_id, source)
```

**`trakt_request_log`** - Every request sent to Seerr; `reset` leaves it alone. Owner: `trakt_discovery.py`
```sql
id INTEGER PRIMARY KEY AUTOINCREMENT, media_type TEXT, tmdb_id INTEGER,
title TEXT, source TEXT, requested_at TEXT
```

**`ai_title_metadata`** (v1.10.0) - Cache of TMDB keywords, cast, directors and runtime for the taste profile. Owner: `taste_profile.py`; created on the first run with `AI_PROFILE=true`
```sql
tmdb_id INTEGER, media_type TEXT, title TEXT, keywords TEXT, cast_names TEXT, directors TEXT,
runtime INTEGER, collected_at TEXT
PRIMARY KEY (tmdb_id, media_type)
-- keywords, cast_names, directors: JSON arrays
```

**`favorite_items`** (v1.12.0) - Favorites job ledger; created on the first real (non-dry-run) write. Owner: `favorites.py`
```sql
media_type TEXT, ext_id INTEGER, arr_id INTEGER, title TEXT, favorited_by TEXT,
action TEXT, processed_at TEXT, searched_at TEXT, priority_state TEXT, priority_at TEXT
PRIMARY KEY (media_type, ext_id)
-- media_type: "movie" (ext_id = TMDB id, arr_id = Radarr id) | "series" (ext_id = TVDB id, arr_id = Sonarr id)
-- action: "upgraded" | "tagged"
-- priority_state (upgraded movies only): "pending" | "set" | "expired" | NULL (priority disabled)
```

**`app_state`** (v1.13.2) - Small remembered facts. Owner: `db.py`
```sql
key TEXT PRIMARY KEY, value TEXT, updated_at TEXT
-- value: JSON
-- "alert:<key>"    what was sent: {"first", "last", "sent"}
-- "small-start:<sonarr id>"   the show was set up small; 1 once Sonarr's monitorNewItems is "none"
-- "setup:<sonarr id>"         until a set-up is done: when it was first tried, and the seasons it is about (a repeated
--                             one must not guess from files). Plays before that time do not count
-- "marked:<user id>"          times at which lists or whole shows were marked as watched
-- "new-series:looked-until"   start of the last poll that left no new show open
-- "every:season-fetch"        the last look at seasons that have been fetched for more than 30 minutes
-- "queue-guard:stopped"        time and number of removals when the brake stopped it
-- "queue-guard:resumed"        when somebody let it go on; removals before that no longer count
-- "queue-guard:removing"       removals asked for but not confirmed yet, per app
-- "viewing:trakt"              whose Trakt history was copied, when, and what Trakt said the last time
-- "estimator:inputs"           sizes, keep times and planned removals, read by the storage estimator
-- "alerts.since"   when the check for silent stops ran for the first time
-- "alerts.last-tick", "alerts.probe"   when it ran last, and its test write
-- "alerts.discovery-off"   from when the 26 hours count again (discovery off, dry run, or a long gap)
-- "alerts.sent"    times of the alerts of the last 24 hours (for the limit of 6)
-- "service:<name>" last good and first bad answer: {"ok", "down", "problem"}
-- "every:<key>", "once:<name>"   written by claim_every() and once()
-- "repair:missed-episodes"   the one-time repair of v1.13.4: counts and what is still open, numbers only. Owner: media_automation.py
-- "stars.on_since"   stars given before this moment do nothing. Owner: trakt_ratings.py
-- "trakt.ratings-seen"   per type: Trakt's last change and our last read. Owner: trakt_ratings.py
-- "keep:<name>" notes of keep.py: accounts read once, episode hearts, films waiting for their search, what the
--               brakes hold, the last confirm, the preview of a dry run, when Maintainerr's rules ran,
--               decided titles that are no longer in Radarr or Sonarr ("keep:not-there", for the page's numbers)
-- "trakt:auth"     how the last renewal of the stored sign-in went: {"token" (short hash), "kind", "reason", "dead", "next_attempt"}. Owner: trakt_client.py
```

**`job_runs`** (v1.13.2) - One row per background run. Rows older than 400 days are deleted when the scheduler starts. Owner: `db.py`; the scheduler writes start and end, the run itself its counts
```sql
id INTEGER PRIMARY KEY, job TEXT, subject TEXT, started_at TEXT, finished_at TEXT,
ok INTEGER, dry_run INTEGER, detail TEXT
-- job: "discovery"
-- detail: JSON with counts and short reasons, never titles or names, e.g. {"requested": 4}
```

**`trakt_ratings`** (v1.14.0) - The stars and thumbs of the connected Trakt account. Owner: `trakt_ratings.py`
```sql
media_type TEXT ('movie' | 'show'), trakt_id INTEGER, tmdb_id INTEGER, tvdb_id INTEGER, title TEXT,
rating INTEGER, rated_at TEXT,           -- what Trakt says now; NULL once the star is removed
is_thumb INTEGER,                        -- 1 = sent by a streaming app, never decides anything
hand_rating INTEGER, hand_rated_at TEXT, -- newest star given by hand; a thumb never overwrites it
gone_since TEXT, changed_at TEXT
PRIMARY KEY (media_type, trakt_id)
```

**`keep_signals`** (v1.14.0) - Hearts per account and `favorites` tags written by hand. Owner: `keep.py`
```sql
media_type TEXT, ext_id INTEGER,         -- TMDB id of a movie, TVDB id of a show
source TEXT ('heart' | 'tag'), account TEXT (Jellyfin user id | 'hand'),
state TEXT,                              -- 'on' | 'missing' | 'removing' | 'gone' | 'off'
since TEXT, gone_since TEXT, seen_at TEXT
PRIMARY KEY (media_type, ext_id, source, account)
```

**`keep_titles`** (v1.14.0) - What was decided about a title and whether it is done. Owner: `keep.py`
```sql
media_type TEXT, ext_id INTEGER, arr_id INTEGER, title TEXT,
verdict TEXT,                            -- 'keep' | 'leave_early' | 'protection_off' | 'none'
reason TEXT, kept_since TEXT, decided_at TEXT,
applied_at TEXT,                         -- NULL = still to be written to Radarr/Sonarr
tag_owner TEXT ('container' | 'hand' | 'released' | 'taken'),
held TEXT,                               -- why a brake holds it back
check_after TEXT,                        -- when to look whether a kept title has left "Leaving Soon"
attempts INTEGER, last_error TEXT
PRIMARY KEY (media_type, ext_id)
```
Index: `ix_job_runs_job` on `(job, started_at)`.

An older image ignores tables it does not know, so going back one version needs no change to the database.

### Configuration
- Journal: WAL (Write-Ahead Logging). The newest rows are in the `-wal` file: back up with `ops.py backup`, never by copying the `.db` file
- Busy timeout: 30 seconds (5 seconds for the watchdog and for recording runs)
- Init retry: 5 attempts
- File mode 0660, tightened at every start

---

## API Integrations

Every request to Jellyfin carries `Authorization: MediaBrowser Token="<key>"` (Jellyfin 12 refuses the older `X-Emby-Token` and `?api_key=`). Sonarr, Radarr and Seerr get `X-Api-Key`, SABnzbd its key in the query string.

### Sonarr
| Endpoint (`/api/v3`) | Method | Usage |
|----------|--------|-------|
| `/series`, `/series/{id}`, `/series?tvdbId={id}` | GET | List / get series |
| `/seasonpass` | POST | Switch seasons on or off. Changes only the season flags; `PUT /series/{id}` would also set every episode |
| `/series/editor` | PUT | Add or remove the tags `favorites` and `leave-early`; `monitorNewItems` of shows that started small |
| `/episode?seriesId={id}` | GET | Get episodes |
| `/episode/{id}` | PUT | Monitor one episode (catch-up) |
| `/episode/monitor` | PUT | Monitor many episodes at once (new series, season unlock, repair) |
| `/history/series?seriesId={id}&seasonNumber={n}` | GET | Has an episode ever been grabbed, imported or deleted? (repair, first episodes that are searched again) |
| `/command` | POST | `SeasonSearch`, `EpisodeSearch`, `ManualImport` |
| `/queue` | GET | Download queue |
| `/queue/{id}` | DELETE | Cancel download |
| `/queue/grab/{id}` | POST | Hand a release over that waited because SABnzbd was away |
| `/manualimport?downloadId={id}` | GET | Files of a blocked download |
| `/tag` | GET, POST | Find / create the favorites tag |
| `/system/status` | GET | `validate`, check for silent stops |

> **Known limitation — "matched by ID" import blocks.** When a completed download's release name doesn't parse to a library title (e.g. `Battlestar.Galactica.2005.S02E01` vs `Battlestar Galactica (2003)`), Sonarr/Radarr can only match it via grab-history ID and refuses to auto-import as a safety measure (`importBlocked`/`importPending`, *"Automatic import is not possible / Manual Import required"*). There is no config toggle to force import-by-ID. Since v1.8.0 the scheduler resolves them itself when `AUTO_IMPORT_BLOCKED=true` (`GET /api/v3/manualimport?downloadId=` → `POST /api/v3/command {"name":"ManualImport"}`). Since v1.11.0 it only acts on the *arr's own "matched to series/movie by ID" message (not the release name), skips candidates with any `rejections` and sample files, skips a download whose files map to the same movie/episode, and handles each downloadId once per run; DRY_RUN performs the read-only lookup and logs the files it would import.

### Radarr (optional)
| Endpoint (`/api/v3`) | Method | Usage |
|----------|--------|-------|
| `/movie` | GET | Movies you have: the AI's do-not-suggest list, tags, profiles and file quality for `keep.py` |
| `/movie?tmdbId={id}`, `/movie/{id}` | GET | Find a hearted movie, check a change |
| `/movie/editor` | PUT | Set quality profile and monitoring, add or remove tags |
| `/qualityprofile` | GET | Resolve profile names; the list on the settings page |
| `/tag` | GET, POST | Find / create the favorites tag |
| `/command` | POST | `MoviesSearch`, `ManualImport` |
| `/queue`, `/manualimport?downloadId={id}` | GET | Blocked imports, downloads of upgraded movies |
| `/system/status` | GET | `validate`, check for silent stops |

### Jellyfin
| Endpoint | Usage |
|----------|-------|
| `/Users`, `/Users/{id}` | Find a user by name; user info; the names on the settings page |
| `/Users/{id}/Items` | Watched episodes, favorites, play state for the taste profile |
| `/Items?userId={id}` | Hearts, and which titles are there (`keep.py`) |
| `/UserFavoriteItems/{id}?userId={id}` (DELETE) | Take the star-giver's own heart off after a low star |
| `/Users/{id}/Items/{id}`, `/Items/{id}` | A show's TVDB id |
| `/Sessions` | Active playback; the viewing log |
| `/System/ActivityLog/Entries`, `/Items?ids=…` | Plays the loop missed; import and title numbers of the viewing log |
| `/System/Info` | `validate`, check for silent stops |

### Seerr
| Endpoint (`/api/v1`) | Usage |
|----------|-------|
| `/request` | List / create requests |
| `/tv/{tmdb_id}`, `/movie/{tmdb_id}` | Is the title available or requested? |
| `/user`, `/auth/me` | Whose number a request tag starts with (`people.py`) |
| `/status` | `validate` |
| `/settings/main` | Check for silent stops (needs a valid key, `/status` does not) |

### SABnzbd (optional)
| Mode | Usage |
|------|-------|
| `queue` | Get download queue |
| `queue` + `name=priority` | Set priority: -1 low, 0 normal, 1 high, 2 force. Any priority change also resumes a paused job |
| `switch` | Move a job to a place in the queue |
| `get_config` (`misc`) | How much disk space SABnzbd keeps free, asked only while its queue is paused |
| `version` | `validate` |

### Maintainerr (optional)
| Endpoint (`/api`) | Method | Usage |
|----------|--------|-------|
| `/rules?activeOnly=true` | GET | Rule groups: days, notice, tags they look at |
| `/rules/{id}/execute` | POST | Run the rules of one type now (409 = already running) |
| `/collections/media?collectionId={id}`, `/collections/media/{id}/content/1` | GET | What is in "Leaving Soon" |

No key: Maintainerr has none. Keep it inside your network.

### Trakt
| Endpoint | Auth | Usage |
|----------|------|-------|
| `/oauth/device/code` (on `auth.trakt.tv`) | No | Start a sign-in |
| `/oauth/device/token` (on `auth.trakt.tv`) | No | Has the code been approved? |
| `/oauth/token` (on `auth.trakt.tv`) | No | Renew the sign-in |
| `/users/settings` | Yes | Is the sign-in still accepted? (GUI) |
| `/sync/last_activities` | Yes | `validate`; has a rating changed, or a play been added? |
| `/sync/history` | Yes | Copy for the viewing log (250 a page) |
| `/sync/ratings/{type}s` | Yes | Stars and thumbs (all pages) |
| `/recommendations/{type}s` | Yes | Recommendations |
| `/users/me/watchlist/{type}s` | Yes | Watchlist (all pages) |
| `/users/me/watched/{type}s` | Yes | Watch history (all pages) |
| `/users/me/ratings/{type}s` | Yes | Ratings for the taste profile (all pages) |
| `/{type}s/trending` | No | Trending |
| `/{type}s/popular` | No | Popular |
| `/{type}s/anticipated` | No | Anticipated |
| `/search/{type}` | No | Find the title an AI suggestion means |

### TMDB (optional)
| Endpoint (`/3`) | Usage |
|----------|-------|
| `/tv/{id}`, `/movie/{id}` | Details for the filters; keywords and credits for the taste profile |
| `/tv/{id}/watch/providers` | Who streams the show |
| `/trending/{type}/week` | Trending titles for the AI prompt |
| `/configuration` | `validate` |

### Gemini (optional)
| Endpoint (`generativelanguage.googleapis.com/v1beta`) | Usage |
|----------|-------|
| `POST /models/{model}:generateContent` | One call per discovery run, with the `google_search` tool if `AI_WEB_SEARCH`; the key travels in a header |

### Alert channels (optional)
A POST to `ALERT_WEBHOOK_URL`, and SMTP to `SMTP_HOST` with the server certificate verified.

---

## Execution Flows

### Flow 1: New Series (Webhook)
```
Sonarr SeriesAdd -> POST :9191 -> webhook worker
-> media_automation.py webhook <id>
  -> determine_target_season (Seerr > earlier try > files > S01)
  -> season_plan (whole season, or a small start)
  -> apply_monitoring (season flags first, then episodes in bulk)
  -> wait 15s + re-apply
  -> whole season: SeasonSearch + EpisodeSearch for E01 previews
     small start:  waiting rows in season_starts, then one EpisodeSearch
  -> 3x cleanup passes (10s, 20s, 30s) — re-apply + cleanup queue
  -> record unlocked seasons (only those without a rest)
```
Assumes Jellyseerr's "Enable Automatic Search" is **off** on the Sonarr server — otherwise Sonarr's own `MissingEpisodeSearch` races this flow and over-grabs unrelated seasons.

### Flow 2: Poll
```
Every 15m -> media_automation.py
-> New series the webhook missed: as in flow 1
-> Shows that started small: episodes and seasons announced later, flags set by hand
-> Plays the loop missed (Jellyfin's activity log), only while a season waits
-> For each user: query Jellyfin watched
   -> An episode of a waiting season, or E01 of a locked one: unlock that season
   -> Season >= 75% of its aired episodes: unlock next, priority High
-> Once after the update to v1.13.4: fetch missed episodes
-> In-progress boost, queue guard, blocked imports, database cleanup
Then -> housekeeping.py: stars and plays from Trakt, blocks that are given back, old rows
```

### Flow 3: Playback Detection
```
Every 45s, inside the scheduler -> the viewing log notes who plays what (only people who are ticked)
-> check_active_playback
-> Poll Jellyfin /Sessions; nobody tracked plays an episode that matters: done
-> E01 of a locked season, or any episode of a waiting one
   -> claim the season -> flag and episodes on -> SeasonSearch
-> then the season-fetch step: what failed or is still missing
-> then the force-queue step: its downloads to the top of SABnzbd, in order
-> then the queue-guard step: repeated and refused downloads out of the queue
-> then the favorites step: a new heart protects and upgrades
-> then the keep step: hearts, tags, stars -> verdict -> tags
```

### Flow 4: Trakt Discovery
```
Daily -> trakt_discovery.py discover
-> Database writable? (no: exit 3)   Any watched history readable? (no: exit 4)
-> Cross-list priority: Pass 1 (source+target), Pass 2 (rest)
-> 13-stage filter pipeline
-> Request via Seerr (S01 for shows, full for movies)
-> job_runs: ok, requested
```

### Flow 5: Silent stops
```
Every 15m, watchdog thread -> alerts.tick
-> Last good discovery run, last three request counts
-> One small GET per configured service
-> Restarts of the playback loop
-> notify() or resolve() -> webhook + mail
```

---

## Filter Pipeline

### Trakt Discovery (13 stages)

```
1.  Has trakt_id?          --NO--> Skip
2.  Has tmdb_id?           --NO--> Skip (terminal)
3.  Already discovered?    --YES-> Skip
4.  In watch history?      --YES-> Skip (terminal); history unknown: skip, nothing recorded
5.  Rating >= min?         --NO--> Skip (soft)
6.  Votes >= min?          --NO--> Skip (soft)
7.  Year in range?         --NO--> Premium bypass? / Skip (soft)
8.  Genre excluded?        --YES-> Skip (soft)
9.  Content rating OK?     --NO--> Skip (soft)
10. TMDB filters pass?     --NO--> Premium bypass (show status only)? / Skip (soft); TMDB unreachable: skip, nothing recorded
11. In Seerr already?      --YES-> Skip (time-gated)
12. Under request limit?   --NO--> Stop
13. Request via Seerr      ------> "requested" (terminal); failed: nothing recorded
```

A missing rating or vote count fails any floor above 0. An allow-list of content ratings also rejects titles without one; a block-list alone lets them through. A title that only lacks a single TMDB field passes the filter for that field.

---

## Docker and Deployment

### Build
- Base: `python:3.11-slim`, pinned by digest
- Deps: `requests`, `tzdata` (and what `requests` needs), pinned with hashes in `requirements.txt`
- Code: `COPY *.py /app/` and `webui/`, byte-compiled; `/app` belongs to root
- Entry: `python scheduler.py` as UID 99, GID 100
- Data: `/data` volume

### Compose
- Image: `ghcr.io/normalee1993/cascade-media:latest`
- Restart: `unless-stopped`
- Ports: `${WEBHOOK_PORT:-9191}` (webhook), `${WEBUI_PORT:-9292}` (settings GUI, only listens when `WEBUI_PASSWORD` is set)
- Labels: `net.unraid.docker.icon` (PNG logo), `net.unraid.docker.webui` (Unraid Docker-tab WebUI link) and `net.unraid.docker.managed`
- Volume: `${DATA_DIR:-./data}:/data`
- Limits: 768 MB memory (256 MB before v1.13.2), 1 CPU
- Read-only root filesystem, 16 MB `/tmp` in memory, no capabilities, `no-new-privileges`
- Health check on `WEBHOOK_PORT`, log rotation 5 × 10 MB, 30 s to shut down

### CI/CD (GitHub Actions)
- Triggers: push to main, push v* tags, pull requests to main
- Pull requests run the unit tests only; the image is built on push to main and on tags
- Registry: ghcr.io
- Tags: semver (`X.Y.Z`, `X.Y`, `X`) + `latest`, which both main and tag builds move
- A `v*` tag also creates the GitHub Release
