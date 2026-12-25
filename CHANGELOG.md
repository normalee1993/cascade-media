# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [v1.19.0] - 2026-12-24

The container keeps its own log of what is played, and for how long. Off until you tick somebody.

### Added
- **The page People and viewing log:** one line per Jellyfin account with three ticks: whose watching unlocks seasons, whose hearts keep titles, and whose history counts for the picks. Only people with the last tick are recorded.
- **The viewing log** (`HISTORY_USERS`): what is played in Jellyfin, from when to when, how many minutes without pauses, and how far. A film you stop and go on with within half an hour is one play.
- **A copy of the Trakt history** of the same person, looked at every hour. Lists that were imported or marked in one go count as "seen, date unknown", and one play that arrives from several sources counts once.
- `python viewing_log.py import` brings in older plays: Jellyfin's activity log, Jellystat, and corrections of your own. Safe to repeat.

### Changed
- "Whose watching unlocks seasons", "Whose hearts count" and "Whose Trakt account this is" moved to the new page.

### Fixed
- A Jellyfin ID that was saved with dashes or in capitals now also unlocks a season at the moment somebody presses play.

### Notes
- Ask people before you tick them. The log stays in your own database; once the weekly picks of a later version are on, the history of ticked people goes to the AI provider you chose. `viewing_log.py erase --person <id>` deletes everything about one person.
- Nothing reads the log yet. The weekly picks (v1.21.0) and the learning (v1.22.0) will.
- SemVer: MINOR. One new setting, empty by default, one new table and one view. 2076 unit tests.

## [v1.18.0] - 2026-12-24

A new page shows what your numbers mean for your disks: how many terabytes a month, and when they are full. It informs you and never stops a download.

### Added
- **The page Storage estimator:** sliders for films and shows a week, first episodes, how long unopened titles stay and the space to keep free, with the real sizes of your library. It names the month in which the disks reach your reserve and the longest keep time that leaves room for 24 months, and draws the free space for 36 months next to your settings now.
- **Use these numbers** fills in the settings for new shows. Nothing changes before you save.
- `python estimator.py show` says the same in words.

### Changed
- "New shows and seasons" says about how many GB a new show starts with, once the estimator has read your sizes.

### Fixed
- Stopping a job of the settings page also stops what that job had started.

### Notes
- It counts that one of ten new titles gets opened and then stays two months longer, that opened shows stay while they are still running, and with hearts on, that an opened film stays in the better copy. These are assumptions, and the page says so.
- Radarr, Sonarr and Maintainerr are only read, and only when you open the page, press **Read again** or use the command.
- SemVer: MINOR. No new settings, no new tables. 1880 unit tests.

## [v1.17.0] - 2026-12-24

The same release is not downloaded twice any more, and downloads that Radarr or Sonarr refuses no longer stay in the queue for ever. Off until you switch it on.

### Added
- **`QUEUE_GUARD`** (off, dry-run, on) removes a download from the queue if the same release was imported before for the same film or episode, or if it was refused as no better for an hour and you have a file. What you picked by hand is never touched.
- **A brake:** after 5 removals within 24 hours it stops with an alert and only looks, until you let it go on.
- An alert when the same title is refused three times within a day.
- **The page Downloads** shows what was removed and why, what waits, and how much space that saved. The setting for stuck imports (`AUTO_IMPORT_BLOCKED`) moved there.
- `python queue_guard.py status | resume | replay`. `replay` counts the repeats in your past downloads.

### Notes
- A removed release is put on the blocklist of Radarr or Sonarr. It is taken back within a day after you delete the file or give the title a heart or a high star, also after you switched the guard off again.
- SemVer: MINOR. One new setting, off by default, and one new table. 1800 unit tests.

## [v1.16.0] - 2026-12-24

New shows can start small: a few episodes now, the rest of the season the moment somebody presses Play, ahead of everything else in the queue. Off until you choose a number. Shows you already have stay as they are.

### Added
- **`NEW_SHOW_FIRST_EPISODES`:** a new show starts with this many episodes instead of a whole season. `0`, the default, is the whole season as before.
- **`NEW_SHOW_LAST_EPISODE`** also fetches the last episode, **`NEW_SHOW_PREVIEWS`** switches episode 1 of the other seasons off.
- **`NEW_SHOW_REST_TRIGGER`:** what fetches the rest. Any episode started (default), the last of the first episodes started, or one episode finished.
- **`NEW_SHOW_REST_PRIORITY`:** `force` (default), `high` or `normal`. With `force` the episodes stand on top of SABnzbd's queue in the order they will be watched; two people's shows take turns.
- **The page New shows and seasons** says in one sentence what your choice means for an example show, and has buttons for two good choices: the first 2 episodes, or the first 4 and the last one.
- Episodes announced later, new seasons of a show that started small, and a season you switch on in Sonarr are looked after at every poll.
- Two alerts: SABnzbd has stopped because its disk is full while somebody waits, and many waiting seasons were switched on in Sonarr at once.

### Changed
- **Starting a preview of an older show puts the whole rest of that season on Force,** in order. Until now that was only episode 2, and the others got High.
- `python media_automation.py list` also shows the seasons that wait or are being fetched.

### Fixed
- **A season that could not be unlocked completely is finished later.** What failed is repeated, and missing episodes are searched again for 7 days. A release that Sonarr held back because SABnzbd was away is handed over when SABnzbd is back.
- **Downloads that take longer than two minutes to show up in SABnzbd get their priority too,** and the playback check no longer stands still while it waits for them.
- **A show added while the container was off for more than two days is set up.**
- **A list of shows marked as watched no longer fetches a season of each.** Three or more shows within two minutes don't count as plays, neither for episode 1 nor for the 75% rule.
- **A show that Sonarr first lists with specials only is set up when its first season appears.**
- A file that holds two episodes counts as two when the 75% are worked out.
- Catch-up also switches on the season itself, so episodes announced later arrive.

### Removed
- `SABNZBD_QUEUE_WAIT_SECONDS`. Nothing waits any more. A value left in `.env` does no harm.

### Upgrade notes
- **Force also downloads while SABnzbd is paused or over its quota.** If you use those as brakes, set `NEW_SHOW_REST_PRIORITY=high`. This also counts if you leave `NEW_SHOW_FIRST_EPISODES` at 0.
- Going back to v1.15.0 is safe for seasons that wait: it unlocks them on episode 1. A season that is just being fetched is not continued there.

### Notes
- SemVer: MINOR. Five new settings, one removed, one new table. 1636 unit tests.

## [v1.15.0] - 2026-12-24

The settings page is rebuilt. It is sorted by what you want to do, works on a phone, and always says which part is live, which one only lists what it would do, and which one is off. No setting is new, and your saved settings stay as they are.

### Added
- **At a glance,** the new first page: when your library was last checked, when the last search for new titles ran, what is wrong right now, and all parts of the container with their state.
- **Live, Dry run or Off on every page that has such a part,** always as a word with a sign, never as a colour alone. The menu marks pages with a dry run, and a bar on every page tells you when `DRY_RUN` is on for everything.
- **Keeping titles shows what your stars and hearts do:** how many titles are kept and why, what a dry run would change, the last 20 decisions, and what a brake holds back. **Let them go** does the same as `keep.py confirm`.
- **Names instead of IDs:** choose people by their Jellyfin name and film profiles from Radarr's list. If the service doesn't answer, you can type as before.
- **Phone layout:** the menu is one list at the top, and buttons are big enough for a finger. The page also works better with a keyboard and a screen reader.
- The footer names the version and carries the notices Trakt and TMDB ask for.

### Changed
- **The pages have new names and four groups:** Overview, What gets picked, What stays and downloads, System. Trakt is now connected under **System > Trakt account**, the stars are on **Keeping titles**, the general dry run is on **Schedule and safety**, and the AI's own minimum rating and votes are under **Rules for picks**. The [README](./README.md#web-gui) lists all pages.
- Settings you rarely need are folded away under **Advanced**. The search finds them too.
- `KEEP_MODE` is a choice of three buttons: Off, Dry run, On.
- The page refuses `leave-early` as `FAVORITES_TAG`, because that is the tag that lets a title go.
- Alert mails name the new pages.

### Fixed
- **The restart notice goes away when you change a setting back,** and it names the settings that wait. It used to stay until the next restart.
- `AUTO_IMPORT_BLOCKED` no longer asks for a restart. It never needed one.
- Typing a setting's default value no longer counts as an unsaved change, and what you type while the page is saving is no longer lost.
- The page could say that a restart was done while the old process was still running.
- **`DRY_RUN` counts with a space before or after it** in `.env` or the Unraid template. `DRY_RUN="true "` used to mean off. The same goes for `AUTO_IMPORT_BLOCKED` and `TRAKT_DISCOVERY_ENABLED`.
- **An empty switch in `.env` is shown as off, which is what it does.** `FAVORITES_DRY_RUN=` looked like a dry run while hearts were live.
- A value in `.env` that is not in the list of choices is shown as it is. The page used to show the first choice instead.
- A single space typed into a key field no longer deletes the saved key.
- After **Save** the message is always in sight, and if the server's answer got lost, the page no longer claims that nothing was saved.

### Notes
- SemVer: MINOR. No new settings, no new tables. 1406 unit tests, one of them opens every page in a small stub browser.
- **Whoever has the page password can now see film and show titles and the names of your Jellyfin accounts,** over plain HTTP. Keep the page inside your network.

## [v1.14.0] - 2026-12-24

Your stars and hearts can decide which titles a cleanup tool such as Maintainerr may remove. Everything new is off until you switch it on.

### Added
- **What stays** (`KEEP_MODE`: off, dry-run, on). A heart or a star of `KEEP_STAR_THRESHOLD` or more protects a title, and upgrades a movie like a heart did before. A lower star lets it go, a heart you take off ends its protection, and the newest one always wins. Somebody else's heart always keeps a title. The container never deletes media; it writes the tags `favorites` and `leave-early`.
- **Stars come from the connected Trakt account,** where Infuse sends them. Thumbs from streaming apps, and stars from before you switched it on, never count.
- **`leave-early` goes only on titles the container or the star-giver asked for,** never on another person's.
- **Brakes:** many titles leaving at once, several hearts gone at once or many profile changes at once wait for your `confirm`, with one alert.
- **Every movie on the right profile** (`KEEP_MANAGE_PROFILES`): movies with a Remux file or a protection on `FAVORITES_TO_PROFILE`, all others on `FAVORITES_FROM_PROFILE`.
- **Maintainerr** (`MAINTAINERR_URL`): its rules run right after a change, and you get an alert if a title you keep is still on its list. `validate` and Test connections check it.
- `python keep.py preview | status | old-stars | confirm | undo`.

### Changed
- `AI_PROFILE_JELLYFIN_USER` is now called "Whose Trakt account this is" on the settings page. It also decides whose heart a low star takes off.
- Small background jobs run in a process of their own after every poll (`housekeeping.py`).

### Fixed
- **A highly rated show no longer slips past the networks you block.** The premium bypass is meant to skip only the check whether a show has ended. For such a show it also skipped the checks after it: show type, networks, streaming providers, number of seasons and original language.

### Notes
- SemVer: MINOR. Four new settings, all off or empty by default, and three new tables. 1221 unit tests.
- To use it, add two rules to Maintainerr: README, "What stays: stars and hearts". When you switch it off again, run `keep.py undo`.

## [v1.13.4] - 2026-12-24

Seasons that were unlocked while they were still running now get their later episodes too.

### Fixed
- **Episodes announced after a season was unlocked are fetched.** The container switched on the episodes that existed at that moment, but not the season itself, so Sonarr ignored everything added later.
- **What was missed because of that is fetched once, by itself,** at the first poll after the update: only episodes that aired after the unlock and were never downloaded or deleted before. With more than 3 seasons or 20 episodes nothing is changed and you get one message instead.
- **A double episode is no longer cancelled because one half is not wanted** while a new show is set up. A download goes only if all its episodes are unwanted.
- **Moving a download up never moves it down.** An urgent job (Force) could be set back to High, jobs beyond the first 200 in the queue were not seen, and a paused job was resumed.
- **One failing step no longer ends the whole poll.** The last log line names what failed.
- Rows of removed shows are also deleted from the list of moved-up episodes.

### Notes
- SemVer: PATCH. No new settings, no new tables. 935 unit tests.

## [v1.13.3] - 2026-12-24

Trakt moves its sign-in to a new address and closes the old one on 1 February 2027. **Update before that day,** or the container loses its connection to Trakt. Nothing else changes.

### Fixed
- **The Trakt sign-in uses `https://auth.trakt.tv`:** connecting on the settings page, connecting on the command line, and the renewal every few days.
- **A renewal can no longer lose the sign-in.** Trakt's renewal tokens work once, so now only one process renews at a time, only when the database can be written, and stopping the container waits (up to 25 seconds) until the new sign-in is stored.
- **After a failed renewal the alert says what Trakt answered** and whether you have to do something. It is sent once and repeated after three days, not every night.
- **Test connections and `validate` never renew the sign-in.** They could before, and used up a renewal.

### Changed
- The Trakt client secret is optional: newer Trakt apps have none.
- The help texts name the place where Trakt keeps its apps now, https://developer.trakt.tv/apps.
- The settings page asks you to reconnect as soon as Trakt stops renewing the sign-in, and says: "Cascade Media uses Trakt but is not endorsed or certified by Trakt".
- Unraid template: `--stop-timeout=30`, the same time to stop as in `docker-compose.yml`. A container that was already added keeps its old value; add it under *Extra Parameters*.

### Upgrade notes
- Press **Reconnect** on the Trakt discovery page once after the update. It proves that the new address works for you.
- From 1 February 2027 on, don't go back to a version before this one.

### Notes
- SemVer: PATCH. No new settings, no new tables. 802 unit tests.

## [v1.13.2] - 2026-12-24

A safer base for the releases that follow: the container now says when a part of it silently stops, and the documents agree with the code again. No setting changes, and nothing works differently on your side.

### Added
- **Alerts for silent stops**, through the mail and webhook channels you already use:
  - no discovery run finished successfully for 26 hours;
  - three good runs in a row requested no title;
  - Sonarr, Radarr, Jellyfin, SABnzbd or Seerr has not answered for 3 hours, or refuses the API key (and a second message when it works again);
  - the playback check hung twice within a day, or is switched off;
  - the database can't be opened, read or written.

  All but the last are remembered across restarts: one message, a reminder after three days, at most six a day. The first start after the update sends nothing.
- **`ops.py`, tools for the data folder:** `backup`, `verify`, `report`, `set`, `restart`, `rehearsal` and `restore`. Backups are safe while the container runs, and neither the screen nor the list inside a backup shows a password or key. See the README's [Back Up, Check and Restore](./README.md#back-up-check-and-restore).
- **`--dry-run`** for `media_automation.py`, `trakt_discovery.py` and `favorites.py`. It also wins over a `DRY_RUN` value saved in the web GUI, which `docker exec -e DRY_RUN=true` never did.
- **`discover` has exit codes:** 0 normal, 1 missing setting or unexpected error, 3 database read-only, 4 no watched history readable. Each scheduled run is recorded (new table `job_runs`: time, result, number of requests, no titles).
- **Shared modules** for the coming releases: `version.py`, `settings.py` (settings read live, no restart needed), `db.py` (new tables `app_state` and `job_runs`) and `alerts.py`.
- **`tests/test_docs_sync.py`** fails when a setting, a default, a table or a changelog link is missing in one of the documents.

### Fixed
- **A failed request to Seerr no longer blocks a title for a year.** It was stored as "already there" and only looked at again after `TRAKT_SEERR_RECHECK_DAYS`. Now nothing is stored, and the title gets its chance the next night.
- **Dry runs of discovery no longer write to the list of discovered titles.** Skipped titles were recorded even with `DRY_RUN=true`.
- **Dry runs leave nothing behind that changes a later real run.** `reprocess` cleared the show's rows, so the next poll searched for its seasons again; a simulated boost made the real one skip the season; rows of removed shows were deleted. `auth`, `reauth` and `reset` refuse `--dry-run`.
- **Discovery stops right away when no watched history can be read,** instead of asking Trakt's lists and the AI first.
- **SABnzbd priorities count as set only if SABnzbd confirms it.** Any answer used to count as success.
- **The AI prompt names the right rating limit** (`AI_MIN_RATING`; it said `TRAKT_MIN_RATING`).
- **`NEW_SERIES_LOOKBACK_HOURS` defaults to 48 everywhere.** The code and the settings page said 24, the documents 48.
- **Alert settings changed in the web GUI also reach favorites alerts** without a restart.

### Changed
- **Memory limit 768 MB** (was 256 MB) in `docker-compose.yml`. A poll, a webhook and a discovery run can be busy at the same time, and the old limit was too tight for that. If memory still runs out, a child run is stopped, not the scheduler.
- **The playback loop runs in steps**, each with its own error boundary and, except for the playback check itself, a time limit. The log says which step hung.
- **The image copies every Python file in the root**, so a new module can't be forgotten in the `Dockerfile`.
- **Unraid template:** the 21 missing settings were added (AI discovery, mail server, timeouts, webhook limits, web GUI port and others). The Trakt client ID is masked like the other keys.
- **`TRAKT_MAX_SHOW_REQUESTS` and `TRAKT_MAX_MOVIE_REQUESTS` are `0` in `.env.example` and the template**, like the default in the code. With the standard maximum of 10 that gives the same 5 + 5 as before.

### Documentation
- README, SYSTEM_DOCUMENTATION, `.env.example`, the settings page's help texts and the Unraid template were compared with the code line by line. The most useful corrections:
  - The network names are `HBO Max` and `Prime Video`. A filter that still says `Max` or `Amazon Prime Video` matches nothing.
  - The recovery command for a read-only database could not work any more since v1.11.0. The new one runs on the host.
  - `SABNZBD_URL` is optional; alerts are sent for more than the Trakt sign-in; up to three webhooks run side by side.
- Release dates of v1.1.0, v1.4.0, v1.7.0, v1.8.0, v1.8.1, v1.11.0 and v1.13.1 corrected to the day of the release.

### Upgrade notes
- `docker-compose.yml` changed (memory limit), so `./update.sh` stops and shows the difference; run it again with `--yes`.
- If `TMDB_DISALLOWED_NETWORKS` or `TMDB_ALLOWED_NETWORKS` contains `Max` or `Amazon Prime Video`, change it to `HBO Max` or `Prime Video`.
- Going back to v1.13.1 needs no change to the database; it ignores the two new tables.

### Notes
- SemVer: PATCH. No new settings. 725 unit tests.

## [v1.13.1] - 2026-12-24

### Fixed
- **Discovery knew only part of your Trakt history.** In mid-2026 Trakt began sending long lists in pages of 100, and the container read only the first page. The "already watched" check, the AI prompt and the taste profile saw at most 100 movies and 100 shows, so titles watched longer ago could be requested again. Every page is now read for watch history, ratings and the watchlist. If any page fails, that media type is skipped for the run, exactly as when the whole fetch failed before.

### Changed
- **`docker-compose.yml` only (no new image):** the `net.unraid.docker.managed` label is now `composeman` instead of `true`, the value Unraid's Compose Manager plugin uses for its own stacks. Part of getting the container's icon and WebUI link to show on Unraid's Docker tab.

### Notes
- SemVer: PATCH. No configuration changes. 418 unit tests.
- With `AI_PROFILE` on, the taste profile keeps filling in for a few weeks after updating: it looks up at most 40 newly visible titles on TMDB per run.

## [v1.13.0] - 2026-12-21

### Added
- **Settings web GUI** (new `webui/` package, off by default). Set `WEBUI_PASSWORD` in `.env`, recreate the container, and open `http://<server>:9292` (any username, that password). See the README's [Web GUI](./README.md#web-gui) section.
  - **Every setting in `.env.example` is editable**, grouped into nine sections with search, validation before anything is written, and suggestion chips for list settings (Trakt lists, genres, content ratings, networks, providers).
  - **GUI values take precedence over `.env`.** They are stored in `gui_settings.json` in the data folder; `.env` itself is never modified. Each setting shows where its value comes from (default / `.env` / set in the GUI) and can be reverted to its `.env` value.
  - **Most changes apply on the next poll or discovery run.** Settings the long-running scheduler reads are marked "Needs restart", and a **Restart scheduler** button applies them in about five seconds from inside the container (no `docker compose`).
  - **Trakt connection panel** on the Trakt discovery page: shows whether Trakt is not set up, not connected, expired, rejected or connected, and runs the device-code sign-in in the browser (replaces `docker exec ... trakt_discovery.py auth`). Works straight after saving the client ID and secret, with no restart. Cancelling a reconnect leaves the existing sign-in intact.
  - **Test connections** runs the existing `validate` checks against the saved settings.
  - API keys and passwords are write-only: the page shows whether one is set, never its value.
- **`WEBUI_PASSWORD`** (unset = GUI off) and **`WEBUI_PORT`** (default `9292`). Both live only in `.env` / the Unraid template; the GUI cannot change them.
- **Unraid:** `logo.png`, and a `net.unraid.docker.webui` label so the Docker tab's icon menu gets a WebUI entry. The Unraid template gains a Web GUI port and password.

### Changed
- **Unraid icon now points at `logo.png`** instead of `logo.svg` (compose label and template). Unraid caches container icons as `.png` and cannot display an SVG, which is why no icon appeared before. If a blank icon sticks after updating, delete the cached copies (command in the README).
- `docker-compose.yml` publishes port `9292` alongside `9191`.
- README: the environment-variable table gained the 15 variables it was missing (`AI_PROFILE*`, `ALERT_*`, `SMTP_*`, `SABNZBD_QUEUE_WAIT_SECONDS`, `SCRIPT_TIMEOUT_MINUTES`, `TRAKT_SCRIPT_TIMEOUT`).

### Security
- The GUI never runs without a password. State-changing requests require a custom header and a same-origin `Origin` (CSRF), failed logins are delayed and logged, and the page is served with `Content-Security-Policy: default-src 'self'`. It speaks plain HTTP like the webhook listener — keep it on your LAN or behind a reverse proxy.
- `gui_settings.json` is written owner+group only (it can hold API keys). `WEBUI_PASSWORD`, the ports, `DATA_DIR` and `DB_PATH` can never be overridden from it.

### Upgrade notes
- `docker-compose.yml` changed (new port and labels), so `./update.sh` will stop and show the diff; re-run it with `--yes`.
- Nothing changes until you set `WEBUI_PASSWORD`. Existing `.env` files keep working as they are.
- Port `9292` must be free on the host, or set `WEBUI_PORT` to another port.

### Notes
- SemVer: MINOR (new feature, new optional variables, no breaking change). 405 unit tests.
- **Maintainer rule introduced with this release:** `.env.example` and `webui/schema.py` change in the same pull request. `tests/test_webui.py` fails CI when their variable names drift in either direction.

## [v1.12.1] - 2026-12-20

### Changed
- **Python libraries updated** (patch-level, no behaviour change): `requests` 2.34.0 → 2.34.2, `urllib3` 2.8.0 → 2.8.1, `idna` 3.20 → 3.22, `charset-normalizer` 3.5.2 → 3.5.3, `certifi` 2026.10.23 → 2026.11.20 (refreshed CA bundle), `tzdata` 2026.2 → 2026.6 (current time-zone rules). Still hash-pinned; every hash was checked against PyPI.
- **CI only:** GitHub Actions updated and still pinned to commit SHAs (`actions/checkout` v7.0.1, `actions/setup-python` v7.1.0, `docker/login-action` v4.8.0, `docker/metadata-action` v6.2.0, `docker/build-push-action` v7.4.0). No effect on the image.

### Notes
- SemVer: PATCH. No configuration changes. 377 unit tests.

## [v1.12.0] - 2026-12-20

### Added
- **Favorites job: heart a title in Jellyfin to protect it, and to upgrade a movie** (new `favorites.py`, off by default). A Jellyfin favorite is a per-user flag that Radarr, Sonarr and cleanup tools cannot see; this job turns it into something they can.
  - **Movie on your "from" quality profile** (`FAVORITES_FROM_PROFILE`): moved to the "to" profile (`FAVORITES_TO_PROFILE`), tagged `FAVORITES_TAG` (default `favorites`, created if missing), set monitored, and searched once. When Radarr grabs the release — right away or weeks later through its own RSS sync — the download is raised to `FAVORITES_SAB_PRIORITY` (default `high`) in SABnzbd so it starts ahead of the rest of the queue.
  - **Movie on any other profile** (including one already on the "to" profile): tagged only.
  - **Show, or any hearted season or episode of it**: the whole series is tagged in Sonarr. TV quality is never changed and nothing is searched or downloaded (`FAVORITES_TAG_SERIES=false` turns this off).
  - **Never downgrades and never undoes:** removing a heart does nothing, and a title is handled once (new `favorite_items` table), so moving a movie back by hand is respected.
  - **Near-instant, at almost no cost:** hearts are checked on the existing in-process playback loop (`FAVORITES_CHECK_INTERVAL_SECONDS`, default 45). An idle pass is one small Jellyfin request per tracked user; Radarr and Sonarr are contacted only for a favorite that has never been handled. Titles not in Radarr/Sonarr are skipped, logged once, and re-checked every 15 minutes.
  - **Safe to switch on:** `FAVORITES_ENABLED=false` by default, and `FAVORITES_DRY_RUN=true` by default — with the job enabled it first only logs `[DRY RUN] Would upgrade …` / `Would tag …`, changes nothing in Radarr/Sonarr/SABnzbd and writes nothing to the database. The global `DRY_RUN=true` also forces a dry run.
  - Profiles and the tag are resolved **by name** (case- and spacing-insensitive), never by id. A profile name that doesn't exist changes nothing and sends one alert through the existing webhook/email channels; so does a Radarr/Sonarr write failure (at most one alert per day per kind).
  - Tracked users: `FAVORITES_JELLYFIN_USER_IDS`, falling back to `JELLYFIN_USER_IDS`.
  - New commands: `python favorites.py run` (one pass now) and `python favorites.py status` (what has been processed).
- **`validate` checks the favorites settings** when the job is enabled: both profile names resolve in Radarr, the tag name is valid (and whether it exists yet), every tracked user exists in Jellyfin, the SABnzbd priority is a known value, and whether the job is in dry-run or live mode. Read-only — it does not create the tag.
- New settings (all optional): `FAVORITES_ENABLED`, `FAVORITES_DRY_RUN`, `FAVORITES_FROM_PROFILE`, `FAVORITES_TO_PROFILE`, `FAVORITES_TAG`, `FAVORITES_TAG_SERIES`, `FAVORITES_SAB_PRIORITY`, `FAVORITES_CHECK_INTERVAL_SECONDS`, `FAVORITES_JELLYFIN_USER_IDS` — in `.env.example`, the README table and the Unraid template.

### Fixed
- **`update.sh` no longer stops inside a pager.** Listing the incoming commits opened `less` in an interactive terminal and waited for `q`; it now prints them and carries on.

### Notes
- SemVer: MINOR (new optional feature, new settings). 377 unit tests.
- **Upgrading changes nothing until you opt in.** With no `FAVORITES_*` variables set the job is off. Because `update.sh` itself changed, the next `./update.sh` stops and asks for `--yes` once.
- There is no built-in download budget: a Remux is typically 50–80 GB, so cap usage in your download client if you need to.
- If you use a cleanup tool that excludes by *arr tag (e.g. Jellysweep's `exclude_tags`), add `FAVORITES_TAG` to its movie **and** TV exclusion lists — this job writes the tag, it does not configure the cleanup tool.

## [v1.11.1] - 2026-12-20

### Fixed
- **Jellyfin 12: every Jellyfin request returned 401.** Jellyfin 12 disables the legacy `X-Emby-Token` header (and `?api_key=`) by default, so with a valid key the watch-progress unlock, the playback unlock, the in-progress priority boost, the taste profile's Jellyfin signals and the `validate` Jellyfin probe all failed with `401 Unauthorized`. Every Jellyfin call now sends `Authorization: MediaBrowser Token="<key>"` (new `security_utils.jellyfin_auth_headers`). No configuration change: the same `JELLYFIN_API_KEY` keeps working.

### Notes
- SemVer: PATCH. 331 unit tests.

## [v1.11.0] - 2026-12-19

Security and correctness release from a full-repo security review plus a review of v1.10.0: 41 security findings and 15 taste-profile findings, each confirmed by two independent verifiers. **One breaking change:** Sonarr webhooks now need a shared secret.

### ⚠️ Breaking
- **`WEBHOOK_SECRET` is required for webhooks.** Set it in the container env and put the same value in Sonarr → Settings → Connect → Webhook → **Password** (any username), or append `?token=<secret>` to the webhook URL. Until it is set every webhook gets a 403 and a startup error explains why; new series are still picked up by the regular poll (`RUN_INTERVAL_MINUTES`), just later.

### Security
- **Webhook server** (`scheduler.py`): authentication checked before the body is read; `Content-Type: application/json` required, which blocks cross-site `text/plain` form posts from a browser on your LAN; `series.id` validated; duplicate ids deduplicated and the queue bounded (`MAX_PENDING_WEBHOOKS`, 503 when full); request line + headers capped at 32 KiB (431 beyond), concurrent connections capped (`MAX_WEBHOOK_CONNECTIONS`) with a whole-connection deadline, so slow-loris or header-heavy floods can't exhaust the 256 MB container; every logged field escaped and truncated (no forged log lines or terminal escapes).
- **Secrets never reach logs or alerts:** URL userinfo (`user:pass@`) and `api_key` / `apikey` / `token` query values are redacted in every logged URL and in every exception the HTTP helpers re-raise, including the AI-failure webhook/email alert (previously the TMDB key). `urllib3` stays at WARNING even with `LOG_LEVEL=DEBUG`, and the full Gemini prompt is no longer logged (it is in `ai_prompt_last.txt`).
- **Alert email TLS verifies the server certificate** (STARTTLS and implicit TLS). Before this, `SMTP_PASS` would be sent to anyone able to intercept the connection.
- **API keys aren't forwarded on redirects:** requests to Sonarr, Radarr, Seerr, Jellyfin and TMDB follow a redirect only to the same host (http→https allowed); anything else is refused instead of re-sending `X-Api-Key` / `X-Emby-Token`.
- **Files are no longer world-readable:** `umask 007` in every entrypoint, the DB and its WAL tightened to `0660` (it holds the Trakt refresh token), and AI artifacts written `0640` without following symlinks. The README's permission fix now says `chmod 660`.
- **Auto-import safeguards** (`AUTO_IMPORT_BLOCKED`, still on by default): never forces a file Sonarr/Radarr rejected (Sample, Not an upgrade, …); skips sample files; skips a download whose files map to the same movie or episode; handles each downloadId once per run (a season pack used to fire one whole-pack import per episode); URL-encodes the downloadId; triggers only on the *arr's own "matched to series/movie by ID" message, not on the release name, which the uploader controls.
- **Seerr:** PENDING and DECLINED requests no longer decide which seasons get monitored and searched.
- **AI prompt injection:** titles, names and keywords from third parties are flattened to a single bounded line, and the data sections are labelled reference data, not instructions. The reply is deduplicated and capped at the requested counts, out-of-range or `Infinity` years and oversized numbers no longer break parsing, and punctuation-only or very short titles no longer prefix-match arbitrary Trakt results. Only the library and history of the media types you have enabled are sent.
- **Retry-After** values from upstream services are clamped to 0–120 s, so a negative or huge value can no longer crash discovery or stall the playback loop.
- **Playback loop watchdog:** a hung upstream request no longer stalls E01 unlocks forever. A stalled loop is replaced, and `GET /` (the HEALTHCHECK) returns 503 while it is stalled.
- **Container and supply chain:** `/app` is root-owned and byte-compiled at build time; compose and the Unraid template run read-only with `/tmp` as tmpfs, `cap_drop: ALL` and `no-new-privileges`; dependencies are hash-pinned in a new `requirements.txt` (including requests' transitive deps); GitHub Actions are pinned to commit SHAs with workflow-level `contents: read`; Dependabot covers actions, the base-image digest and pip; `update.sh` fast-forwards only and refuses unreviewed upstream changes to `docker-compose.yml` / `update.sh` (re-run with `--yes`).
- **Unraid template:** masked fields for `WEBHOOK_SECRET`, `GEMINI_API_KEY`, `RADARR_API_KEY`, `SMTP_USER` / `SMTP_PASS` and `ALERT_EMAIL_*`.

### Changed (fail closed)
- **Rating/vote floors** now reject titles with a missing or 0 rating or vote count whenever the floor is above 0. Set `AI_MIN_RATING=0` / `AI_MIN_VOTES=0` to let brand-new AI picks through.
- **A content-rating allow-list** (`FILTER_CONTENT_RATINGS`) rejects titles with no certification. A block-list on its own still lets them through.
- **TMDB unavailable:** when TMDB filters are configured but TMDB can't be reached, the title is deferred to the next cycle instead of being requested unfiltered. Nothing is recorded, so it is re-evaluated next time.
- **DRY_RUN** now writes no state and deletes nothing. Previously a dry run marked series done and seasons unlocked, and cancelled queue items for real, so the real run never set those series up. Auto-import in DRY_RUN now does the read-only lookup and logs exactly which files it would import.

### Fixed
- **Taste profile:** one stale TMDB id (404) no longer disables the profile permanently; it is negative-cached, other failures count toward the 40-lookup cap, and three in a row stop the top-up. "Never watched" genres are judged on undecayed counts and only once there are at least 30 titles. Rewatches are deduplicated across Trakt and Jellyfin, a person counts once per title, TV combo genres count toward both halves of the lift baseline, and favorites and binges are ranked by recency. A ratings or baseline failure no longer drops the whole profile. `AI_PROFILE_HALF_LIFE_DAYS` below 1 falls back to 90. `ai_taste_profile.txt` is overwritten when there is no profile. TMDB trending is fetched once per cycle. Jellyfin signals are paged and limited to played items, so a big library can't run the container out of memory.
- **Playback check** no longer aborts on an episode with no episode number (specials).
- **Series matching:** shows with the same base title ("X" and "X (2003)") are resolved by TVDB id, so the wrong series is no longer unlocked.
- **README:** the version-pin example uses the tags CI actually publishes (`:1.2.0`, not `:v1.2.0`). The docs now spell out exactly what AI discovery sends to Google and the data-use terms of free-tier Gemini keys.

### Notes
- SemVer: MINOR, with one documented breaking configuration requirement (`WEBHOOK_SECRET`). Polling keeps working without it.
- New env: `WEBHOOK_SECRET`, `MAX_WEBHOOK_CONNECTIONS` (8), `MAX_PENDING_WEBHOOKS` (50).
- `validate` now reports whether the webhook secret is set and flags plain-`http://` service URLs to hosts outside the LAN.

## [v1.10.0] - 2026-07-14

Statistical taste profile for AI discovery: a locally computed, recency-weighted distillation of watch behavior added to the Gemini prompt alongside (not replacing) the raw history — the combination outperforms either alone per LLM-recommender research. Off by default (`AI_PROFILE=true` to enable).

### Added
- **`taste_profile.py`** (new module) — pure-stdlib statistics over three local sources:
  - **Trakt watched history**: recency-decayed genre shares (`w = 0.5^(days/half_life)`, default 90-day half-life) **plus genre lift** — how much you over-index on a genre vs. the TMDB-trending population (`crime 1.7× vs trending`), so the prompt highlights what's *distinctive*, not just frequent — release-era preference, movie rewatches.
  - **TMDB keywords + credits**, cached incrementally in a new `ai_title_metadata` table (≤40 lookups/cycle; profile matures over ~1 week, steady state ~0 calls): recurring themes, repeatedly watched actors/creators, weighted-median runtimes.
  - **Jellyfin play state for ONE selected user** (`AI_PROFILE_JELLYFIN_USER`, display name or GUID): binged series (≥90% watched within 7 days — strong likes), show-level favorites, rewatch counts. Per-person by design: blending five household accounts would smear the signals into noise. **Deliberately no "abandoned → avoid similar" signal**: a half-watched, idle series is backlog, not a dislike, for a household that starts many shows and returns later — inferring dislike from it steered the model *away* from its own core taste. Genuine dislikes come only from explicit Trakt ratings (≤5).
  - **Trakt personal ratings** (only if ≥10 exist): 9-10 titles as loves, ≤5 as explicit dislikes.
- The rendered block is persisted to `ai_taste_profile.txt` next to the database — read it to see exactly what is sent to Gemini. All raw play data stays local; only the distilled text leaves the box.
- With a profile present, the raw history section trims to ≤25 rows per type (the profile carries the long-tail signal).
- New env: `AI_PROFILE` (default false), `AI_PROFILE_JELLYFIN_USER`, `AI_PROFILE_HALF_LIFE_DAYS` (90). Documented in `.env.example`.

### Fixed (during verification + code review)
- Rewatch ranking crashed on titles without a year (`int < None` tuple comparison).
- Trakt's hyphenated genre slugs (`science-fiction`) never matched the majors list, wrongly declaring sci-fi "never watched" for a household that binged *Dark Matter*.
- A Jellyfin movie with a null `Name` could inject `None` into the favorites/rewatch lists and silently disable the whole profile via a `join` crash — now skipped.
- Show-level favorites were never captured (only episode-level `IsFavorite` was read); the Series items are now queried so favoriting a show registers.

### Notes
- SemVer: MINOR — inert unless `AI_PROFILE=true`; profile failure of any kind degrades to the profile-less prompt with a warning.
- Verified via isolated DRY_RUN: profile computed from 200 titles + the user's Jellyfin state; genre lift renders (`crime 1.7× vs trending`); no negative-backlog line; all suggestion slots filled.
- 243 unit tests pass (34 new across both PRs).

## [v1.9.0] - 2026-07-14

AI discovery efficiency: the model now knows what you actually own, and every prompt is auditable. Fixes the ~21% of AI suggestion slots that were being wasted re-suggesting owned/watched titles (measured over the source's first month live).

### Added
- **Authoritative AI exclusion list.** `collect_ai_exclusions()` merges three sources, deduped by normalized title + type: the full **Sonarr/Radarr catalogs** (ground truth for owned/monitored — new `fetch_library_titles()`), the full **Trakt watched history** (reusing the same per-cycle fetch as the taste-profile summary, cached in `_ai_cache`), and the legacy reactive list from `trakt_discovered` (the only source that remembers titles since deleted from the arrs). Previously the prompt's "DO NOT suggest" block came only from the reactive list — a title had to be surfaced and skipped once before the AI learned it was owned, and its `LIMIT 300` had begun truncating (426 eligible). Any source failing degrades the list with a warning instead of failing the AI cycle.
- **AI prompt/response artifacts.** The exact prompt sent to Gemini and its verbatim reply are written to `ai_prompt_last.txt` / `ai_response_last.txt` next to the database, overwritten each cycle — so audits can read exactly what the model was given instead of reconstructing it from discovery records. Write failures are non-fatal.

### Changed
- `fetch_ai_exclusions()` is now a fallback input to the merged list; its cap raised 300 → 1000.
- Exclusion entries include the year when known (`Title (2024, movie)`) to disambiguate remakes — unless the title already embeds a year (Sonarr disambiguation like `Foundation (2021)`), which is no longer double-printed.
- Sonarr/Radarr env vars (already present for `validate`) are now also used by discovery for the exclusion catalog.

### Notes
- SemVer: MINOR — backward-compatible; no new env vars required.
- Verified via isolated DRY_RUN: exclusion list 975 titles ("library ok"), prompt contains known-owned spot-checks, all 4 suggestion slots filled with fresh titles, zero owned/watched re-suggestions.
- 209 unit tests pass (11 new).

## [v1.8.1] - 2026-06-23

Cascade unlock correctness fixes (caught in production logs) plus validator/docs/deploy finishing touches.

### Fixed
- **Watching a single preview episode no longer unlocks the *next* season.** `check_watch_progress` computed a season's watched % using the number of episodes Jellyfin could see — i.e. only the **downloaded** ones. For a preview-only season that's just the E01 preview, so watching it read as `1/1 = 100%` and tripped the 75% next-season unlock. (Live example: *For All Mankind* S04's preview was watched and S05 was wrongly unlocked + grabbed.) The denominator is now the count of **aired** episodes for that season from Sonarr (`airDateUtc <= now`), so the same watch reads as `1/10 = 10%` and the next season stays locked. If Sonarr's episode list is unavailable, unlocks are skipped for that series this cycle rather than falling back to the buggy count.
- **Watching a preview E01 now unlocks the *rest of that season* via watch history, not just live playback.** The documented "play a preview E01 → unlock that whole season" behavior previously only fired from the active-playback path (a currently-playing session). If the play had already finished (or wasn't caught live), the season's remaining episodes never downloaded. The watch-progress path now also unlocks a still-locked season when its E01 is marked watched.

### Added
- **Radarr in the `validate` command** — `validate` now probes Radarr (`/api/v3/system/status`) alongside the other services. Optional: skipped when `RADARR_URL`/`RADARR_API_KEY` are blank.
- **`update.sh`** deploy helper (repo root) — `git pull` + `docker compose pull` + `up -d --force-recreate` + image prune in one command, so on-disk files (`.env.example`, README, docs) stay in sync with the image. `docker compose pull` alone only updates the image.
- **README** now documents `validate`, the in-progress weekly boost (`INPROGRESS_BOOST_WINDOW_DAYS`), matched-by-ID auto-import (`RADARR_*`, `AUTO_IMPORT_BLOCKED`), `test-alert --verify`, and an "Update to Latest Version" section.

### Changed (internal)
- The three season-unlock sites (next-season, current-season, active-playback) now share one `unlock_and_download_season()` helper — identical monitor → SeasonSearch → mark-unlocked → boost behavior, including the interruptible shutdown wait.

### Notes
- SemVer: PATCH — primarily bug fixes; the Radarr probe / `update.sh` / README additions are small and backward-compatible.
- 198 unit tests pass (15 new).

## [v1.8.0] - 2026-06-17

Tier 2 backlog: operational auto-recovery and alert verification.

### Added
- **"Matched by ID" auto-import (Sonarr + Radarr).** Completed downloads whose release name doesn't self-parse to a library title (e.g. `Battlestar.Galactica.2005.S02E01`, or movies like `Batman: The Long Halloween (2021)`) get stuck as `importBlocked`/`importPending` — *"matched … by ID. Automatic import is not possible / Manual Import required."* The scheduler now detects these (state is import-blocked **and** the message matches the by-ID signature) and resolves them via `GET /manualimport?downloadId=…` → `POST /command {"name":"ManualImport","importMode":"auto"}`, so they no longer require a manual Activity→Queue import. A **new Radarr client** brings the same fix to movies. Conservative by design: it ignores unparseable season packs ("No files are eligible for import") and Custom-Format rejections. New env: `RADARR_URL`, `RADARR_API_KEY`, and `AUTO_IMPORT_BLOCKED` (default on; each side gated on its own API key). DRY_RUN logs what it would import and fires nothing.
- **`test-alert --verify`.** The alert test command now reports per-channel delivery status (webhook HTTP status; email = accepted-by-server) with a ✓/✗ summary and a non-zero exit if any configured channel fails to send — so you can confirm the Discord/Slack/email path actually works, not just that it was attempted. The plain `test-alert` behavior is unchanged, and the production alert call-sites (token-failure / persistence / readonly) are untouched.

### Changed
- **`.env.example`** documents the new vars (`RADARR_*`, `AUTO_IMPORT_BLOCKED`, and the Tier 1 `INPROGRESS_BOOST_WINDOW_DAYS`).

### Notes
- SemVer: MINOR — backward-compatible features; auto-import is inert unless the relevant API key is set, and `--verify` is opt-in.
- 183 unit tests pass (35 new across the two features).

## [v1.7.0] - 2026-06-17

Tier 1 backlog: a daily-UX boost and a setup-safety command.

### Added
- **In-progress weekly priority boost.** When a new episode of a season you're actively watching lands in SABnzbd behind movies/other grabs, it's now bumped to **High** so it isn't stuck behind the queue for ~half a day. A new per-episode ledger (`episode_boosts`) tracks what's already been boosted, and the trigger is gated on a recency window — a tracked Jellyfin user must have played an episode of that season within `INPROGRESS_BOOST_WINDOW_DAYS` (new env, **default 7**, tuned for weekly-cadence shows; `<= 0` disables it). This complements the existing season-unlock boosts, which only fired on watch-progress/playback unlocks and never on routine weekly episodes of an already-unlocked season.
- **`validate` command** (`trakt_discovery.py validate`) — one read-only probe of every integration (Trakt, TMDB, Seerr, Sonarr, Jellyfin, SABnzbd, alert channels) that prints a ✓/✗ per service so a misconfigured `.env` is caught immediately instead of surfacing as silent zero-request cycles. Resolves each `JELLYFIN_USER_IDS` entry and flags display-names that should be UUIDs. Exits non-zero if a required service (Trakt/Sonarr/Jellyfin) fails; secrets are redacted from all output. Optional `--send` also fires a test alert through each channel.

### Notes
- SemVer: MINOR — two backward-compatible features; the boost is inert unless a show is actively in-progress within the window, and `validate` is a new opt-in command.
- 148 unit tests pass (35 new across the two features).

## [v1.6.1] - 2026-06-16

### Fixed
- **Docker image build unbroken.** `build-and-push` had been failing on every merge since v1.5.2 — a trailing `# python:3.11-slim` comment on the `FROM` line triggered `FROM requires either one or three arguments`. It slipped past PR checks because the image build only runs on merge to `main`, not on PRs. Consequence: GHCR `:latest` was stuck at v1.5.1, so the v1.5.2 and v1.6.0 code never actually deployed. The comment is moved to its own line above `FROM`; the digest pin is retained. First buildable release since v1.5.1.

## [v1.6.0] - 2026-06-15

### Changed
- **Concurrent webhook processing (de-serialized).** The redundant `webhook_lock` is removed. It was held across the entire webhook subprocess (which sleeps 15+10+20+30s), so a Trakt bulk-add of ~10 shows serialized into ~12 minutes. The atomic `claim_series_for_processing` (`INSERT … ON CONFLICT`, added in v1.5.0) already prevents same-series double-processing across subprocesses — which the in-memory lock never could — so the lock was pure overhead. Webhooks now run concurrently via `webhook_executor` (max_workers=3). The poll/playback/trakt locks are untouched.
- **In-process playback check.** The 45-second playback check no longer spawns a `media_automation.py playback` subprocess (~1900 cold starts/day); it runs inside the scheduler's playback thread. Done safely: parameter injection to avoid a circular import (`check_active_playback(conn, session=None, stop_event=None)`), interruptible `stop_event.wait()` for every playback-path sleep, a thread-confined `conn` + `requests.Session()`, an error boundary so a playback failure can't crash the scheduler, and a back-compatible `playback` CLI.

### Notes
- After deploy, the first 45s cycle should run playback in-process (no `Running: …playback` log lines) and still shut down gracefully in under ~2s.

## [v1.5.2] - 2026-06-15

### Security
- **TMDB API key redacted from logs.** `tmdb_get` sends the key as an `?api_key=` query param, so on any request failure the `requests` exception string carried the key into `docker logs` (same class as the SABnzbd fix in v1.5.0). A `_redact_secrets()` helper now masks `api_key=…` in the URL/exception across all logging branches. The v3 query-param flow is kept (switching to a Bearer token would require a v4 token).

### Changed
- **Base image pinned to its digest** (`python:3.11-slim@sha256:…`) for reproducible builds.

### Fixed
- **Silent TVDB-ID collisions** in `check_watch_progress`/`check_active_playback` now log a warning naming both series and keep the first, instead of silently last-write-wins.
- **`parse_env_list`** only treats `" #"` (space-then-hash) as an inline comment, so a legitimate token containing `#` survives while `value  # comment` still strips.

## [v1.5.1] - 2026-06-14

### Fixed
- **Concurrency-safe `processed_series.status` migration.** On first start of the v1.5 image against an existing DB, the poll and playback subprocesses both ran `PRAGMA table_info` then `ALTER TABLE … ADD COLUMN status` at the same instant, so the loser logged `duplicate column name: status`. It self-healed but logged an alarming error on every fresh-DB upgrade. The migration is now `_ensure_status_column`, which swallows the benign duplicate-column collision (re-raising any other `OperationalError`); legacy rows are still backfilled to `'done'`.

## [v1.5.0] - 2026-06-14

Deep-review reliability & security hardening — items 1–5 from the codebase audit. **94 unit tests pass.**

### Security
- **Secret redaction.** The SABnzbd API key (passed as a URL query param) and the alert-webhook token no longer reach logs on connection errors.

### Fixed
- **Atomic + durable series claim** *(core reliability)*. A cross-process `INSERT … ON CONFLICT` claim plus a `status` column (`in_progress` → `done`) with stale-claim recovery. A crashed or failed monitoring setup is now retried instead of permanently flagging a show whose monitoring never applied — the bug that caused full-library downloads. An idempotent `ALTER TABLE` migration runs on first start.
- **API/DB error contracts.** `None`-response guards at every Sonarr call site, a mass-delete plausibility guard in stale-DB cleanup, a media-side readonly-DB probe (skips cleanly and logs a chown hint), and HTTP-date `Retry-After` handling.
- **Scheduler/webhook hardening.** `ThreadingHTTPServer`, a request socket timeout, 400/413 body handling (Content-Length parse moved inside the try, 1 MiB cap), and SIGTERM forwarded to the child subprocess for clean shutdown.

### Changed
- **Container renamed `media-automation` → `cascade-media`**, with a port-aware healthcheck (Dockerfile + compose), a `RUN_CATCHUP_ON_START=false` default, and `mem_limit`/`cpus` limits.

### Upgrade notes
- ⚠ The container rename needs a one-time **stop → rm → recreate** (a plain restart won't adopt the new name). Keep the same data-volume mapping — the SQLite DB and Trakt token live on the host volume and survive the rename. Item 2's DB migration is automatic and idempotent; no manual step.

## [v1.4.0] - 2026-06-10

### Added
- **AI prompt is now aware of your platform blocklist.** `build_ai_prompt` receives `TMDB_DISALLOWED_NETWORKS` + `TMDB_DISALLOWED_PROVIDERS` and instructs Gemini not to suggest titles exclusive to those platforms. In live testing this was the single biggest improvement: a config blocking Netflix/Apple TV/Max/HBO went from **0 requests** (every AI pick landed on a blocked platform) to a **fully-filled budget** of acclaimed, on-platform, taste-matched titles.
- `AI_TIMEOUT_SECONDS` (default **300**, was a hardcoded 60) — configurable for slower/Pro models.
- `AI_SUGGESTIONS_MULTIPLIER` (default **3**, was a hardcoded 2) — more candidates through the filters.
- `AI_MIN_RATING` / `AI_MIN_VOTES` (default to the global `TRAKT_MIN_RATING` / `TRAKT_MIN_VOTES`) — optional AI-source-only floors so brand-new trending titles, which lag on Trakt vote counts, can pass without loosening the other lists.

### Fixed
- **AI title resolution now prefers an exact match.** `resolve_ai_suggestion` previously took the first Trakt result passing a loose startswith test, so *Sugar* resolved to the higher-ranked *Sugar Apple Fairy Tale*. It now scans for an exact normalized-title match first and only falls back to the prefix rule when none exists.

### Notes
- ⚠ A grounded call asking for more candidates can take ~70s+ (Pro models longer). `AI_TIMEOUT_SECONDS=300` now needs headroom under the scheduler: set `TRAKT_SCRIPT_TIMEOUT=600` (documented in `.env.example`), otherwise the run is killed mid-cycle.
- SemVer: MINOR — new optional config + improvements; defaults preserve v1.3.0 behavior except the resolver fix (a strict improvement) and the blocklist-aware prompt (only active when you have disallowed networks/providers set).

## [v1.3.0] - 2026-06-10

### Added
- **AI-powered discovery source (`"ai"`) for `trakt_discovery.py`.** Add `ai` to `TRAKT_LISTS` (typically first) and set `GEMINI_API_KEY` to have Google Gemini nominate ranked show/movie candidates each cycle. The model receives a taste profile built from your Trakt watch history (titles, years, genres, play counts), Trakt + TMDB trending lists, and — with `AI_WEB_SEARCH=true` — live Google Search grounding on what's currently popular across streaming platforms. Suggestions are resolved to real Trakt/TMDB IDs via a two-pass `/search` lookup (exact-year first, then year-relaxed) and then flow through the **existing filter pipeline unchanged** — rating, votes, year, genre, content-rating, TMDB, Seerr dedup, and watch-history checks all still apply; the AI only nominates candidates.
- New env vars: `GEMINI_API_KEY`, `AI_MODEL` (default `gemini-flash-latest`, a floating alias that tracks Google's latest stable Flash model), `AI_WEB_SEARCH` (default true), `AI_HISTORY_ITEMS` (default 50).
- New `trakt_search()` helper (public `/search/{type}` endpoint) and a lenient JSON parser for grounded model output (Gemini's JSON mode is incompatible with Google Search grounding, so the output contract is prompt-enforced).
- 25 unit tests in `tests/test_ai_discovery.py` covering JSON parsing, title→ID resolution, per-cycle caching, request shape, and the failure path.

### Notes
- **Zero behavior change when unconfigured.** Without `ai` in `TRAKT_LISTS`, nothing differs from v1.2.4. With `ai` listed but no `GEMINI_API_KEY`, the source logs one warning and is skipped.
- **Fail-loud fallback:** any Gemini failure (bad key, deprecated model, quota, network) logs an error, fires one alert per cycle through the existing webhook/email channels, and discovery falls through to the remaining `TRAKT_LISTS` sources.
- One combined Gemini call per cycle covers both shows and movies (~1 call/day at default scheduling — well under typical free-tier limits; grounded calls have a separate daily free-tier cap).
- A grounded Gemini call can take 10–30 s; raise `TRAKT_SCRIPT_TIMEOUT` if your cycle already runs near the 300 s default.
- SemVer: MINOR bump — new backward-compatible functionality, no breaking changes.

## [v1.2.4] - 2026-05-25

### Reverted
- **`cancel_sonarr_auto_search` (added in v1.2.3) removed.** It hit `409 Conflict` on every real-world attempt: Sonarr refuses to `DELETE /api/v3/command/{id}` on commands in `started` status, and `MissingEpisodeSearch` transitions `queued → started` in under one second — faster than any webhook handler can react. The function's 7 unit tests are also removed. Verified the failure mode with Marvel's The Punisher (2 seasons) and Hacks (5 seasons): both leaked despite the cancel function firing, both produced `409 Conflict` warnings in the logs.

### Changed (operational)
- **REQUIRED setup:** Jellyseerr/Overseerr → Settings → Services → Sonarr → uncheck "Enable Automatic Search" on every Sonarr server. Without this, multi-season manual ("Request all seasons") submissions over-grab the entire show because Sonarr fires its own `MissingEpisodeSearch` immediately at series-add time. With it disabled, cascade-media's explicit `SeasonSearch` (target season) and `EpisodeSearch` (preview E01s) at T+17 s are the only searches that run.
- README setup checklist and SYSTEM_DOCUMENTATION.md both gain a "Required external configuration" section documenting the Jellyseerr setting and explaining why it's necessary.

### Notes
- v1.2.2's bulk-PUT and season-level-first reorder work in `apply_monitoring` is retained — those changes are correct on their own merits (faster, lighter on Sonarr's API, fewer race-window seconds even if the race itself is now closed at a different layer).
- Cost of the Jellyseerr config change: ~15 seconds extra delay between Seerr "Request" and first NZB grab (cascade-media's `SeasonSearch` fires after a 15 s settle wait). Movies via Radarr are unaffected.
- Validated 2026-05-26 00:54 UTC with Rivals (2024) on Jellyseerr v3.2.0: zero `MissingEpisodeSearch` in Sonarr's command queue for the new series, 9 grabs total (8 S1 + 1 S2E01 preview), all `releaseSource: UserInvokedSearch`.

## [v1.2.3] - 2026-05-25

> **Note (added 2026-05-25 evening, see v1.2.4):** The cancel-command approach this release introduced **does not work** in production. Sonarr returns `409 Conflict` for any `DELETE /api/v3/command/{id}` against a command in `started` status, and `MissingEpisodeSearch` transitions `queued → started` in under one second — faster than the webhook handler can react. The function is reverted in v1.2.4 and the actual fix moved to the Jellyseerr config layer.

### Fixed
- **Cascade over-grab race (real root cause).** v1.2.2 narrowed the API loop from ~4s to ~250ms believing Sonarr's auto-search-on-add re-checked episode `monitored` state during execution. It does not. `MissingEpisodeSearch` snapshots every monitored episode ID at command-queue time — which happens the same second the series is created with Sonarr's default-all-monitored — and serially grabs them regardless of subsequent monitor flips. v1.2.2 left correct episode-level state but Sonarr kept grabbing the captured IDs over the next ~90 seconds.
  - Reproduced 2026-05-25 with *Euphoria (US)*: 175 ms monitor update, every grab still on the original snapshot. S2E02–E08 and S3E02–E07 all leaked.

### Added
- **`cancel_sonarr_auto_search(series_id, title)`** queries `/api/v3/command`, finds any `MissingEpisodeSearch` or `SeriesSearch` whose `body.seriesId` matches the just-added series and whose `status` is `queued` or `started`, and `DELETE`s each. Called as the FIRST API action in `process_new_series`, before any monitoring work. The webhook arrives the same second Sonarr queues the command and Sonarr's serial search loop runs for ~60–90 seconds before reaching non-target episodes, so this DELETE consistently lands in time.
- 7 unit tests for the cancel function (correct series filter, only cancellable statuses, ignores unrelated command types, empty queue, DRY_RUN).

### Notes
- Cancelling a search command does NOT undo grabs that have already posted NZBs to SABnzbd. With the cancel running as the first API call (~200 ms into the webhook), no grabs have happened yet, so nothing is left to clean up.
- The v1.2.2 bulk-PUT + reorder work is retained — it makes the subsequent episode-monitor flips and the 15s/10s/20s/30s re-apply passes much faster, and is correct independent of the auto-search race.

## [v1.2.2] - 2026-05-25

> **Note (added 2026-05-25 evening):** This release reduced the race window but did NOT close it — Sonarr's `MissingEpisodeSearch` snapshots episode IDs at queue time and does not re-check `monitored` state during execution. v1.2.3 ships the actual fix (cancel the search command outright). v1.2.2's bulk-PUT and reorder work is retained because it's correct on its own merits.

### Fixed
- **Cascade monitoring race against Sonarr's auto-search-on-add.** New TV series with many seasons could end up with full downloads of every season instead of the intended "Season 1 full + E01 previews" cascade. The original `apply_monitoring` looped one `PUT /api/v3/episode/{id}` per episode (~80ms each), which took ~4 seconds on a 56-episode series. Sonarr's auto-search command — fired by Seerr's series-add — enumerated monitored episode IDs at ~T+0.1s and pushed NZBs to SABnzbd before that loop could complete; once an NZB is in SABnzbd, neither monitor-flag changes nor Sonarr-queue cleanup can call it back. Reproduced 2026-05-25 with "Killer Cases" (S1 + S2E01 correct, S3–S7 every episode wrong).

### Changed
- **`apply_monitoring` now uses Sonarr's bulk `PUT /api/v3/episode/monitor` endpoint**, collapsing N per-episode PUTs into at most 2 bulk calls. The series-level `PUT /api/v3/series/{id}` (season-level `monitored` flags) now runs FIRST, before any episode work, so Sonarr stops auto-searching unmonitored seasons as quickly as possible. Race window shrinks from ~4s to ~250ms.

### Added
- First test coverage for `media_automation.py`: 7 unit tests covering `determine_target_season` (all-seasons / specific-seasons / Seerr "remaining" / files-exist / fallback) and `apply_monitoring` (bulk-endpoint usage, call ordering, no-op skip). Closes the test-coverage gap flagged in STATUS.md.

### Notes
- No environment-variable changes. No deployment-procedure changes beyond `docker compose pull && up -d`.
- Existing series unaffected — fix only changes the API call shape during new-series setup. The 15s wait + 3-pass re-apply cleanup remains as defense in depth.

## [v1.2.1] - 2026-05-17

### Added
- First automated test suite: 8 stdlib `unittest` regression tests covering production incidents from 2026-05
  - Apple TV+ → Apple TV rebrand (TMDB_DISALLOWED_NETWORKS)
  - HBO listed separately from Max on TMDB
  - TMDB Watch Providers filter + shows-only carve-out
  - Watched-history safety net (PR #1, 2026-05-12)
  - Missing-tokens alert path (PR #3, 2026-05-16)
- CI `test` job in `.github/workflows/docker-build.yml`, gated on both `push` and `pull_request` events
- `build-and-push` job now `needs: test`, so failing tests block GHCR image publish

### Notes
The `:v1.2.1` image is functionally identical to `:v1.2.0` — only `tests/` and `.github/` changed, neither is `COPY`'d into the image. No production redeploy needed after upgrading from v1.2.0.

## [v1.2.0] - 2026-05-17

Major operator-facing improvements: graceful container lifecycle, runtime hardening, and disk-usage safeguards. Closes 5 of 8 actionable items in the technical-debt backlog.

### Added
- **SIGTERM / SIGINT handlers** in `scheduler.py` — `docker stop` now exits cleanly in ~1 second. Background loops use `threading.Event.wait()` instead of `time.sleep()` so they wake immediately on signal. Webhook HTTPServer is shut down explicitly; worker pool drains with `cancel_futures=True`.
- **Docker `HEALTHCHECK`** — probes the webhook GET endpoint on port 9191 every 30 seconds via stdlib `urllib.request` (no `curl` dependency). Container reports `(healthy)` in `docker compose ps`.
- **Non-root container user** — runs as UID 99 GID 100 (Unraid `nobody:users`). Numeric form, no `useradd` needed. Matches `/mnt/user/appdata` ownership so the Unraid bind mount works without any host `chown`.
- **Log rotation** in `docker-compose.yml` — `json-file` driver with `max-size: 10m` and `max-file: 5` caps logs at ~50MB total.
- **`stop_grace_period: 30s`** in `docker-compose.yml` — gives the SIGTERM handler room to drain in-flight subprocess work before Docker escalates to SIGKILL.
- **`SCRIPT_TIMEOUT_MINUTES` and `TRAKT_SCRIPT_TIMEOUT`** documented in `.env.example`. Both were already read by `scheduler.py` but undocumented.

### Removed
- Orphaned `pending_series = deque()` and `pending_lock = threading.Lock()` in `scheduler.py` — dead code from an earlier queueing design that `webhook_executor.submit()` replaced.
- Unused `TRAKT_DISCOVERY_INTERVAL_HOURS` env var — read in `trakt_discovery.py` at import but never referenced. The scheduler uses `TRAKT_DISCOVERY_TIME` for daily clock-time scheduling instead.

### Upgrade notes
- Bind-mount data directory must be writable by UID 99 GID 100. On Unraid this is automatic. On other hosts: `chown -R 99:100 /path/to/data/dir` before recreating the container.
- No environment-variable changes required.

## [v1.1.0] - 2026-05-12

First post-v1.0.0 release. Bundles all interim feature and fix work since the initial release.

### Added
- **Cross-list priority discovery** — items appearing on both a source list (e.g. `recommended`) and a target list (`trending`) are processed first, before filling remaining slots. Configurable via `TRAKT_CROSS_LIST_*` env vars.
- **`TMDB_DISALLOWED_NETWORKS`** filter — skip shows whose originating TMDB network matches a deny list (e.g. `Netflix, Apple TV, Max, HBO`).
- **`TMDB_DISALLOWED_PROVIDERS`** filter — skip shows currently distributed by a streaming provider via the TMDB Watch Providers API. Catches the "Bodyguard" class of bugs (originating network ≠ streaming distributor) and survives network-name rebrands. Case-sensitive `startswith` match. Shows-only by design (movies are unaffected so theatrical releases remain downloadable).
- **Watched-history safety net** — `fetch_watched_ids()` returns `None` per media type when the Trakt fetch fails (auth break, 5xx, network outage). `process_discovered_item()` treats `None` as a hard block, preventing watched items from being re-requested even if the auth path silently breaks.
- **Email alert channel** via SMTP — fires on Trakt token refresh failure. Independent of the existing webhook channel (`ALERT_WEBHOOK_URL`). Gmail-friendly with App Password. Configurable subject prefix.
- **`test-alert` CLI command** — `docker exec media-automation python /app/trakt_discovery.py test-alert` fans a test message through every configured alert channel.
- **`.dockerignore`** — keeps build context lean.
- **Pinned pip dependencies** in the Dockerfile: `requests==2.34.0`, `tzdata==2026.2`.

### Fixed
- **Apple TV+ → Apple TV TMDB rebrand** — exact-string network filter now matches the rebranded value. Documentation in `.env.example` and `SYSTEM_DOCUMENTATION.md` updated accordingly.
- **HBO and Max are separate networks on TMDB** — using only `Max` in the deny list leaked HBO Originals. Documentation updated to highlight both should be listed if the user wants both blocked.
- **Cross-list dedup** — items appearing on multiple Trakt lists are no longer processed multiple times within a single discovery cycle.

## [v1.0.0] - 2026-02-28

Initial public release.

### Added
- **Trakt content discovery** — finds new movies and TV shows from Trakt lists (`recommended`, `watchlist`, `trending`, `popular`, `anticipated`), passes them through a 13-stage filter pipeline, and requests via Seerr.
- **TV cascade logic** in `media_automation.py` — downloads Season 1 fully + Episode 1 previews of every other season. Auto-unlocks the next season when the user crosses a watch threshold (~75%); instant unlock on playback detection.
- **Scheduler** in `scheduler.py` — orchestrates 15-minute polling, 45-second playback checks, and daily Trakt discovery. Sonarr webhook listener on port 9191 for SeriesAdd events.
- **Premium content bypass** — content rated ≥ 8.0 on `recommended`/`watchlist` can skip year/status filters. Does not bypass network/provider filters.
- **OAuth device-code flow** for Trakt authentication.
- **SABnzbd priority boosting** for cascade-related downloads.
- **Docker image** published to GHCR (`ghcr.io/normalee1993/cascade-media`).
- **Unraid Community Applications template** in `templates/cascade-media.xml`.

[v1.19.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.19.0
[v1.18.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.18.0
[v1.17.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.17.0
[v1.16.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.16.0
[v1.15.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.15.0
[v1.14.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.14.0
[v1.13.4]: https://github.com/normalee1993/cascade-media/releases/tag/v1.13.4
[v1.13.3]: https://github.com/normalee1993/cascade-media/releases/tag/v1.13.3
[v1.13.2]: https://github.com/normalee1993/cascade-media/releases/tag/v1.13.2
[v1.13.1]: https://github.com/normalee1993/cascade-media/releases/tag/v1.13.1
[v1.13.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.13.0
[v1.12.1]: https://github.com/normalee1993/cascade-media/releases/tag/v1.12.1
[v1.12.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.12.0
[v1.11.1]: https://github.com/normalee1993/cascade-media/releases/tag/v1.11.1
[v1.11.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.11.0
[v1.10.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.10.0
[v1.9.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.9.0
[v1.8.1]: https://github.com/normalee1993/cascade-media/releases/tag/v1.8.1
[v1.8.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.8.0
[v1.7.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.7.0
[v1.6.1]: https://github.com/normalee1993/cascade-media/releases/tag/v1.6.1
[v1.6.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.6.0
[v1.5.2]: https://github.com/normalee1993/cascade-media/releases/tag/v1.5.2
[v1.5.1]: https://github.com/normalee1993/cascade-media/releases/tag/v1.5.1
[v1.5.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.5.0
[v1.4.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.4.0
[v1.3.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.3.0
[v1.2.4]: https://github.com/normalee1993/cascade-media/releases/tag/v1.2.4
[v1.2.3]: https://github.com/normalee1993/cascade-media/releases/tag/v1.2.3
[v1.2.2]: https://github.com/normalee1993/cascade-media/releases/tag/v1.2.2
[v1.2.1]: https://github.com/normalee1993/cascade-media/releases/tag/v1.2.1
[v1.2.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.2.0
[v1.1.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.1.0
[v1.0.0]: https://github.com/normalee1993/cascade-media/releases/tag/v1.0.0
