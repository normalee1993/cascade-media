# Shared conventions (cascade-media)

> Applies to every handoff file in this folder. Read this first if you're a fresh session.

- **Codebase:** flat Python files at the repo root — `scheduler.py` (entrypoint, orchestration), `media_automation.py` (TV cascade, HTTP helpers), `trakt_discovery.py` (discovery), `season_starts.py` and `force_queue.py` (new shows start small, the fetch of a season), `favorites.py`, `keep.py` with its helpers, `taste_profile.py`, `security_utils.py`, and the shared modules `settings.py`, `db.py`, `alerts.py`, `ops.py`, `version.py` — plus the `webui/` package (settings page). Stdlib + `requests` + `tzdata` only. SQLite (WAL mode) lives at the host `DATA_DIR` volume, not in the container. A new `*.py` file in the root is copied into the image by itself.
- **Who imports whom:** `media_automation.py` never imports `scheduler`, `favorites` or `trakt_discovery`; nothing in the scheduler process (`scheduler.py`, `favorites.py`, `alerts.py`, `webui/`) imports `trakt_discovery`, which freezes settings at import. `season_starts.py` and `force_queue.py` never import `media_automation`, which hands itself in as `api`. `tests/test_imports.py` checks the first two.
- **Settings:** name, type, default and limits live in `webui/schema.py`. New code reads them live with `settings.value("KEY")` inside the function that needs them, never into a module constant, so a value saved in the GUI works without a restart.
- **Settings page (`webui/`):** the parts, routes and rules are in [SYSTEM_DOCUMENTATION](../../SYSTEM_DOCUMENTATION.md#webui---settings-web-gui). For a new release that means:
  - A new setting goes on exactly one page of `schema.py` and into `PAGES` in `tests/test_webui_page.py`. At most 12 fields of a page are visible; move the rest to `advanced` or behind `show_if`. `connections` is the only named exception.
  - A part that can only look or also act gets one setting of type `mode` (`off`, `dry-run`, `on`) and an entry in `FEATURES` (`features.py`), so the page can say whether it is live.
  - Rules over several settings go into `cross_check()`. Longer work goes through `jobs.py`, reading the database through `webui/db.py`.
  - A new panel: one Python file in `webui/panels/`, one script in `webui/static/js/panels/`, and its lines in `MODULES`, `JS_FILES`, `index.html` and `schema.py`.
  - An alert that stays open needs words in `_PROBLEMS` (`webui/panels/status.py`) and in `test_every_problem_has_words`; a new table needs a row in `tests/demo_data.py`.
- **Database:** new tables only in `db.py` (`SCHEMA`), one owner module per table; the others read it with plain SQL. Only `CREATE … IF NOT EXISTS`, a new table instead of a new column, never `PRAGMA user_version`: an older image must still be able to open the database. Small remembered facts go into `app_state`, background runs into `job_runs`.
- **Alerts** that can repeat go through `alerts.notify()` / `alerts.resolve()`, which remember across restarts.
- **Dry run:** everything that writes to another service respects `DRY_RUN`, logs what it would do, and writes no state that changes a later real run. A failed read changes nothing: unknown is not empty.
- **Tests:** stdlib `unittest` under `tests/`, fake `requests`, a temporary SQLite file, no network. **There is no python in the Claude sandbox** — run the suite via the project image:
  ```
  docker run --rm --network none -e PYTHONDONTWRITEBYTECODE=1 \
    -v <worktree>:/code:ro -w /code \
    --entrypoint python ghcr.io/normalee1993/cascade-media:latest \
    -m unittest discover -s tests
  ```
  `<worktree>` must be the path Docker sees (`/mnt/user/...`): with a wrong path it mounts an empty folder and reports "Ran 0 tests … OK". Always read the "Ran N tests" line. One process per test file, side by side, is fine and faster. If a release adds a Python dependency, use a locally built image.
- **Page test:** `tests/test_webui_page.py` opens every page in a stub browser (`tests/js/`) if node is there, as on GitHub's runners, and skips that one test otherwise. Without node on the host, let the image print the test and pipe it into any container that has node:
  ```
  docker run --rm --network none --tmpfs /tmp:size=64m -e PYTHONDONTWRITEBYTECODE=1 \
    -v <worktree>:/code:ro -w /code --entrypoint python \
    ghcr.io/normalee1993/cascade-media:latest tests/webui_fixtures.py --page \
    | docker exec -i <container with node> node -
  ```
  Good is "N checks, all good". Look, touch and Safari are not covered: a person looks at the preview.
- **Preview of the page:** `python tests/demo_data.py <folder> --serve` writes a database of invented titles and serves the page without the scheduler; for the page with every part live add `--live`. It needs `WEBUI_PASSWORD`. The image contains no tests, so mount the worktree, and use another port than the real page:
  ```
  docker run --rm -p 9393:9292 -e WEBUI_PASSWORD=preview -e PYTHONDONTWRITEBYTECODE=1 \
    --tmpfs /data:uid=99,gid=100 -v <worktree>:/code:ro -w /code --entrypoint python \
    ghcr.io/normalee1993/cascade-media:latest tests/demo_data.py /data --serve
  ```
- **Manual live checks:** always a dry run, always with both switches:
  `docker exec -e DRY_RUN=true cascade-media python -u /app/trakt_discovery.py discover --dry-run`.
  The variable alone loses against a `DRY_RUN` value saved in the GUI; the flag alone is ignored by images older than v1.13.2, which would then **run for real**. `reprocess`, `auth`, `reauth` and `reset` change data even then.
- **Releases:** one pull request per release. After it is merged to `main` and that build is green, push **one** annotated SemVer tag `vX.Y.Z`. CI (`.github/workflows/docker-build.yml`) builds the GHCR image and a GitHub Release on every `v*` push. PATCH = fix, MINOR = backward-compatible feature or new setting, MAJOR = breaking. **Push tags one at a time** — pushing more than 3 tags at once doesn't trigger CI. Both the `main` build and the tag build move `:latest`, so never merge the next pull request before the tag build is done.
- **CI gotcha:** pull requests run the tests only; the image is built **after the merge to main**. Build it locally before the merge and import every module in it. Nothing on GitHub stops a merge with red checks. After merging, confirm `build-and-push` went green before claiming anything is deployed — a healthy container ≠ new code.
- **No `gh` here:** pull requests, merges and build results go through GitHub's REST API with `curl`. Never print the token.
- **Path/Docker gotcha:** `/home/claude` maps to `/mnt/user` inside the Claude env, but the Docker daemon runs outside that namespace. Never run `docker compose` from `/home/claude` paths.
- **Who does what:** for the releases of the approved build plan, the integrating agent merges, tags, updates the server and changes the settings the plan names. Everything outside that plan still needs the user's word. The production `.env` stays the user's.
- **Git:** the user is learning git — briefly explain what a step was for. Commit messages end with the attribution line given to the session; no model name is written down here.
- **Nothing private in tracked files,** commits or pull requests: no real titles from the library, user names, IDs, addresses, room names or counts of this server. Use invented titles ("Example Show").
- **Every release updates all documents:** README, SYSTEM_DOCUMENTATION, CHANGELOG (section, date, test count, footer link), `.env.example` with `webui/schema.py`, the Unraid template, and in this folder the status table and the handoff file. `tests/test_docs_sync.py` checks names, defaults, tables and changelog links; help texts are read by hand. Update documents that describe the changed behaviour, not only the ones the test names.
- **`.env.example` ⇄ web GUI (CRITICAL, never skip):** any change to `.env.example` — a variable added, removed or renamed, or a changed default / allowed values / meaning — must update `webui/schema.py` **in the same PR** (the field's type, default, help text, choices and `restart` flag; `restart=True` only if the long-running scheduler process reads it into a constant at start), plus the README variable table, `SYSTEM_DOCUMENTATION.md` and `templates/cascade-media.xml`. `tests/test_webui.py::SchemaSyncTest` and `tests/test_docs_sync.py` fail CI if names or defaults drift. Every spec's "New env" section must list the GUI field alongside the variable.
