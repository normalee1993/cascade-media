# Roadmap handoff files

Self-contained specs, one per release, so each can be handed to a fresh session on its own. Repo, test and release rules are in [_shared-conventions.md](_shared-conventions.md). What each finished release changed is in [CHANGELOG.md](../../CHANGELOG.md).

## The 13 releases of the current plan

Built mostly top to bottom; two releases may be in work side by side, but they are merged and tagged one after another in this order. The file of a release is written when its work starts.

| # | Version | What it does | Status |
|---|---|---|---|
| 1 | v1.13.2 | [Safe base](v1.13.2-safe-base.md): alerts for silent stops, backup tools, corrected documents | released |
| 2 | v1.13.3 | [Trakt sign-in](v1.13.3-trakt-sign-in.md) on Trakt's new login address, renewal protected against losing itself | released |
| 3 | v1.13.4 | [Season fixes](v1.13.4-season-fixes.md): episodes announced after a season unlocked are fetched | released |
| 4 | v1.14.0 | [Stars and hearts](v1.14.0-stars-and-hearts.md) decide which titles stay | released |
| 5 | v1.15.0 | [Settings page](v1.15.0-settings-page.md): groups, phone layout, shows what is live, in dry run or off | released |
| 6 | v1.16.0 | [New shows start small](v1.16.0-start-small.md): a few episodes, the first play fetches the rest | released |
| 7 | v1.17.0 | [Queue guard](v1.17.0-queue-guard.md): the same release is never downloaded twice; refused downloads leave the queue | released |
| 8 | v1.18.0 | [Storage estimator](v1.18.0-storage-estimator.md): what the weekly numbers mean for the disks. Information only, never a limit | released |
| 9 | v1.19.0 | [Own viewing log](v1.19.0-viewing-log.md): what was played and for how long; choose whose history counts | released |
| 10 | v1.20.0 | Any AI model, with a stand-in and a test button | planned |
| 11 | v1.21.0 | Weekly picks: search widely, let the AI judge, request a set number per week | planned |
| 12 | v1.22.0 | Learns from what was opened; results page | planned |
| 13 | v1.23.0 | Viewing history from Netflix and Home Assistant | planned |

## Finished phases (June 2026)

Kept as history: their line numbers and "current behaviour" describe the code of that time.

| File | Item | Released in |
|---|---|---|
| [task-1-changelog.md](task-1-changelog.md) | Backfill CHANGELOG v1.5.0–v1.6.1 | (docs) |
| [phase-1-inprogress-boost.md](phase-1-inprogress-boost.md) | In-progress weekly priority boost | v1.7.0 |
| [phase-2-env-validator.md](phase-2-env-validator.md) | `.env` connection validator (`validate`) | v1.7.0 |
| [phase-3-auto-import.md](phase-3-auto-import.md) | "Matched by ID" auto-import (Sonarr + Radarr) | v1.8.0 |
| [phase-4-env-example.md](phase-4-env-example.md) | Improve `.env.example` | v1.8.0 |
| [phase-5-alert-e2e.md](phase-5-alert-e2e.md) | Alert webhook end-to-end test | v1.8.0 |

The settings web GUI, once planned as v2.0.0, shipped in v1.13.0.
