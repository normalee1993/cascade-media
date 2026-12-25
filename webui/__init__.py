"""Cascade Media web GUI: the settings page served by the scheduler process.

- overlay.py    GUI-saved settings layered on top of the container's .env
- schema.py     the catalogue of every setting the GUI can edit, by page
- server.py     the password-protected HTTP server, its routes and its JSON API
- features.py   which part is live, in dry run or off, and what waits for a restart
- runs.py       the last poll, in memory
- jobs.py       longer work in child processes, with progress
- db.py         read-only queries for the panels
- trakt_auth.py the Trakt sign-in started from the page
- panels/       one file per panel: its GET and POST routes
"""
