# PisoNet Server Release

Public update channel for the PisoNet Windows server.

- Branch: `release/server`
- Server build: `0.49`
- Files are listed with SHA-256 checksums in `manifest.json`.

## OTA behavior

Admin → Server OTA checks this branch. An administrator explicitly starts installation. The server downloads only the manifest allowlist over HTTPS, verifies SHA-256 checksums, stages backups, stops the `PisoNetServer` service, replaces the server Python modules and admin UI, then restarts the service. It checks `/api/health`; if the new build does not become healthy, it restores the previous files. SQLite data, service configuration, logs, client installs, and Telegram settings are outside the release payload.

Build `0.29` adds the dedicated Server OTA page, Windows `C:\TEMP\PisoNetServerOTA` staging, Unix `/tmp/PisoNetServerOTA` staging, and manual recovery/rollback controls. It also removes the Policy application status panel. Servers earlier than build `0.18` do not have the OTA updater. Manually update those servers to build `0.19` once using these five files; later higher builds can be installed from the admin page. Servers already on `0.18` can install `0.19` directly from the admin page.


Build `0.30` adds a separate paginated Coin Insertion Logs page with search, status filters, CSV export, and full history from the daily coin event files. The dashboard Coin insertion activity View all link opens that page; Connection logs remain separate. The Server OTA page layout is also aligned with the page container.

Build `0.31` changes Coin Rates to HH:MM:SS inputs while preserving the server API’s seconds-based storage.

Build `0.32` replaces workstation bulk action emoji with consistent, accessible SVG icons in the admin dashboard.

Build `0.33` reconciles the OTA page with the active server build, stops stale update polling, and reports same-version file differences clearly.

Build `0.34` is a test build with no additional feature changes.


Build `0.47` adds the FTECH members table schema and a members-only backup import in the admin UI, preserves session game rewards during time settlement, and updates workstation version and online-card presentation. The release manifest includes SHA-256 checksums for every OTA file.


Build `0.48` adds Overall Sales, Per PC Sales, and Per Member Sales reports with date, workstation, member, and coin denomination filters. Reports include recorded coin insertions; the other sales source checkboxes remain unavailable until those sources are stored by the server.


Build `0.49` publishes the proposal-based live Admin UI wired to the current server APIs, including Overview, Workstations, Members, Transactions, Sales reports, Recordings, and management pages. Sales reports include Overall Sales, Per PC Sales, and Per Member Sales.

## Recent production server releases

- **0.55 (2.0.4):** Uses the server build number as the authoritative OTA ordering check. A stale or already-advanced server version string no longer rejects a higher server build.
- **0.54 (2.0.3):** OTA test build.
- **0.53 (2.0.2):** Retries service startup and confirms the Service Control Manager state during update and recovery.

## Install and OTA test guide

1. Confirm the server is healthy at `http://127.0.0.1:3210/api/health` and note its `build` value.
2. Open Admin → Server OTA and select **Check again**. Confirm the latest build and release files are shown.
3. Select **Install update** once and allow the server service to restart. Do not stop the service manually during the update.
4. Wait for the admin page to reconnect, then confirm `/api/health` reports the target build and a healthy service.
5. If the service remains stopped, run `Start-Service PisoPulseServer` in elevated PowerShell and inspect `C:\ProgramData\PisoPulse\Server\logs\server-update-worker.log` before retrying.

Full setup installers are available in the repository's local build output. They preserve the database and service configuration under `C:\ProgramData\PisoPulse\Server`.
