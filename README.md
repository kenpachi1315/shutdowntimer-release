# PisoNet Server Release

Public update channel for the PisoNet Windows server.

- Branch: `release/server`
- Server build: see `production-manifest.json` (current OTA test: `0.57`)
- The production OTA payload and SHA-256 checksums are listed in `production-manifest.json`.

## OTA behavior

Admin → Server OTA checks this branch. An administrator explicitly starts installation. The updater downloads the allowlisted executable package over HTTPS, verifies the Ed25519 signature and SHA-256 checksums, backs up the current server files, stops the `PisoPulseServer` service, installs the new executable payload, and starts the service again. It checks `/api/health`; if the new build does not become healthy, it restores the previous files. SQLite data, service configuration, logs, client installs, and Telegram settings are outside the release payload. OTA intentionally does not replace the updater helper that launched the update, so install the full setup installer once to refresh an older helper.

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

- **0.61 (2.0.10):** OTA test build for confirming the independent updater launch and automatic service restart from build `0.60`.
- **0.60 (2.0.9):** Launches the signed OTA updater outside the WinSW service process tree, so WinSW cannot kill the updater when it stops the server. Servers on 0.59 or earlier must install the full 0.60 setup installer once; their current OTA launcher is terminated during service stop.
- **0.59 (2.0.8):** OTA test build for validating the streamed, retrying signed archive download from build `0.58`.
- **0.58 (2.0.7):** Streams signed OTA archives to disk, raises the socket read timeout to five minutes, and retries a failed download once. Use the full 0.58 setup installer to apply this download fix to an existing server; the installed 0.56 updater cannot reliably fetch the large executable archive.
- **0.57 (2.0.6):** OTA test build. Use it to validate the signed executable package and service restart path.
- **0.56 (2.0.5):** Fixes server OTA version ordering by using the server build number and refreshes the compiled updater helper in the full setup installer. OTA does not replace that helper; servers with the old helper must install the full 0.56 setup once before testing OTA.
- **0.55 (2.0.4):** Uses the server build number as the authoritative OTA ordering check. A stale or already-advanced server version string no longer rejects a higher server build.
- **0.54 (2.0.3):** OTA test build.
- **0.53 (2.0.2):** Retries service startup and confirms the Service Control Manager state during update and recovery.

## Install and OTA test guide

1. For servers on build `0.59` or earlier, install the full `PisoPulse Server Setup 0.60` installer once. It includes the independent updater launch fix and preserves database and service configuration under `C:\ProgramData\PisoPulse\Server`.
2. Open `http://127.0.0.1:3210/api/health` and confirm the service is healthy at version `2.0.9`, build `0.60`.
3. Open Admin → Server OTA and select **Check again**. Confirm build `0.61`, then select **Install update** once.
4. Wait for the admin page to reconnect, then confirm `/api/health` reports version `2.0.10`, build `0.61`, and a healthy service.
5. If the service remains stopped, run `Start-Service PisoPulseServer` in elevated PowerShell and inspect `C:\ProgramData\PisoPulse\Server\logs\server-update-worker.log` before retrying.

Full setup installers are available in the repository's local build output. They preserve the database and service configuration under `C:\ProgramData\PisoPulse\Server`.
