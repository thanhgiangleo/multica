# ZBS VPN Monitor

This fork-only rail page is disabled unless configured on the backend. It does not run probes or modify the scanner or VPN. It reads the scanner's atomically replaced Fleet Watch JSON and returns only the measurement timestamp and age, the names of sources that could not be scanned, and the target label, owner username, group, engine, and connection state.

Configure the backend with:

- `MULTICA_ZBS_VPN_MONITOR_WORKSPACE`: workspace UUID.
- `MULTICA_ZBS_VPN_MONITOR_VIEWERS`: comma-separated UUIDs of the human accounts that may see the page. Unset means nobody.
- `MULTICA_ZBS_VPN_MONITOR_SNAPSHOT`: absolute path of the Fleet Watch `latest.json` inside the backend container.

Mount a read-only snapshot directory (not the single file, since the scanner replaces it atomically). Prefer a dedicated directory containing only the exported snapshot if the scanner output directory also contains unrelated private files. Do not place the snapshot in a web server's static directory. Every replica serving the route needs the same configuration and a readable copy of the current snapshot.

The board polls every 15 seconds while open in the foreground. Source freshness is limited by the scanner schedule, not the poll interval. The fleet feed reports connection status; it does not establish whether a separate legacy monitor process is running or what its configured interval is. These fields are intentionally not inferred.

## Live heartbeats (optional)

A machine can report itself through `vpn-heartbeat/agent.c`, which keeps one WebSocket open to `/api/zbs/vpn-heartbeat`. Put `heartbeat-tokens.json` beside the snapshot, mapping the SHA-256 hex of each machine's random token to its target label. A listed machine shows its own report ("live") or "no signal" after 16 seconds of silence, never the older scan result. Reports are held in memory on one backend replica.

The agent also reports whether the runtime daemon runs. To report whether a VPN profile exists and the runtime is logged in, install `vpn-heartbeat/setup-flags.sh` with `zbs-setup-flags.service`; it runs as root and writes only two yes/no flags. Without it those two stay as last collected.

After enabling, check the owner can open VPN Monitor from the rail and see the measurement timestamp. Verify the timestamp advances after the next scanner pass. Verify an unlisted account cannot obtain the data, including by direct API access. To disable, remove the VPN Monitor settings and the mount from the backend deployment.
