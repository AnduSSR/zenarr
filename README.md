# ZenArr — Unified Zenoh-Native Media Stack for TrueNAS SCALE

**ZenArr** consolidates **Prowlarr**, **Sonarr**, **Radarr**, **Seerr** (Overseerr + Jellyseerr), and **qBittorrent** into a single ultra-fast, low-memory deployment powered by **Rust**, **Eclipse Zenoh 1.10**, and a unified **React + TypeScript** dashboard.

Instead of running five heavy runtimes (.NET/C#, Node.js, C++/Qt) that consume 2.5–4 GiB of RAM and constantly poll each other's HTTP APIs, ZenArr runs **one supervisor/gateway (`zenarr-core`)** with an embedded **Eclipse Zenoh Router** and **five isolated out-of-process Rust micro-plugins** communicating over **Unix Domain Stream Sockets (`unixsock-stream`)** and **POSIX Shared Memory (`shared_memory`)**.

---

## Architecture Highlights

- **`zenarr-core`**: Embedded Zenoh 1.10 Router (`unixsock-stream` + POSIX SHM), out-of-process micro-plugin supervisor (`/proc/<pid>/statm` RSS telemetry, auto-restart, microsecond IPC ping RTT, stdout/stderr log bus), and Axum HTTP + live Zenoh WebSocket bridge (`:8484`).
- **`zenarr-plugin-prowlarr`**: Concurrent Torznab XML search, Internet Archive Public-Domain Cinema search, Open-Media Loopback Swarm indexing, and reactive RSS broadcasts (`zenarr/events/indexer/rss_release`).
- **`zenarr-plugin-qbittorrent`**: Embedded pure-Rust BitTorrent engine (`librqbit` v9) with peer-wire TCP, SHA-1 piece verification, magnet/`.torrent` support, pause/resume/delete, and 1 Hz Zenoh SHM transfer telemetry (`zenarr/telemetry/torrents`).
- **`zenarr-plugin-radarr`**: Movie library, Quality Profiles (`Any`, `HD-1080p`, `Ultra-HD 2160p HDR / Remux`), custom-format release scorer, and TrueNAS ZFS atomic `hard_link()` importer (`zenarr/events/movies/imported`).
- **`zenarr-plugin-sonarr`**: TV series, seasons & episode calendar, `SxxExx` / Season-Pack parser, reactive grabber, and TrueNAS ZFS atomic `hard_link()` importer (`zenarr/events/tv/imported`).
- **`zenarr-plugin-seerr`**: Unified media discovery (built-in Open-Media showcase + live TVMaze API + optional TMDB v3 API), household users & auto-approve permissions, Jellyfin/Plex/Emby notification settings, and end-to-end request choreography.

---

## TrueNAS SCALE Deployment

### 1. Recommended ZFS Dataset Layout (Atomic Hardlinks)

Create two datasets on TrueNAS SCALE and assign ownership to `apps:apps` (`568:568`):

1. **AppData Dataset** (SSD/NVMe pool recommended): `/mnt/tank/apps/zenarr` -> mounted at `/config`
2. **Unified Media + Torrents Dataset**: `/mnt/tank/data` -> mounted at `/data`
   - ZenArr automatically creates `/data/torrents/{incomplete,movies,tv}` and `/data/media/{movies,tv}`.
   - Because both live on the same ZFS dataset, imports use `hard_link()` in `< 1 ms` with **zero extra disk space** while torrents continue seeding.

### 2. Install via TrueNAS Custom App YAML

In the TrueNAS SCALE UI, open **Apps -> Discover Apps -> Three-dot menu -> Install via YAML**, paste [`deploy/truenas/docker-compose.yml`](./deploy/truenas/docker-compose.yml), adjust your pool path, and deploy. Open `http://<truenas-ip>:8484`.

---

## Local Build & Development

```bash
# 1. Build the unified React + TypeScript frontend
cd web && npm install && npm run build && cd ..

# 2. Build the Rust supervisor and all 5 micro-plugin binaries
cargo build --workspace

# 3. Start zenarr-core (automatically supervises all 5 micro-plugins over Unix socket + SHM)
./target/debug/zenarr-core \
  --http-bind 0.0.0.0:8484 \
  --unix-socket /tmp/zenarr/zenoh.sock \
  --config-dir /tmp/zenarr/config \
  --data-dir /tmp/zenarr/data \
  --web-dir ./web/dist
```

---

## Writing a Custom 3rd-Party Zenoh Micro-Plugin

Drop any executable named `zenarr-plugin-<myid>` into `/config/plugins/` (or connect externally to `tcp/127.0.0.1:7447`). Example in Python (`pip install eclipse-zenoh`):

```python
import os, time, zenoh

cfg = zenoh.Config.from_json5(f'''{{
  mode: "client",
  connect: {{ endpoints: ["{os.environ["ZENARR_ENDPOINT"]}"] }},
  transport: {{ shared_memory: {{ enabled: true }} }}
}}''')

with zenoh.open(cfg) as session:
    token = session.liveliness().declare_token("zenarr/liveliness/plugin/discord-notifier")
    sub = session.declare_subscriber("zenarr/events/requests/available", lambda s: print("Imported:", s.payload.to_string()))
    while True:
        time.sleep(60)
```
