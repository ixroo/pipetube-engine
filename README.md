# PipeTube Engine — Zero-Disk Async Media Streaming Service

<p align="center">
  <img src="public/logo.svg" alt="PipeTube Logo" width="320"/>
</p>

<p align="center">
  <strong>Zero-Disk YouTube Stream Extractor, Chunked-Range Proxy &amp; Live FFmpeg Muxing Engine in Rust</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Rust-2021_Edition-orange.svg?style=flat-square&logo=rust" alt="Rust"/>
  <img src="https://img.shields.io/badge/Axum-0.7-blue.svg?style=flat-square" alt="Axum"/>
  <img src="https://img.shields.io/badge/Tokio-Async_Runtime-green.svg?style=flat-square" alt="Tokio"/>
  <img src="https://img.shields.io/badge/Storage-Zero--Disk_RAM_Pipe-purple.svg?style=flat-square" alt="Zero-Disk"/>
  <img src="https://img.shields.io/badge/Frontend-Zero--Dependency_HTML%2FCSS%2FJS-c2ff29.svg?style=flat-square" alt="Zero-Dependency Frontend"/>
</p>

---

## Overview

**PipeTube Engine** (`ytdl-raw`) is a self-hosted, zero-disk YouTube video, Shorts, and audio streaming server built in **Rust** with **Axum** and **Tokio**, paired with a zero-dependency multi-language web frontend.

Instead of saving gigabytes of video to server hard drives or exposing IP-locked upstream CDN URLs that fail for IPv4/IPv6 clients, PipeTube pulls adaptive streams in **9.5 MB chunked `Range` requests** through memory, live-muxes DASH video + original-language stereo audio via **FFmpeg stream-copy (`-c copy`)**, and pipes the playable file directly to the browser.

---

## Key Capabilities

### Backend Engine (`src/`)
- **Zero-Disk Media Piping:** Media bytes flow directly from upstream CDN → Rust async streams → FFmpeg `pipe:1` → HTTP response body. Zero media files are written to server storage.
- **Anti-Throttle Chunked-`Range` Streaming + Loopback Relay:** Single un-ranged requests to `googlevideo.com` are typically throttled to ~1x–2x realtime (~30 KB/s). PipeTube fetches streams in bounded **9.5 MB `Range` windows** (both for direct audio/muxed proxy and via an internal loopback-only `127.0.0.1` relay feeding FFmpeg), unlocking full line speed while presenting a standard `200 OK` + `Content-Length` download to browsers.
- **On-the-Fly FFmpeg Live Muxing:** Merges separated 1080p/2K/4K DASH video and best original-language AAC audio using `-c copy -movflags frag_keyframe+empty_moov+default_base_moof` with `kill_on_drop(true)` process cleanup, initial-byte verification before committing `200 OK`, and automatic 1× cache-refresh retry on expired CDN links.
- **Client-Agnostic IPv4/IPv6 Downloads:** All downloads stream through same-origin `/api/proxy`, preventing `403 Forbidden` IP-lock failures for visitors on different IPv4/IPv6 networks.
- **Concurrent-Safe Cookie Isolation (`TempCookieFile`):** Each `yt-dlp` invocation receives an ephemeral `0600` temp copy of `cookies.txt` that is automatically deleted on `Drop`, preventing concurrent `yt-dlp` exits from corrupting or truncating the master cookie file.
- **Smart Format & Track Selection:**
  - Supports `youtube.com/watch`, `/shorts/`, `/live/`, `/embed/`, `youtu.be/`, and `music.youtube.com`.
  - Normalizes vertical 9:16 Shorts dimensions (e.g., `1080×1920` → `1080p`) alongside horizontal and ultrawide videos.
  - Prioritizes **original-language (non-dubbed), non-DRC, highest-bitrate** M4A (AAC) and WebM (Opus) audio tracks.
- **Bounded In-Memory Caches & Concurrency Caps:** Dual `RwLock` caches (`info_cache` 15 min TTL, `stream_cache` 2 hr TTL, 500-entry cap with background eviction), `yt-dlp` + FFmpeg concurrency semaphores, and a sliding-window per-IP rate limiter (`CF-Connecting-IP` / `X-Forwarded-For` aware).

### Frontend UI (`public/`)
- **Zero External JS/CSS Frameworks:** No Tailwind CDN compiler or runtime bundler—built with a single layered stylesheet (`public/css/pipetube.css` using `@layer`, CSS custom properties, `@container`, `@starting-style`, and native `<details>` accordions) and a shared vanilla JS module (`public/js/app.js`).
- **Obsidian Studio & Signal Lime Theme:** Dark-first with full OS-aware Light Mode support, FOUC-free 2-state theme toggle, WCAG AA contrast, and Forced Colors Mode support.
- **Accessible & Error-Safe UX:**
  - Dynamic **Quick Actions** (`Best MP4 · <res>` and `Best Audio · <ext>`) + WAI-ARIA tabbed format matrix.
  - Same-origin hidden `<iframe>` download transport catches `/api/proxy` JSON errors (`429`/`502`/`503`/`504`) inline in `role="alert"` instead of saving corrupt `.mp4` files.
  - Global keyboard shortcuts (`/` to focus URL input, `Ctrl/Cmd+V` anywhere to paste a YouTube link).
  - Privacy-first 6-language UI (`en`, `id`, `es`, `pt`, `de`, `fr`) using browser locale + optional `localStorage` preference, with zero third-party Geo-IP tracking.

---

## System Architecture

```mermaid
flowchart LR
    Client([Browser — IPv4 / IPv6]) <-->|HTTPS / HTTP2| Edge[Cloudflare / Reverse Proxy]
    Edge <-->|HTTP :3000| Axum[Rust Axum Server]

    subgraph PipeTube Engine
        Axum --> RL[Per-IP Rate Limiter]
        RL --> Cache[(Bounded RwLock Cache\n15m Info / 2h Streams)]
        Cache --> YTDL[YtdlManager Semaphore\nyt-dlp + Deno + TempCookieFile]
        YTDL -.->|PO Token| POT[bgutil POT Provider :4416]
        Axum --> Relay[Loopback Chunked-Range Relay\n127.0.0.1 ephemeral port]
        Relay --> FFmpeg[FFmpeg Live Mux\n-c copy → pipe:1]
    end

    Relay <-->|9.5 MB Range Chunks| CDN[googlevideo.com CDN]
    FFmpeg -->|Zero-Disk Stream| Axum
```

---

## Verified Performance (Local & Edge)

Measured against a 1080×1920 YouTube Short (`26.81 MB` H.264 + AAC 44.1 kHz):

| Stream Type | Payload | Transfer Time | Throughput | Verification |
| :--- | :--- | :--- | :--- | :--- |
| **1080p Live-Muxed MP4** (localhost) | 26.81 MB | `0.67 s` | ~39.8 MB/s | `ffprobe`: H.264 + AAC |
| **1080p Live-Muxed MP4** (via Cloudflare) | 26.81 MB | `4.08 s` | ~6.6 MB/s | End-to-end HTTPS |
| **Original Stereo M4A** (localhost) | 1.70 MB | `0.01 s` | ~146.1 MB/s | `ffprobe`: AAC, exact `Content-Length` |
| **Original Stereo WebM** (localhost) | 1.85 MB | `0.03 s` | ~57.2 MB/s | `ffprobe`: Opus, exact `Content-Length` |

---

## HTTP API Reference

| Method & Path | Description |
| :--- | :--- |
| `GET /health` | Service health and uptime timestamp (`200 OK`). |
| `POST /api/info` | Body: `{ "url": "<youtube-url>" }`. Extracts metadata, video tiers, and best original audio formats. |
| `POST /api/resolve` | Body: `{ "url": "<youtube-url>", "format_id": "137", "title": "..." }`. Pre-warms stream cache and returns a canonical same-origin `proxy_url` and sanitized `filename`. |
| `GET /api/proxy` | Streams audio/muxed video via chunked-`Range` proxy or live FFmpeg muxing (`?url=...&format_id=...&filename=...&token=...`). Sets RFC 5987 `Content-Disposition` and ephemeral `dl_token_<token>=1` handshake cookie. |

---

## Project Structure

```text
├── Cargo.toml                     # Rust dependencies & release profile (LTO, strip, abort)
├── deploy/
│   ├── nginx.conf                 # Production Nginx reverse proxy config
│   └── setup.sh                   # Ubuntu/Debian provisioning script
├── public/                        # Zero-dependency static frontend
│   ├── css/pipetube.css           # Layered Obsidian Studio design system (Dark + Light)
│   ├── js/
│   │   ├── app.js                 # Shared converter, theme toggle, popover nav, iframe downloader
│   │   └── i18n.js                # 6-language translator (EN, ID, ES, PT, DE, FR)
│   ├── index.html                 # Main downloader portal
│   ├── youtube-to-mp3/index.html  # Audio-focused extractor page
│   ├── youtube-to-mp4/index.html  # 1080p & 4K HD MP4 page
│   ├── youtube-shorts-downloader/ # Vertical 9:16 Shorts page
│   ├── how-it-works/index.html    # Architecture guide + Zero-Disk SVG diagram
│   ├── privacy/ · terms/ · dmca/ · contact/
│   └── favicon.svg · logo.svg · robots.txt · sitemap.xml
└── src/
    ├── main.rs                    # Axum router, HTTP client pool & loopback chunked relay
    ├── handlers.rs                # /api/info, /api/resolve, /api/proxy, FFmpeg mux & SSRF guard
    ├── ytdl.rs                    # yt-dlp runner, TempCookieFile, format ranking & TTL caches
    ├── rate_limiter.rs            # Per-IP sliding-window rate limiter
    └── models.rs                  # Serde request/response DTOs
```

---

## Configuration (Environment Variables)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `3000` | TCP port bound on `0.0.0.0`. |
| `MAX_CONCURRENCY` | `3` | Max concurrent `yt-dlp` subprocesses (FFmpeg mux pool scales to `max(MAX_CONCURRENCY * 2, 4)`). |
| `RATE_LIMIT_RPM` | `10` | Max API requests per minute per client IP (`60` recommended behind Cloudflare). |
| `COOKIES_FILE` | Auto-detected | Path to Netscape-format YouTube cookies file (checks `/opt/ytdl-raw/cookies.txt` first; copied per run and never mutated). |
| `IP_FAMILY` | `ipv4` | Set to `ipv6` to pass `--force-ipv6` instead of `--force-ipv4` to `yt-dlp`. |
| `YTDLP_PROXY` | *(unset)* | Optional outbound proxy URL passed via `--proxy` to `yt-dlp`. |
| `RUST_LOG` | `ytdl_raw=info,tower_http=info` | Tracing log level filter. |

---

## Local Development & Deployment

### Prerequisites
- **Rust** (`cargo`, `rustc` via [rustup.rs](https://rustup.rs/))
- **FFmpeg** (`7.x+`, e.g. `sudo apt install ffmpeg`)
- **yt-dlp** (latest nightly: `/usr/local/bin/yt-dlp`)
- **Deno** (JavaScript challenge solver runtime for `yt-dlp`)
- **bgutil PO Token provider** running on `127.0.0.1:4416` (`brainicism/bgutil-ytdlp-pot-provider`)

### Build, Test & Run
```bash
git clone https://github.com/ixroo/pipetube-engine.git
cd pipetube-engine

# Run unit tests (URL validation, flag-injection guard, SSRF allowlist, audio ranking, rate limiter)
cargo test

# Run in development mode
RUST_LOG=ytdl_raw=info,tower_http=info cargo run

# Build optimized release binary
cargo build --release
# Output: target/release/ytdl-raw
```

### Verify Health
```bash
curl -s http://127.0.0.1:3000/health
```

---

## Security & Hardening

- **Strict SSRF Allowlist:** Raw CDN proxy requests and resolved stream targets are strictly restricted to `http`/`https` on `googlevideo.com` or `*.googlevideo.com` (blocking lookalike domains like `evil-youtu.be`, `youtube.com`, loopback hosts, and non-HTTP schemes), with open redirects completely removed.
- **CLI Flag-Injection Prevention:** Format IDs are validated against length (`<= 64`), strict character allowlist, and no leading hyphens (`-`); URLs are canonicalized to `https://www.youtube.com/watch?v=<11-char-id>`.
- **Header/Cookie Injection & XSS Defense:** `dl_token` is restricted to `[A-Za-z0-9_-]{1,64}`, filenames use sanitized RFC 5987 `Content-Disposition`, and all dynamic UI rendering uses safe DOM APIs (`textContent` + strict thumbnail protocol checks).
- **Loopback Relay Isolation:** The internal chunked-`Range` FFmpeg relay binds strictly to `127.0.0.1:0` and requires a random per-boot 128-bit secret token.
- **Systemd Sandboxing:** Production service runs as unprivileged user `ytdl` with `cookies.txt` locked to `chmod 600` (`ytdl:ytdl`).

---

## License & Disclaimer

This project is intended for **personal offline use, educational study, and systems-engineering demonstration**. PipeTube does not host, index, or store copyrighted media on server disks. Users and operators are responsible for complying with applicable copyright laws and third-party terms of service.
