use crate::models::{FormatOption, VideoInfo, YtdlRawFormat, YtdlRawOutput};
use regex::Regex;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::process::Command;
use tokio::sync::{RwLock, Semaphore};
use tracing::{error, info, warn};

const INFO_CACHE_TTL: Duration = Duration::from_secs(900); // 15 minutes
const STREAM_CACHE_TTL: Duration = Duration::from_secs(7200); // 2 hours
const MAX_CACHE_ENTRIES: usize = 500;
const YTDLP_TIMEOUT: Duration = Duration::from_secs(25);

static TEMP_COOKIE_SEQ: AtomicU64 = AtomicU64::new(1);

/// Ephemeral per-invocation copy of `cookies.txt` so concurrent `yt-dlp`
/// processes can never corrupt or overwrite the master cookies file on exit.
struct TempCookieFile {
    path: PathBuf,
}

impl TempCookieFile {
    fn from_source(src: &Path) -> std::io::Result<Self> {
        let seq = TEMP_COOKIE_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("pipetube_cookies_{}_{}.txt", pid, seq));
        std::fs::copy(src, &path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
        }
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempCookieFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

#[derive(Clone)]
struct CachedVideoInfo {
    info: VideoInfo,
    cached_at: Instant,
}

#[derive(Clone, Debug)]
struct CachedFormat {
    url: String,
    ext: String,
    is_audio_only: bool,
    is_video_only: bool,
    is_hls: bool,
}

#[derive(Clone)]
struct CachedStreams {
    cached_at: Instant,
    formats: HashMap<String, CachedFormat>,
    best_audio_m4a: Option<CachedFormat>,
    best_audio_any: Option<CachedFormat>,
}

#[derive(Debug, Clone)]
pub enum ResolvedStreams {
    Single {
        url: String,
        ext: String,
        is_audio_only: bool,
        is_hls: bool,
    },
    MuxedPair {
        video_url: String,
        audio_url: String,
        ext: String,
    },
}

#[derive(Debug)]
pub enum YtdlError {
    InvalidUrl(String),
    ServerBusy,
    ExecutionTimeout,
    ProcessFailed { code: String, message: String },
    JsonParseError(String),
}

impl std::error::Error for YtdlError {}

impl std::fmt::Display for YtdlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidUrl(msg) => write!(f, "Invalid YouTube URL: {}", msg),
            Self::ServerBusy => write!(f, "Server concurrency queue is full. Try again shortly."),
            Self::ExecutionTimeout => write!(f, "Stream extraction timed out (25s limit)."),
            Self::ProcessFailed { message, .. } => write!(f, "Extraction failed: {}", message),
            Self::JsonParseError(msg) => write!(f, "Failed to parse metadata: {}", msg),
        }
    }
}

pub struct YtdlManager {
    semaphore: Arc<Semaphore>,
    url_regex: Regex,
    format_id_regex: Regex,
    stream_cache: Arc<RwLock<HashMap<String, CachedStreams>>>,
    info_cache: Arc<RwLock<HashMap<String, CachedVideoInfo>>>,
}

pub fn find_cookies_file() -> Option<PathBuf> {
    if let Ok(path_str) = std::env::var("COOKIES_FILE") {
        let p = PathBuf::from(path_str);
        if p.exists() {
            return Some(p);
        }
    }
    let candidates = [
        "/opt/ytdl-raw/cookies.txt",
        "/data/workspace/pipetube/cookies.txt",
        "/data/home/pipetube/cookies.txt",
        "cookies.txt",
    ];
    for c in candidates {
        let p = PathBuf::from(c);
        if p.exists() {
            return Some(p);
        }
    }
    None
}

impl YtdlManager {
    pub fn new(max_concurrency: usize) -> Self {
        let url_regex = Regex::new(
            r"^(https?://)?(www\.|m\.|music\.)?(youtube\.com/(watch\?.*v=|shorts/|embed/|v/|live/)|youtu\.be/)([a-zA-Z0-9_-]{11})",
        )
        .expect("Valid regex");

        let format_id_regex =
            Regex::new(r"^[a-zA-Z0-9_\-\.\+\[\]\/\=\^\:\,]+$").expect("Valid regex");

        let stream_cache: Arc<RwLock<HashMap<String, CachedStreams>>> =
            Arc::new(RwLock::new(HashMap::new()));
        let info_cache: Arc<RwLock<HashMap<String, CachedVideoInfo>>> =
            Arc::new(RwLock::new(HashMap::new()));

        // Background eviction task so caches never leak unbounded memory
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let sc = stream_cache.clone();
            let ic = info_cache.clone();
            handle.spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(300));
                loop {
                    interval.tick().await;
                    {
                        let mut map = sc.write().await;
                        map.retain(|_, v| v.cached_at.elapsed() < STREAM_CACHE_TTL);
                    }
                    {
                        let mut map = ic.write().await;
                        map.retain(|_, v| v.cached_at.elapsed() < INFO_CACHE_TTL);
                    }
                }
            });
        }

        Self {
            semaphore: Arc::new(Semaphore::new(max_concurrency)),
            url_regex,
            format_id_regex,
            stream_cache,
            info_cache,
        }
    }

    /// Strict validation of YouTube URL and extraction of clean canonical link
    pub fn validate_url(&self, raw_url: &str) -> Result<String, YtdlError> {
        let trimmed = raw_url.trim();
        if trimmed.is_empty() {
            return Err(YtdlError::InvalidUrl("URL cannot be empty.".to_string()));
        }

        if let Some(caps) = self.url_regex.captures(trimmed) {
            if let Some(video_id) = caps.get(5) {
                return Ok(format!(
                    "https://www.youtube.com/watch?v={}",
                    video_id.as_str()
                ));
            }
        }

        Err(YtdlError::InvalidUrl(
            "Please provide a valid YouTube video, Shorts, or YouTube Music link (e.g., https://youtu.be/ID or youtube.com/watch?v=ID).".to_string(),
        ))
    }

    /// Strict validation of requested format_id (prevents CLI flag injection)
    pub fn validate_format_id(&self, format_id: &str) -> Result<String, YtdlError> {
        let trimmed = format_id.trim();
        if trimmed.is_empty()
            || trimmed.len() > 64
            || trimmed.starts_with('-')
            || !self.format_id_regex.is_match(trimmed)
        {
            return Err(YtdlError::ProcessFailed {
                code: "INVALID_FORMAT_ID".to_string(),
                message: "Format identifier contains invalid characters.".to_string(),
            });
        }
        Ok(trimmed.to_string())
    }

    /// Look up cached format metadata `(ext, is_audio_only, is_video_only)` for a canonical URL
    pub async fn get_format_meta(
        &self,
        canonical_url: &str,
        format_id: &str,
    ) -> Option<(String, bool, bool)> {
        let cache = self.stream_cache.read().await;
        let entry = cache.get(canonical_url)?;
        if entry.cached_at.elapsed() >= STREAM_CACHE_TTL {
            return None;
        }
        if format_id == "best_audio" {
            let best = entry
                .best_audio_m4a
                .as_ref()
                .or(entry.best_audio_any.as_ref())?;
            return Some((best.ext.clone(), true, false));
        }
        let f = entry.formats.get(format_id)?;
        let out_ext = if f.is_audio_only {
            f.ext.clone()
        } else {
            "mp4".to_string()
        };
        Some((out_ext, f.is_audio_only, f.is_video_only))
    }

    /// Remove a URL from the stream cache (e.g., when an upstream CDN link expires early)
    pub async fn invalidate_stream_cache(&self, canonical_url: &str) {
        let mut cache = self.stream_cache.write().await;
        cache.remove(canonical_url);
    }

    /// Execute yt-dlp metadata extraction with concurrency & timeout protection
    pub async fn fetch_info(&self, raw_url: &str) -> Result<VideoInfo, YtdlError> {
        let canonical_url = self.validate_url(raw_url)?;
        self.fetch_info_internal(&canonical_url, false).await
    }

    async fn fetch_info_internal(
        &self,
        canonical_url: &str,
        bypass_cache: bool,
    ) -> Result<VideoInfo, YtdlError> {
        if !bypass_cache {
            let cache = self.info_cache.read().await;
            if let Some(cached) = cache.get(canonical_url) {
                if cached.cached_at.elapsed() < INFO_CACHE_TTL {
                    info!(
                        "Metadata cache HIT (0ms) for canonical URL: {}",
                        canonical_url
                    );
                    return Ok(cached.info.clone());
                }
            }
        }

        let _permit = tokio::time::timeout(Duration::from_secs(5), self.semaphore.acquire())
            .await
            .map_err(|_| YtdlError::ServerBusy)?
            .map_err(|_| YtdlError::ServerBusy)?;

        info!("Executing yt-dlp metadata dump for: {}", canonical_url);

        let _temp_cookies = create_temp_cookies_if_available();
        let mut child = Command::new("yt-dlp");
        child
            .arg("--dump-json")
            .arg("--no-playlist")
            .arg("--skip-download");

        configure_ytdlp_common_args(&mut child, _temp_cookies.as_ref());
        child.arg(canonical_url);
        child.kill_on_drop(true);

        let output = tokio::time::timeout(YTDLP_TIMEOUT, child.output())
            .await
            .map_err(|_| {
                warn!("yt-dlp timed out for: {}", canonical_url);
                YtdlError::ExecutionTimeout
            })?
            .map_err(|e| YtdlError::ProcessFailed {
                code: "SUBPROCESS_EXEC_ERROR".to_string(),
                message: format!("Failed to invoke yt-dlp: {}", e),
            })?;

        let stderr = String::from_utf8_lossy(&output.stderr);
        if !output.status.success() {
            error!("yt-dlp stderr: {}", stderr);
            return Err(self.map_stderr_to_error(&stderr));
        }

        if !stderr.trim().is_empty() {
            for line in stderr.lines() {
                if line.contains("WARNING:") {
                    warn!("yt-dlp warning: {}", line);
                }
            }
        }

        let raw_json: YtdlRawOutput = serde_json::from_slice(&output.stdout)
            .map_err(|e| YtdlError::JsonParseError(e.to_string()))?;

        // Populate stream cache with rich per-format metadata & best original audio tracks
        let cached_streams = build_cached_streams(&raw_json.formats);
        {
            let mut cache = self.stream_cache.write().await;
            if cache.len() >= MAX_CACHE_ENTRIES && !cache.contains_key(canonical_url) {
                cache.retain(|_, v| v.cached_at.elapsed() < STREAM_CACHE_TTL);
                if cache.len() >= MAX_CACHE_ENTRIES {
                    if let Some(oldest_key) = cache
                        .iter()
                        .min_by_key(|(_, v)| v.cached_at)
                        .map(|(k, _)| k.clone())
                    {
                        cache.remove(&oldest_key);
                    }
                }
            }
            cache.insert(canonical_url.to_string(), cached_streams);
        }

        let info = self.transform_raw_output(raw_json)?;

        {
            let mut cache = self.info_cache.write().await;
            if cache.len() >= MAX_CACHE_ENTRIES && !cache.contains_key(canonical_url) {
                cache.retain(|_, v| v.cached_at.elapsed() < INFO_CACHE_TTL);
                if cache.len() >= MAX_CACHE_ENTRIES {
                    if let Some(oldest_key) = cache
                        .iter()
                        .min_by_key(|(_, v)| v.cached_at)
                        .map(|(k, _)| k.clone())
                    {
                        cache.remove(&oldest_key);
                    }
                }
            }
            cache.insert(
                canonical_url.to_string(),
                CachedVideoInfo {
                    info: info.clone(),
                    cached_at: Instant::now(),
                },
            );
        }

        Ok(info)
    }

    /// Resolve the upstream stream(s) required to deliver a complete, playable download
    /// (single stream for audio or already-muxed video; paired video+audio for DASH video-only).
    pub async fn resolve_format_streams(
        &self,
        raw_url: &str,
        raw_format_id: &str,
        force_refresh: bool,
    ) -> Result<ResolvedStreams, YtdlError> {
        let canonical_url = self.validate_url(raw_url)?;
        let format_id = self.validate_format_id(raw_format_id)?;

        if !force_refresh {
            if let Some(resolved) = self.lookup_cached_streams(&canonical_url, &format_id).await {
                info!(
                    "Stream CDN cache HIT for URL: {}, Format: {}",
                    canonical_url, format_id
                );
                return Ok(resolved);
            }
        }

        // Refresh metadata & stream cache via a single `--dump-json` invocation
        self.fetch_info_internal(&canonical_url, true).await?;

        if let Some(resolved) = self.lookup_cached_streams(&canonical_url, &format_id).await {
            return Ok(resolved);
        }

        // Fallback for custom yt-dlp format selectors not listed as literal format IDs
        let fallback_url = self
            .resolve_stream_fallback(&canonical_url, &format_id)
            .await?;
        let is_hls = fallback_url.contains(".m3u8") || fallback_url.contains("manifest.googlevideo.com");
        let is_audio_only = format_id == "best_audio";
        Ok(ResolvedStreams::Single {
            url: fallback_url,
            ext: if is_audio_only {
                "m4a".to_string()
            } else {
                "mp4".to_string()
            },
            is_audio_only,
            is_hls,
        })
    }

    async fn lookup_cached_streams(
        &self,
        canonical_url: &str,
        format_id: &str,
    ) -> Option<ResolvedStreams> {
        let cache = self.stream_cache.read().await;
        let entry = cache.get(canonical_url)?;
        if entry.cached_at.elapsed() >= STREAM_CACHE_TTL {
            return None;
        }

        if format_id == "best_audio" {
            let best = entry
                .best_audio_m4a
                .as_ref()
                .or(entry.best_audio_any.as_ref())?;
            return Some(ResolvedStreams::Single {
                url: best.url.clone(),
                ext: best.ext.clone(),
                is_audio_only: true,
                is_hls: best.is_hls,
            });
        }

        let fmt = entry.formats.get(format_id)?;
        if fmt.is_video_only {
            if let Some(audio) = entry
                .best_audio_m4a
                .as_ref()
                .or(entry.best_audio_any.as_ref())
            {
                return Some(ResolvedStreams::MuxedPair {
                    video_url: fmt.url.clone(),
                    audio_url: audio.url.clone(),
                    ext: "mp4".to_string(),
                });
            }
        }

        Some(ResolvedStreams::Single {
            url: fmt.url.clone(),
            ext: if fmt.is_audio_only {
                fmt.ext.clone()
            } else {
                "mp4".to_string()
            },
            is_audio_only: fmt.is_audio_only,
            is_hls: fmt.is_hls,
        })
    }

    async fn resolve_stream_fallback(
        &self,
        canonical_url: &str,
        format_id: &str,
    ) -> Result<String, YtdlError> {
        let _permit = tokio::time::timeout(Duration::from_secs(5), self.semaphore.acquire())
            .await
            .map_err(|_| YtdlError::ServerBusy)?
            .map_err(|_| YtdlError::ServerBusy)?;

        info!(
            "Fallback resolving stream CDN for URL: {}, Format: {}",
            canonical_url, format_id
        );

        let effective_format = if format_id == "best_audio" {
            "bestaudio[ext=m4a]/ba[acodec^=mp4a]/ba"
        } else {
            format_id
        };

        let _temp_cookies = create_temp_cookies_if_available();
        let mut child = Command::new("yt-dlp");
        child
            .arg("-g")
            .arg("-f")
            .arg(effective_format)
            .arg("--no-playlist");

        configure_ytdlp_common_args(&mut child, _temp_cookies.as_ref());
        child.arg(canonical_url);
        child.kill_on_drop(true);

        let output = tokio::time::timeout(YTDLP_TIMEOUT, child.output())
            .await
            .map_err(|_| YtdlError::ExecutionTimeout)?
            .map_err(|e| YtdlError::ProcessFailed {
                code: "SUBPROCESS_EXEC_ERROR".to_string(),
                message: format!("Failed to invoke yt-dlp: {}", e),
            })?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            error!("yt-dlp resolve stderr: {}", stderr);
            return Err(self.map_stderr_to_error(&stderr));
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        let direct_url = stdout.lines().next().unwrap_or("").trim().to_string();

        if direct_url.is_empty() || !direct_url.starts_with("http") {
            return Err(YtdlError::ProcessFailed {
                code: "EMPTY_CDN_URL".to_string(),
                message: "Resolved stream returned an empty or invalid CDN URL.".to_string(),
            });
        }

        Ok(direct_url)
    }

    pub(crate) fn transform_raw_output(&self, raw: YtdlRawOutput) -> Result<VideoInfo, YtdlError> {
        let duration_secs = raw.duration.unwrap_or(0.0).round() as u64;
        let duration_formatted = format_duration(duration_secs);

        fn codec_rank(vcodec: &str) -> u8 {
            let vc = vcodec.to_lowercase();
            if vc.contains("avc") || vc.contains("h264") {
                3 // H.264: Universal hardware decode & player compatibility
            } else if vc.contains("vp09") || vc.contains("vp9") {
                2 // VP9: High definition / 4K UHD
            } else if vc.contains("av01") {
                1 // AV1
            } else {
                0
            }
        }

        let mut best_videos: HashMap<u32, (FormatOption, u8, u64, bool)> = HashMap::new();
        let mut audio_candidates: Vec<(FormatOption, (bool, i32, bool, i64, u64))> = Vec::new();

        for f in raw.formats {
            let protocol = f.protocol.unwrap_or_default();
            if protocol.contains("mhtml") {
                continue;
            }

            let format_id = match f.format_id {
                Some(id) if !id.is_empty() => id,
                _ => continue,
            };

            let ext = f.ext.unwrap_or_else(|| "mp4".to_string()).to_lowercase();
            let vcodec = f.vcodec.unwrap_or_else(|| "none".to_string());
            let acodec = f.acodec.unwrap_or_else(|| "none".to_string());

            let is_audio_only = vcodec == "none" && acodec != "none";
            let is_video_only = vcodec != "none" && acodec == "none";
            let is_muxed = vcodec != "none" && acodec != "none";

            if !is_audio_only && !is_video_only && !is_muxed {
                continue;
            }

            let filesize = f.filesize.or(f.filesize_approx);
            let filesize_formatted = format_filesize(filesize);
            let size_bytes = filesize.unwrap_or(0);
            let is_hls = protocol.contains("m3u8");

            if is_video_only || is_muxed {
                let tier = resolve_quality_tier(f.format_note.as_deref(), f.width, f.height);
                if tier < 144 {
                    continue;
                }

                let rank = codec_rank(&vcodec);
                let replace = match best_videos.get(&tier) {
                    None => true,
                    Some((_, _, _, prev_hls)) if *prev_hls && !is_hls => true,
                    Some((_, _, _, prev_hls)) if !*prev_hls && is_hls => false,
                    Some((_, prev_rank, _, _)) if rank > *prev_rank => true,
                    Some((_, prev_rank, prev_size, _))
                        if rank == *prev_rank && size_bytes > *prev_size =>
                    {
                        true
                    }
                    _ => false,
                };

                if replace {
                    let codec_name = match rank {
                        3 => "H.264",
                        2 => "VP9",
                        1 => "AV1",
                        _ => "MP4",
                    };

                    let format_note = if is_video_only {
                        format!("{}p [{} • Full Audio Muxed]", tier, codec_name)
                    } else {
                        format!("{}p [Direct Muxed]", tier)
                    };

                    let opt = FormatOption {
                        format_id,
                        ext: "mp4".to_string(),
                        resolution: format!("{}p", tier),
                        fps: f.fps.map(|v| v.round() as u32),
                        filesize,
                        filesize_formatted,
                        format_note,
                        is_audio_only: false,
                        is_video_only,
                        is_muxed: true, // Delivered fully muxed with audio via zero-disk pipe
                        quality_label: format!("{}p ({} + AUDIO)", tier, codec_name),
                    };
                    best_videos.insert(tier, (opt, rank, size_bytes, is_hls));
                }
            } else if is_audio_only {
                let abr = f.abr.unwrap_or(0.0);
                let is_drc = format_id.to_lowercase().contains("drc");
                let lang_pref = f.language_preference.unwrap_or(0);
                let score = (
                    !is_hls,
                    lang_pref,
                    !is_drc,
                    (abr * 100.0).round() as i64,
                    size_bytes,
                );

                let note_display = if abr >= 1.0 {
                    format!("{} • {:.0} kbps", ext.to_uppercase(), abr)
                } else {
                    f.format_note
                        .clone()
                        .unwrap_or_else(|| ext.to_uppercase())
                };

                let quality_label = if let Some(ref note) = f.format_note {
                    format!("AUDIO [{}]", note.to_uppercase())
                } else {
                    format!("AUDIO [{}]", ext.to_uppercase())
                };

                let opt = FormatOption {
                    format_id,
                    ext,
                    resolution: "Audio Only".to_string(),
                    fps: None,
                    filesize,
                    filesize_formatted,
                    format_note: note_display,
                    is_audio_only: true,
                    is_video_only: false,
                    is_muxed: false,
                    quality_label,
                };
                audio_candidates.push((opt, score));
            }
        }

        // Sort videos highest resolution first
        let mut sorted_tiers: Vec<u32> = best_videos.keys().cloned().collect();
        sorted_tiers.sort_by(|a, b| b.cmp(a));

        let mut options: Vec<FormatOption> = Vec::new();
        for tier in sorted_tiers {
            if let Some((opt, _, _, _)) = best_videos.remove(&tier) {
                options.push(opt);
            }
        }

        // Sort audio candidates highest quality first (non-HLS, original language, non-DRC, highest bitrate)
        audio_candidates.sort_by(|a, b| b.1.cmp(&a.1));

        let m4a_audio = audio_candidates
            .iter()
            .find(|(a, _)| a.ext == "m4a")
            .map(|(a, _)| a.clone());
        let other_audio = audio_candidates
            .iter()
            .find(|(a, _)| a.ext != "m4a")
            .map(|(a, _)| a.clone());

        if let Some(a) = m4a_audio {
            options.push(a);
        }
        if let Some(a) = other_audio {
            options.push(a);
        }

        Ok(VideoInfo {
            id: raw.id.unwrap_or_else(|| "unknown".to_string()),
            title: raw.title.unwrap_or_else(|| "Untitled Media".to_string()),
            thumbnail: raw.thumbnail.unwrap_or_default(),
            duration: duration_secs,
            duration_formatted,
            uploader: raw.uploader.unwrap_or_else(|| "Unknown Creator".to_string()),
            channel_url: raw.channel_url,
            view_count: raw.view_count,
            formats: options,
        })
    }

    fn map_stderr_to_error(&self, stderr: &str) -> YtdlError {
        let err_lower = stderr.to_lowercase();
        if err_lower.contains("cookies are no longer valid") {
            YtdlError::ProcessFailed {
                code: "COOKIES_EXPIRED".to_string(),
                message: "Server YouTube session cookies expired. Admin needs to refresh cookies."
                    .to_string(),
            }
        } else if err_lower.contains("private video") {
            YtdlError::ProcessFailed {
                code: "PRIVATE_VIDEO".to_string(),
                message: "This video is private and cannot be extracted.".to_string(),
            }
        } else if err_lower.contains("sign in to confirm your age")
            || err_lower.contains("age-restricted")
        {
            YtdlError::ProcessFailed {
                code: "AGE_RESTRICTED".to_string(),
                message: "This video is age-restricted and requires account verification."
                    .to_string(),
            }
        } else if err_lower.contains("video unavailable")
            || err_lower.contains("this video has been removed")
        {
            YtdlError::ProcessFailed {
                code: "VIDEO_UNAVAILABLE".to_string(),
                message: "Video is unavailable or has been removed from YouTube.".to_string(),
            }
        } else if err_lower.contains("not available in your country")
            || err_lower.contains("geo-restricted")
        {
            YtdlError::ProcessFailed {
                code: "GEO_RESTRICTED".to_string(),
                message: "This video is geo-restricted in the server's region.".to_string(),
            }
        } else if err_lower.contains("too many requests")
            || err_lower.contains("sign in to confirm")
            || err_lower.contains("bot")
            || err_lower.contains("captcha")
        {
            YtdlError::ProcessFailed {
                code: "UPSTREAM_RATE_LIMITED".to_string(),
                message: "YouTube upstream rate limit or bot check encountered. Retry in a few moments.".to_string(),
            }
        } else {
            let summary: String = stderr
                .lines()
                .find(|l| l.contains("ERROR:"))
                .or_else(|| stderr.lines().next())
                .unwrap_or("Unknown upstream error")
                .chars()
                .take(150)
                .collect();
            YtdlError::ProcessFailed {
                code: "YTDL_ERROR".to_string(),
                message: format!("Extraction error: {}", summary),
            }
        }
    }
}

fn create_temp_cookies_if_available() -> Option<TempCookieFile> {
    let src = find_cookies_file()?;
    match TempCookieFile::from_source(&src) {
        Ok(tmp) => Some(tmp),
        Err(e) => {
            warn!("Failed to create temporary cookie copy from {:?}: {}", src, e);
            None
        }
    }
}

fn configure_ytdlp_common_args(child: &mut Command, temp_cookies: Option<&TempCookieFile>) {
    child
        .arg("--extractor-args")
        .arg("youtubepot-bgutilhttp:base_url=http://127.0.0.1:4416")
        .arg("--js-runtimes")
        .arg("deno");

    let use_ipv4 = match std::env::var("IP_FAMILY") {
        Ok(val) => val.to_lowercase() != "ipv6",
        Err(_) => true,
    };
    if use_ipv4 {
        child.arg("--force-ipv4");
    } else {
        child.arg("--force-ipv6");
    }

    if let Ok(proxy) = std::env::var("YTDLP_PROXY") {
        let p = proxy.trim();
        if !p.is_empty() {
            child.arg("--proxy").arg(p);
        }
    }

    if let Some(cookie_tmp) = temp_cookies {
        child.arg("--cookies").arg(cookie_tmp.path());
    }
}

fn build_cached_streams(raw_formats: &[YtdlRawFormat]) -> CachedStreams {
    let mut formats = HashMap::new();
    let mut best_audio_m4a: Option<(CachedFormat, (bool, i32, bool, i64, u64))> = None;
    let mut best_audio_any: Option<(CachedFormat, (bool, i32, bool, i64, u64))> = None;

    for f in raw_formats {
        let protocol = f.protocol.as_deref().unwrap_or("");
        if protocol.contains("mhtml") {
            continue;
        }

        let (id, url) = match (&f.format_id, &f.url) {
            (Some(id), Some(u)) if !id.is_empty() && u.starts_with("http") => (id, u),
            _ => continue,
        };

        let vcodec = f.vcodec.as_deref().unwrap_or("none").to_lowercase();
        let acodec = f.acodec.as_deref().unwrap_or("none").to_lowercase();
        let ext = f.ext.as_deref().unwrap_or("mp4").to_lowercase();
        let is_audio_only = vcodec == "none" && acodec != "none";
        let is_video_only = vcodec != "none" && acodec == "none";
        let is_hls = protocol.contains("m3u8");

        let cached = CachedFormat {
            url: url.clone(),
            ext: ext.clone(),
            is_audio_only,
            is_video_only,
            is_hls,
        };
        formats.insert(id.clone(), cached.clone());

        if is_audio_only {
            let abr = f.abr.unwrap_or(0.0);
            let is_drc = id.to_lowercase().contains("drc");
            let lang_pref = f.language_preference.unwrap_or(0);
            let size_bytes = f.filesize.or(f.filesize_approx).unwrap_or(0);
            let score = (
                !is_hls,
                lang_pref,
                !is_drc,
                (abr * 100.0).round() as i64,
                size_bytes,
            );

            if ext == "m4a" || acodec.contains("mp4a") {
                if best_audio_m4a.as_ref().map_or(true, |(_, s)| score > *s) {
                    best_audio_m4a = Some((cached.clone(), score));
                }
            }
            if best_audio_any.as_ref().map_or(true, |(_, s)| score > *s) {
                best_audio_any = Some((cached, score));
            }
        }
    }

    CachedStreams {
        cached_at: Instant::now(),
        formats,
        best_audio_m4a: best_audio_m4a.map(|(f, _)| f),
        best_audio_any: best_audio_any.map(|(f, _)| f),
    }
}

/// Resolve the standard YouTube quality tier (e.g. 1080, 720, 480, 360) for
/// horizontal 16:9, vertical 9:16 Shorts, and ultrawide videos.
fn resolve_quality_tier(format_note: Option<&str>, width: Option<u32>, height: Option<u32>) -> u32 {
    if let Some(note) = format_note {
        let lower = note.to_lowercase();
        if let Some(p_idx) = lower.find('p') {
            let prefix = &lower[..p_idx];
            let digits: String = prefix
                .chars()
                .rev()
                .take_while(|c| c.is_ascii_digit())
                .collect::<String>()
                .chars()
                .rev()
                .collect();
            if let Ok(val) = digits.parse::<u32>() {
                if (144..=4320).contains(&val) {
                    return val;
                }
            }
        }
    }
    match (width, height) {
        (Some(w), Some(h)) if w > 0 && h > 0 => w.min(h),
        (_, Some(h)) => h,
        _ => 0,
    }
}

fn format_duration(seconds: u64) -> String {
    let hours = seconds / 3600;
    let minutes = (seconds % 3600) / 60;
    let secs = seconds % 60;
    if hours > 0 {
        format!("{:02}:{:02}:{:02}", hours, minutes, secs)
    } else {
        format!("{:02}:{:02}", minutes, secs)
    }
}

fn format_filesize(bytes: Option<u64>) -> String {
    match bytes {
        Some(b) if b >= 1_073_741_824 => format!("{:.1} GB", b as f64 / 1_073_741_824.0),
        Some(b) if b >= 1_048_576 => format!("{:.1} MB", b as f64 / 1_048_576.0),
        Some(b) if b >= 1024 => format!("{:.0} KB", b as f64 / 1024.0),
        Some(b) => format!("{} B", b),
        None => "Dynamic".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_url_variants() {
        let mgr = YtdlManager::new(2);
        assert_eq!(
            mgr.validate_url("https://www.youtube.com/watch?v=jNQXAC9IVRw").unwrap(),
            "https://www.youtube.com/watch?v=jNQXAC9IVRw"
        );
        assert_eq!(
            mgr.validate_url("https://youtube.com/shorts/oBJimny371g?si=VhXvS6KDBKvNx55h").unwrap(),
            "https://www.youtube.com/watch?v=oBJimny371g"
        );
        assert_eq!(
            mgr.validate_url("https://music.youtube.com/watch?v=jNQXAC9IVRw").unwrap(),
            "https://www.youtube.com/watch?v=jNQXAC9IVRw"
        );
        assert_eq!(
            mgr.validate_url("https://youtu.be/jNQXAC9IVRw").unwrap(),
            "https://www.youtube.com/watch?v=jNQXAC9IVRw"
        );
        assert!(mgr.validate_url("https://evil-youtu.be/jNQXAC9IVRw").is_err());
        assert!(mgr.validate_url("--exec=id").is_err());
    }

    #[test]
    fn test_validate_format_id_blocks_flag_injection() {
        let mgr = YtdlManager::new(2);
        assert_eq!(mgr.validate_format_id("137").unwrap(), "137");
        assert_eq!(mgr.validate_format_id("140-1").unwrap(), "140-1");
        assert_eq!(mgr.validate_format_id("best_audio").unwrap(), "best_audio");
        assert!(mgr.validate_format_id("-exec").is_err());
        assert!(mgr.validate_format_id("--cookies=/etc/passwd").is_err());
        assert!(mgr.validate_format_id("137; rm -rf /").is_err());
        assert!(mgr.validate_format_id("").is_err());
    }

    #[test]
    fn test_transform_selects_highest_bitrate_original_audio_and_shorts_tier() {
        let mgr = YtdlManager::new(2);
        let raw = YtdlRawOutput {
            id: Some("oBJimny371g".into()),
            title: Some("Short Test".into()),
            thumbnail: Some("https://i.ytimg.com/vi/oBJimny371g/hqdefault.jpg".into()),
            duration: Some(45.0),
            uploader: Some("Creator".into()),
            channel_url: None,
            view_count: Some(100),
            formats: vec![
                YtdlRawFormat {
                    format_id: Some("139".into()),
                    ext: Some("m4a".into()),
                    width: None,
                    height: None,
                    fps: None,
                    filesize: Some(300_000),
                    filesize_approx: None,
                    format_note: Some("low".into()),
                    vcodec: Some("none".into()),
                    acodec: Some("mp4a.40.5".into()),
                    protocol: Some("https".into()),
                    url: Some("https://rr1.googlevideo.com/a139".into()),
                    abr: Some(48.0),
                    language_preference: Some(10),
                },
                YtdlRawFormat {
                    format_id: Some("140-0".into()),
                    ext: Some("m4a".into()),
                    width: None,
                    height: None,
                    fps: None,
                    filesize: Some(900_000),
                    filesize_approx: None,
                    format_note: Some("English (US), medium".into()),
                    vcodec: Some("none".into()),
                    acodec: Some("mp4a.40.2".into()),
                    protocol: Some("https".into()),
                    url: Some("https://rr1.googlevideo.com/a140_en".into()),
                    abr: Some(129.5),
                    language_preference: Some(-1),
                },
                YtdlRawFormat {
                    format_id: Some("140-drc".into()),
                    ext: Some("m4a".into()),
                    width: None,
                    height: None,
                    fps: None,
                    filesize: Some(900_000),
                    filesize_approx: None,
                    format_note: Some("Indonesian original (default), medium, DRC".into()),
                    vcodec: Some("none".into()),
                    acodec: Some("mp4a.40.2".into()),
                    protocol: Some("https".into()),
                    url: Some("https://rr1.googlevideo.com/a140_drc".into()),
                    abr: Some(129.5),
                    language_preference: Some(10),
                },
                YtdlRawFormat {
                    format_id: Some("140-1".into()),
                    ext: Some("m4a".into()),
                    width: None,
                    height: None,
                    fps: None,
                    filesize: Some(900_000),
                    filesize_approx: None,
                    format_note: Some("Indonesian original (default), medium".into()),
                    vcodec: Some("none".into()),
                    acodec: Some("mp4a.40.2".into()),
                    protocol: Some("https".into()),
                    url: Some("https://rr1.googlevideo.com/a140_orig".into()),
                    abr: Some(129.5),
                    language_preference: Some(10),
                },
                YtdlRawFormat {
                    format_id: Some("249".into()),
                    ext: Some("webm".into()),
                    width: None,
                    height: None,
                    fps: None,
                    filesize: Some(350_000),
                    filesize_approx: None,
                    format_note: Some("low".into()),
                    vcodec: Some("none".into()),
                    acodec: Some("opus".into()),
                    protocol: Some("https".into()),
                    url: Some("https://rr1.googlevideo.com/a249".into()),
                    abr: Some(50.0),
                    language_preference: Some(10),
                },
                YtdlRawFormat {
                    format_id: Some("251-1".into()),
                    ext: Some("webm".into()),
                    width: None,
                    height: None,
                    fps: None,
                    filesize: Some(1_000_000),
                    filesize_approx: None,
                    format_note: Some("Indonesian original (default), medium".into()),
                    vcodec: Some("none".into()),
                    acodec: Some("opus".into()),
                    protocol: Some("https".into()),
                    url: Some("https://rr1.googlevideo.com/a251_orig".into()),
                    abr: Some(140.7),
                    language_preference: Some(10),
                },
                YtdlRawFormat {
                    format_id: Some("137".into()),
                    ext: Some("mp4".into()),
                    width: Some(1080),
                    height: Some(1920),
                    fps: Some(30.0),
                    filesize: Some(10_000_000),
                    filesize_approx: None,
                    format_note: Some("1080p".into()),
                    vcodec: Some("avc1.640028".into()),
                    acodec: Some("none".into()),
                    protocol: Some("https".into()),
                    url: Some("https://rr1.googlevideo.com/v137".into()),
                    abr: None,
                    language_preference: None,
                },
            ],
        };

        let info = mgr.transform_raw_output(raw).unwrap();
        let vid = info.formats.iter().find(|f| !f.is_audio_only).unwrap();
        assert_eq!(vid.resolution, "1080p");
        assert_eq!(vid.format_id, "137");

        let audios: Vec<&FormatOption> = info.formats.iter().filter(|f| f.is_audio_only).collect();
        assert_eq!(audios.len(), 2);
        assert_eq!(audios[0].format_id, "140-1");
        assert_eq!(audios[1].format_id, "251-1");
    }
}
