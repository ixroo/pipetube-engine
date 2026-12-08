use crate::models::{
    ApiResponse, InfoRequest, ProxyQuery, ResolveRequest, ResolveResponse, VideoInfo,
};
use crate::rate_limiter::RateLimiter;
use crate::ytdl::{ResolvedStreams, YtdlError, YtdlManager};
use axum::{
    body::{Body, Bytes},
    extract::{Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use futures_util::{stream, Stream, StreamExt};
use percent_encoding::{utf8_percent_encode, AsciiSet, CONTROLS, NON_ALPHANUMERIC};
use reqwest::Client;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::process::{Child, ChildStdout, Command};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::io::ReaderStream;
use tracing::{error, info, warn};
use url::Url;

const UPSTREAM_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36";
/// ~9.5 MB Range window bypasses YouTube's single-request realtime throttling on googlevideo.com
const CDN_CHUNK_SIZE: u64 = 9_500_000;

/// RFC 5987 attr-char encoding set (keep ALPHA / DIGIT / safe punctuation unescaped)
const RFC5987_ENCODE_SET: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'%')
    .add(b'\'')
    .add(b'(')
    .add(b')')
    .add(b'*')
    .add(b',')
    .add(b'/')
    .add(b':')
    .add(b';')
    .add(b'<')
    .add(b'=')
    .add(b'>')
    .add(b'?')
    .add(b'@')
    .add(b'[')
    .add(b'\\')
    .add(b']')
    .add(b'{')
    .add(b'}');

#[derive(Clone)]
pub struct AppState {
    pub ytdl: Arc<YtdlManager>,
    pub rate_limiter: Arc<RateLimiter>,
    pub http_client: Client,
    pub mux_semaphore: Arc<Semaphore>,
    pub internal_relay_addr: std::net::SocketAddr,
    pub internal_relay_secret: String,
}

#[derive(Debug, serde::Deserialize)]
pub struct InternalRelayQuery {
    pub url: String,
    pub secret: String,
}

/// Loopback-only endpoint used exclusively by local FFmpeg child processes
/// to pull `googlevideo.com` streams via 9.5 MB chunked Range requests at full line speed.
pub async fn internal_chunked_relay(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<InternalRelayQuery>,
) -> Response {
    if query.secret != state.internal_relay_secret {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !is_authorized_cdn_str(&query.url) {
        return StatusCode::FORBIDDEN.into_response();
    }

    match proxy_single_upstream(
        &state.http_client,
        &headers,
        &query.url,
        "stream.bin",
        "application/octet-stream",
        None,
        false,
    )
    .await
    {
        Ok(resp) => resp,
        Err(e) => upstream_error_response(e),
    }
}

/// Stream wrapper that keeps the FFmpeg child process and concurrency permit
/// alive for the exact lifetime of the HTTP response body, and immediately
/// terminates FFmpeg (`kill_on_drop(true)`) if the client disconnects.
struct ChildStdoutStream {
    _child: Child,
    _permit: OwnedSemaphorePermit,
    inner: ReaderStream<ChildStdout>,
}

impl Stream for ChildStdoutStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

/// Handler for POST /api/info
pub async fn get_video_info(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<InfoRequest>,
) -> Result<Json<ApiResponse<VideoInfo>>, (StatusCode, Json<ApiResponse<()>>)> {
    let client_ip = RateLimiter::extract_ip(&headers);
    if let Err((status, msg)) = state.rate_limiter.check(client_ip).await {
        return Err((status, Json(ApiResponse::err("RATE_LIMITED", msg))));
    }

    match state.ytdl.fetch_info(&payload.url).await {
        Ok(info) => Ok(Json(ApiResponse::ok(info))),
        Err(err) => {
            let (status, code, message) = map_ytdl_error(err);
            Err((status, Json(ApiResponse::err(code, message))))
        }
    }
}

/// Handler for POST /api/resolve
pub async fn resolve_format(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<ResolveRequest>,
) -> Result<Json<ApiResponse<ResolveResponse>>, (StatusCode, Json<ApiResponse<()>>)> {
    let client_ip = RateLimiter::extract_ip(&headers);
    if let Err((status, msg)) = state.rate_limiter.check(client_ip).await {
        return Err((status, Json(ApiResponse::err("RATE_LIMITED", msg))));
    }

    let canonical_url = match state.ytdl.validate_url(&payload.url) {
        Ok(u) => u,
        Err(_) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ApiResponse::err("INVALID_URL", "Invalid YouTube video URL.")),
            ));
        }
    };

    let format_id = match state.ytdl.validate_format_id(&payload.format_id) {
        Ok(f) => f,
        Err(_) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ApiResponse::err("INVALID_FORMAT_ID", "Invalid format ID.")),
            ));
        }
    };

    // Pre-resolve stream(s) so any extraction error surfaces cleanly as JSON before download begins,
    // and so the subsequent /api/proxy request hits the warm in-memory stream cache in 0ms.
    let resolved = match state
        .ytdl
        .resolve_format_streams(&canonical_url, &format_id, false)
        .await
    {
        Ok(r) => r,
        Err(err) => {
            let (status, code, message) = map_ytdl_error(err);
            return Err((status, Json(ApiResponse::err(code, message))));
        }
    };

    let (ext, is_audio) = match &resolved {
        ResolvedStreams::Single {
            ext, is_audio_only, ..
        } => (ext.as_str(), *is_audio_only),
        ResolvedStreams::MuxedPair { ext, .. } => (ext.as_str(), false),
    };

    let filename = build_download_filename(payload.title.as_deref(), ext);
    let encoded_canonical = utf8_percent_encode(&canonical_url, NON_ALPHANUMERIC).to_string();
    let encoded_fid = utf8_percent_encode(&format_id, NON_ALPHANUMERIC).to_string();
    let encoded_name = utf8_percent_encode(&filename, NON_ALPHANUMERIC).to_string();
    let audio_param = if is_audio { "&audio=1" } else { "" };

    // Always route downloads through same-origin /api/proxy so all IPv4/IPv6 users
    // avoid YouTube's IP-locked CDN 403 errors and receive fully muxed video+audio.
    let proxy_url = format!(
        "/api/proxy?url={}&format_id={}{}&filename={}",
        encoded_canonical, encoded_fid, audio_param, encoded_name
    );

    Ok(Json(ApiResponse::ok(ResolveResponse {
        direct_url: proxy_url.clone(),
        proxy_url,
        format_id,
        filename,
    })))
}

/// Handler for GET /api/proxy (Zero-disk async byte pipe & on-the-fly FFmpeg stream muxer)
pub async fn stream_proxy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<ProxyQuery>,
) -> Response {
    let client_ip = RateLimiter::extract_ip(&headers);
    if let Err((status, msg)) = state.rate_limiter.check(client_ip).await {
        return (status, Json(ApiResponse::<()>::err("RATE_LIMITED", msg))).into_response();
    }

    let safe_token = sanitize_download_token(query.token.as_deref());

    // Mode A: Format-based server-side proxy & live muxing (canonical PipeTube flow)
    if let Some(ref raw_fid) = query.format_id {
        let canonical_url = match state.ytdl.validate_url(&query.url) {
            Ok(u) => u,
            Err(_) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiResponse::<()>::err(
                        "INVALID_URL",
                        "Invalid YouTube video URL.",
                    )),
                )
                    .into_response();
            }
        };

        let fid = match state.ytdl.validate_format_id(raw_fid) {
            Ok(f) => f,
            Err(_) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiResponse::<()>::err(
                        "INVALID_FORMAT_ID",
                        "Format identifier is invalid.",
                    )),
                )
                    .into_response();
            }
        };

        let is_audio_hint = query.audio.as_deref() == Some("1");
        let cached_meta = state.ytdl.get_format_meta(&canonical_url, &fid).await;

        for attempt in 0..2 {
            let force_refresh = attempt > 0;
            let resolved = match state
                .ytdl
                .resolve_format_streams(&canonical_url, &fid, force_refresh)
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    let (status, code, message) = map_ytdl_error(e);
                    return (status, Json(ApiResponse::<()>::err(code, message))).into_response();
                }
            };

            match resolved {
                ResolvedStreams::Single {
                    url,
                    ext,
                    is_audio_only,
                    is_hls,
                } => {
                    if !is_authorized_cdn_str(&url) {
                        warn!("SSRF check rejected resolved stream URL for format {}", fid);
                        return (
                            StatusCode::FORBIDDEN,
                            Json(ApiResponse::<()>::err(
                                "SSRF_DENIED",
                                "Resolved destination is not an authorized video CDN.",
                            )),
                        )
                            .into_response();
                    }

                    let final_ext = if is_audio_only || is_audio_hint {
                        ext.as_str()
                    } else {
                        "mp4"
                    };
                    let filename = ensure_filename_ext(query.filename.as_deref(), final_ext);

                    if is_hls {
                        match spawn_ffmpeg_single_remux(
                            &state,
                            &url,
                            final_ext,
                            is_audio_only,
                            &filename,
                            safe_token.as_deref(),
                        )
                        .await
                        {
                            Ok(resp) => return resp,
                            Err(MuxStartError::Retryable) if attempt == 0 => {
                                warn!("HLS remux yielded empty stream; refreshing CDN cache");
                                state.ytdl.invalidate_stream_cache(&canonical_url).await;
                                continue;
                            }
                            Err(e) => return mux_error_response(e),
                        }
                    }

                    let fallback_ct = content_type_for_ext(final_ext, is_audio_only);
                    match proxy_single_upstream(
                        &state.http_client,
                        &headers,
                        &url,
                        &filename,
                        fallback_ct,
                        safe_token.as_deref(),
                        true,
                    )
                    .await
                    {
                        Ok(resp) => return resp,
                        Err(UpstreamProxyError::ExpiredOrDenied) if attempt == 0 => {
                            warn!(
                                "Upstream CDN rejected cached URL for {} ({}); refreshing cache once",
                                canonical_url, fid
                            );
                            state.ytdl.invalidate_stream_cache(&canonical_url).await;
                            continue;
                        }
                        Err(e) => return upstream_error_response(e),
                    }
                }
                ResolvedStreams::MuxedPair {
                    video_url,
                    audio_url,
                    ext,
                } => {
                    if !is_authorized_cdn_str(&video_url) || !is_authorized_cdn_str(&audio_url) {
                        warn!("SSRF check rejected resolved mux stream URLs for format {}", fid);
                        return (
                            StatusCode::FORBIDDEN,
                            Json(ApiResponse::<()>::err(
                                "SSRF_DENIED",
                                "Resolved destination is not an authorized video CDN.",
                            )),
                        )
                            .into_response();
                    }

                    let _ = cached_meta; // metadata already reflected in resolved stream
                    let filename = ensure_filename_ext(query.filename.as_deref(), &ext);

                    match spawn_ffmpeg_mux_stream(
                        &state,
                        &video_url,
                        &audio_url,
                        &filename,
                        safe_token.as_deref(),
                    )
                    .await
                    {
                        Ok(resp) => return resp,
                        Err(MuxStartError::Retryable) if attempt == 0 => {
                            warn!(
                                "FFmpeg mux produced 0 bytes for {} ({}); refreshing CDN cache once",
                                canonical_url, fid
                            );
                            state.ytdl.invalidate_stream_cache(&canonical_url).await;
                            continue;
                        }
                        Err(e) => return mux_error_response(e),
                    }
                }
            }
        }

        return (
            StatusCode::BAD_GATEWAY,
            Json(ApiResponse::<()>::err(
                "CDN_EXPIRED",
                "Upstream CDN link expired. Please try again.",
            )),
        )
            .into_response();
    }

    // Mode B: Raw CDN URL proxy (strictly locked to googlevideo.com over HTTP/HTTPS, no open redirects)
    let target_url = match Url::parse(&query.url) {
        Ok(u) => u,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiResponse::<()>::err(
                    "INVALID_PROXY_URL",
                    "Supplied URL is malformed.",
                )),
            )
                .into_response();
        }
    };

    if !is_authorized_cdn_url(&target_url) {
        warn!(
            "SSRF attempt blocked for scheme={} host={}",
            target_url.scheme(),
            target_url.host_str().unwrap_or("")
        );
        return (
            StatusCode::FORBIDDEN,
            Json(ApiResponse::<()>::err(
                "SSRF_DENIED",
                "Destination is not an authorized video streaming CDN.",
            )),
        )
            .into_response();
    }

    let fallback_ext = if query.audio.as_deref() == Some("1") {
        "m4a"
    } else {
        "mp4"
    };
    let filename = ensure_filename_ext(query.filename.as_deref(), fallback_ext);
    let fallback_ct = content_type_for_ext(fallback_ext, query.audio.as_deref() == Some("1"));

    match proxy_single_upstream(
        &state.http_client,
        &headers,
        target_url.as_str(),
        &filename,
        fallback_ct,
        safe_token.as_deref(),
        true,
    )
    .await
    {
        Ok(resp) => resp,
        Err(e) => upstream_error_response(e),
    }
}

enum UpstreamProxyError {
    ConnectFailed,
    ExpiredOrDenied,
    BuildFailed(String),
}

async fn proxy_single_upstream(
    http_client: &Client,
    client_headers: &HeaderMap,
    cdn_url: &str,
    filename: &str,
    fallback_content_type: &'static str,
    safe_token: Option<&str>,
    as_attachment: bool,
) -> Result<Response, UpstreamProxyError> {
    let host = Url::parse(cdn_url)
        .ok()
        .and_then(|u| u.host_str().map(|h| h.to_string()))
        .unwrap_or_default();
    info!("Streaming chunked async proxy connection for CDN target: {}", host);

    let parsed_range = client_headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_byte_range);

    let (req_start, req_end_opt, is_client_range) = match parsed_range {
        Some((start, end_opt)) => (start, end_opt, true),
        None => (0u64, None, false),
    };

    // Cap the first upstream Range window to CDN_CHUNK_SIZE to bypass YouTube's single-GET throttling
    let first_end = match req_end_opt {
        Some(e) if e >= req_start => e.min(req_start.saturating_add(CDN_CHUNK_SIZE - 1)),
        _ => req_start.saturating_add(CDN_CHUNK_SIZE - 1),
    };
    let first_range_header = format!("bytes={}-{}", req_start, first_end);

    let mut upstream_res = http_client
        .get(cdn_url)
        .header(header::USER_AGENT, UPSTREAM_UA)
        .header(header::RANGE, &first_range_header)
        .send()
        .await
        .map_err(|e| {
            error!("Upstream CDN connection error: {}", e);
            UpstreamProxyError::ConnectFailed
        })?;

    // Fallback once without Range if upstream rejected Range with 416 on a non-ranged client request
    if upstream_res.status() == StatusCode::RANGE_NOT_SATISFIABLE && !is_client_range {
        upstream_res = http_client
            .get(cdn_url)
            .header(header::USER_AGENT, UPSTREAM_UA)
            .send()
            .await
            .map_err(|e| {
                error!("Upstream CDN fallback connection error: {}", e);
                UpstreamProxyError::ConnectFailed
            })?;
    }

    if !upstream_res.status().is_success() {
        warn!(
            "Upstream CDN returned non-success status: {}",
            upstream_res.status()
        );
        return Err(UpstreamProxyError::ExpiredOrDenied);
    }

    let content_type = upstream_res
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .filter(|ct| !ct.is_empty() && !ct.contains("octet-stream"))
        .unwrap_or(fallback_content_type)
        .to_string();

    let upstream_status = upstream_res.status();
    let parsed_cr = upstream_res
        .headers()
        .get(header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_content_range);

    let mut response_builder = Response::builder()
        .header(header::CONTENT_TYPE, content_type)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CACHE_CONTROL, "no-store, no-cache, must-revalidate");

    if as_attachment {
        response_builder =
            response_builder.header(header::CONTENT_DISPOSITION, build_content_disposition(filename));
    }
    if let Some(token) = safe_token {
        response_builder = response_builder.header(
            header::SET_COOKIE,
            format!("dl_token_{}=1; Path=/; SameSite=Lax", token),
        );
    }

    // If upstream honored 206 with Content-Range, chain remaining 9.5MB chunks seamlessly
    if upstream_status == StatusCode::PARTIAL_CONTENT {
        if let Some((cr_start, cr_end, total_size)) = parsed_cr {
            let target_end = match req_end_opt {
                Some(e) if total_size > 0 => e.min(total_size - 1),
                _ if total_size > 0 => total_size - 1,
                _ => cr_end,
            };
            let total_response_len = target_end.saturating_sub(cr_start).saturating_add(1);

            if is_client_range {
                response_builder = response_builder
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(
                        header::CONTENT_RANGE,
                        format!("bytes {}-{}/{}", cr_start, target_end, total_size),
                    )
                    .header(header::CONTENT_LENGTH, total_response_len.to_string());
            } else {
                response_builder = response_builder
                    .status(StatusCode::OK)
                    .header(header::CONTENT_LENGTH, total_size.to_string());
            }

            let first_stream = upstream_res.bytes_stream().map(|res| {
                res.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
            });

            let next_offset = cr_end.saturating_add(1);
            if next_offset <= target_end {
                let client_clone = http_client.clone();
                let url_owned = cdn_url.to_string();
                let remaining = stream::unfold(
                    (client_clone, url_owned, next_offset, target_end),
                    |(client, url, offset, end_inclusive)| async move {
                        if offset > end_inclusive {
                            return None;
                        }
                        let chunk_end = offset
                            .saturating_add(CDN_CHUNK_SIZE - 1)
                            .min(end_inclusive);
                        let range_hdr = format!("bytes={}-{}", offset, chunk_end);
                        let next_off = chunk_end.saturating_add(1);

                        let res = client
                            .get(&url)
                            .header(header::USER_AGENT, UPSTREAM_UA)
                            .header(header::RANGE, &range_hdr)
                            .send()
                            .await;

                        match res {
                            Ok(r) if r.status().is_success() => {
                                let s = r.bytes_stream().map(|item| {
                                    item.map_err(|e| {
                                        std::io::Error::new(std::io::ErrorKind::Other, e)
                                    })
                                });
                                Some((s, (client, url, next_off, end_inclusive)))
                            }
                            Ok(r) => {
                                warn!("Upstream chunked fetch failed with status {}", r.status());
                                None
                            }
                            Err(e) => {
                                warn!("Upstream chunked fetch error: {}", e);
                                None
                            }
                        }
                    },
                )
                .flatten();

                let body = Body::from_stream(first_stream.chain(remaining));
                return response_builder
                    .body(body)
                    .map_err(|e| UpstreamProxyError::BuildFailed(e.to_string()));
            } else {
                let body = Body::from_stream(first_stream);
                return response_builder
                    .body(body)
                    .map_err(|e| UpstreamProxyError::BuildFailed(e.to_string()));
            }
        }
    }

    // Standard single-response passthrough when upstream returned 200 OK
    let content_length = upstream_res.headers().get(header::CONTENT_LENGTH).cloned();
    let content_range = upstream_res.headers().get(header::CONTENT_RANGE).cloned();
    response_builder = response_builder.status(if upstream_status == StatusCode::PARTIAL_CONTENT {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    });
    if let Some(cl) = content_length {
        response_builder = response_builder.header(header::CONTENT_LENGTH, cl);
    }
    if let Some(cr) = content_range {
        response_builder = response_builder.header(header::CONTENT_RANGE, cr);
    }

    let body = Body::from_stream(upstream_res.bytes_stream());
    response_builder
        .body(body)
        .map_err(|e| UpstreamProxyError::BuildFailed(e.to_string()))
}

fn parse_byte_range(header_val: &str) -> Option<(u64, Option<u64>)> {
    let spec = header_val.trim().strip_prefix("bytes=")?;
    if spec.contains(',') {
        return None;
    }
    let (start_s, end_s) = spec.split_once('-')?;
    let start = start_s.trim().parse::<u64>().ok()?;
    let end = if end_s.trim().is_empty() {
        None
    } else {
        Some(end_s.trim().parse::<u64>().ok()?)
    };
    Some((start, end))
}

fn parse_content_range(header_val: &str) -> Option<(u64, u64, u64)> {
    // Format: "bytes 0-9499999/28108380"
    let spec = header_val.trim().strip_prefix("bytes ")?;
    let (range_part, total_part) = spec.split_once('/')?;
    let (start_s, end_s) = range_part.split_once('-')?;
    let start = start_s.trim().parse::<u64>().ok()?;
    let end = end_s.trim().parse::<u64>().ok()?;
    let total = total_part.trim().parse::<u64>().ok()?;
    Some((start, end, total))
}

fn upstream_error_response(err: UpstreamProxyError) -> Response {
    match err {
        UpstreamProxyError::ConnectFailed => (
            StatusCode::BAD_GATEWAY,
            Json(ApiResponse::<()>::err(
                "UPSTREAM_GATEWAY_ERROR",
                "Failed to connect to media CDN.",
            )),
        )
            .into_response(),
        UpstreamProxyError::ExpiredOrDenied => (
            StatusCode::BAD_GATEWAY,
            Json(ApiResponse::<()>::err(
                "CDN_EXPIRED",
                "Upstream CDN link expired or access denied. Please re-resolve the format.",
            )),
        )
            .into_response(),
        UpstreamProxyError::BuildFailed(msg) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiResponse::<()>::err("STREAM_BUILD_ERROR", msg)),
        )
            .into_response(),
    }
}

enum MuxStartError {
    Busy,
    SpawnFailed(String),
    Timeout,
    Retryable,
    BuildFailed(String),
}

async fn spawn_ffmpeg_mux_stream(
    state: &AppState,
    video_url: &str,
    audio_url: &str,
    filename: &str,
    safe_token: Option<&str>,
) -> Result<Response, MuxStartError> {
    let permit = tokio::time::timeout(
        Duration::from_secs(10),
        state.mux_semaphore.clone().acquire_owned(),
    )
    .await
    .map_err(|_| MuxStartError::Busy)?
    .map_err(|_| MuxStartError::Busy)?;

    info!("Starting zero-disk FFmpeg live mux stream for {}", filename);

    // Feed FFmpeg via our local chunked-Range loopback relay so Google CDN serves at full speed (~20-50 MB/s)
    let relay_video = format!(
        "http://{}/internal/stream?secret={}&url={}",
        state.internal_relay_addr,
        state.internal_relay_secret,
        utf8_percent_encode(video_url, NON_ALPHANUMERIC)
    );
    let relay_audio = format!(
        "http://{}/internal/stream?secret={}&url={}",
        state.internal_relay_addr,
        state.internal_relay_secret,
        utf8_percent_encode(audio_url, NON_ALPHANUMERIC)
    );

    let mut cmd = Command::new("ffmpeg");
    cmd.args([
        "-hide_banner",
        "-loglevel",
        "error",
        "-i",
        &relay_video,
        "-i",
        &relay_audio,
        "-map",
        "0:v:0",
        "-map",
        "1:a:0",
        "-c",
        "copy",
        "-movflags",
        "frag_keyframe+empty_moov+default_base_moof",
        "-f",
        "mp4",
        "pipe:1",
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .kill_on_drop(true);

    start_ffmpeg_response(cmd, permit, "video/mp4", filename, safe_token).await
}

async fn spawn_ffmpeg_single_remux(
    state: &AppState,
    media_url: &str,
    ext: &str,
    is_audio_only: bool,
    filename: &str,
    safe_token: Option<&str>,
) -> Result<Response, MuxStartError> {
    let permit = tokio::time::timeout(
        Duration::from_secs(10),
        state.mux_semaphore.clone().acquire_owned(),
    )
    .await
    .map_err(|_| MuxStartError::Busy)?
    .map_err(|_| MuxStartError::Busy)?;

    info!("Starting zero-disk FFmpeg HLS remux stream for {}", filename);

    let mut cmd = Command::new("ffmpeg");
    cmd.args([
        "-hide_banner",
        "-loglevel",
        "error",
        "-reconnect",
        "1",
        "-reconnect_streamed",
        "1",
        "-reconnect_delay_max",
        "5",
        "-user_agent",
        UPSTREAM_UA,
        "-i",
        media_url,
        "-c",
        "copy",
        "-movflags",
        "frag_keyframe+empty_moov+default_base_moof",
        "-f",
        "mp4",
        "pipe:1",
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .kill_on_drop(true);

    let content_type = content_type_for_ext(ext, is_audio_only);
    start_ffmpeg_response(cmd, permit, content_type, filename, safe_token).await
}

async fn start_ffmpeg_response(
    mut cmd: Command,
    permit: OwnedSemaphorePermit,
    content_type: &'static str,
    filename: &str,
    safe_token: Option<&str>,
) -> Result<Response, MuxStartError> {
    let mut child = cmd
        .spawn()
        .map_err(|e| MuxStartError::SpawnFailed(e.to_string()))?;

    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| MuxStartError::SpawnFailed("Failed to capture FFmpeg stdout".into()))?;

    // Drain stderr asynchronously so FFmpeg never blocks on a full stderr pipe
    let stderr_task = child.stderr.take().map(|mut err_pipe| {
        tokio::spawn(async move {
            let mut buf = Vec::with_capacity(2048);
            let mut tmp = [0u8; 1024];
            while let Ok(n) = err_pipe.read(&mut tmp).await {
                if n == 0 {
                    break;
                }
                if buf.len() < 4096 {
                    let take = (4096 - buf.len()).min(n);
                    buf.extend_from_slice(&tmp[..take]);
                }
            }
            String::from_utf8_lossy(&buf).to_string()
        })
    });

    // Wait for the first non-empty chunk before committing HTTP 200 OK
    let mut first_buf = vec![0u8; 65536];
    let first_n = tokio::time::timeout(Duration::from_secs(20), stdout.read(&mut first_buf))
        .await
        .map_err(|_| {
            warn!("FFmpeg timed out waiting for initial muxed bytes");
            MuxStartError::Timeout
        })?
        .map_err(|e| MuxStartError::SpawnFailed(e.to_string()))?;

    if first_n == 0 {
        let _ = child.wait().await;
        if let Some(task) = stderr_task {
            if let Ok(err_text) = task.await {
                if !err_text.trim().is_empty() {
                    error!("FFmpeg exited with 0 bytes. stderr: {}", err_text.trim());
                }
            }
        }
        return Err(MuxStartError::Retryable);
    }

    // Log any delayed FFmpeg errors asynchronously without holding up streaming
    if let Some(task) = stderr_task {
        tokio::spawn(async move {
            if let Ok(err_text) = task.await {
                if !err_text.trim().is_empty() {
                    warn!("FFmpeg stream stderr: {}", err_text.trim());
                }
            }
        });
    }

    first_buf.truncate(first_n);
    let first_chunk = Bytes::from(first_buf);

    let child_stream = ChildStdoutStream {
        _child: child,
        _permit: permit,
        inner: ReaderStream::with_capacity(stdout, 65536),
    };
    let full_stream = stream::once(async move { Ok::<Bytes, std::io::Error>(first_chunk) })
        .chain(child_stream);

    let disposition = build_content_disposition(filename);
    let mut response_builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CONTENT_DISPOSITION, disposition)
        .header(header::CACHE_CONTROL, "no-store, no-cache, must-revalidate");

    if let Some(token) = safe_token {
        response_builder = response_builder.header(
            header::SET_COOKIE,
            format!("dl_token_{}=1; Path=/; SameSite=Lax", token),
        );
    }

    response_builder
        .body(Body::from_stream(full_stream))
        .map_err(|e| MuxStartError::BuildFailed(e.to_string()))
}

fn mux_error_response(err: MuxStartError) -> Response {
    match err {
        MuxStartError::Busy => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiResponse::<()>::err(
                "SERVER_BUSY",
                "Too many concurrent HD downloads in progress. Please retry in a few seconds.",
            )),
        )
            .into_response(),
        MuxStartError::Timeout => (
            StatusCode::GATEWAY_TIMEOUT,
            Json(ApiResponse::<()>::err(
                "MUX_TIMEOUT",
                "Stream muxing timed out waiting for upstream media.",
            )),
        )
            .into_response(),
        MuxStartError::Retryable => (
            StatusCode::BAD_GATEWAY,
            Json(ApiResponse::<()>::err(
                "MUX_STREAM_FAILED",
                "Failed to mux upstream video and audio streams. Please retry.",
            )),
        )
            .into_response(),
        MuxStartError::SpawnFailed(msg) | MuxStartError::BuildFailed(msg) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiResponse::<()>::err("MUX_ENGINE_ERROR", msg)),
        )
            .into_response(),
    }
}

/// Strict SSRF defense: only permit HTTP/HTTPS URLs on Google Video CDN hosts.
pub(crate) fn is_authorized_cdn_url(url: &Url) -> bool {
    let scheme = url.scheme();
    if scheme != "http" && scheme != "https" {
        return false;
    }
    let host = match url.host_str() {
        Some(h) => h.to_ascii_lowercase(),
        None => return false,
    };
    host == "googlevideo.com" || host.ends_with(".googlevideo.com")
}

fn is_authorized_cdn_str(raw: &str) -> bool {
    Url::parse(raw)
        .map(|u| is_authorized_cdn_url(&u))
        .unwrap_or(false)
}

fn sanitize_download_token(raw: Option<&str>) -> Option<String> {
    let s = raw?.trim();
    if s.is_empty() || s.len() > 64 {
        return None;
    }
    if s.bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        Some(s.to_string())
    } else {
        None
    }
}

fn sanitize_title(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => ' ',
            c => c,
        })
        .collect();
    let collapsed = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    let trimmed = collapsed.trim_matches(|c| c == ' ' || c == '.');
    let truncated: String = trimmed.chars().take(100).collect();
    let final_s = truncated.trim_matches(|c| c == ' ' || c == '.');
    if final_s.is_empty() {
        "video".to_string()
    } else {
        final_s.to_string()
    }
}

fn build_download_filename(title: Option<&str>, ext: &str) -> String {
    let clean_ext = ext
        .trim_start_matches('.')
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect::<String>()
        .to_lowercase();
    let safe_ext = if clean_ext.is_empty() {
        "mp4".to_string()
    } else {
        clean_ext
    };
    let base = sanitize_title(title.unwrap_or("video"));
    format!("{}.{}", base, safe_ext)
}

fn ensure_filename_ext(raw_filename: Option<&str>, ext: &str) -> String {
    let raw = match raw_filename {
        Some(s) if !s.trim().is_empty() => s.trim(),
        _ => return build_download_filename(None, ext),
    };
    let clean_ext = ext.trim_start_matches('.').to_lowercase();
    let suffix = format!(".{}", clean_ext);
    let stem = if raw.to_lowercase().ends_with(&suffix) {
        &raw[..raw.len() - suffix.len()]
    } else {
        raw
    };
    build_download_filename(Some(stem), &clean_ext)
}

fn build_content_disposition(filename: &str) -> String {
    let ascii_fallback: String = filename
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '.' || c == '-' || c == '_' || c == ' ' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let ascii_fallback = ascii_fallback.trim();
    let ascii_fallback = if ascii_fallback.is_empty() {
        "download.mp4"
    } else {
        ascii_fallback
    };
    let utf8_encoded = utf8_percent_encode(filename, RFC5987_ENCODE_SET).to_string();
    format!(
        "attachment; filename=\"{}\"; filename*=UTF-8''{}",
        ascii_fallback, utf8_encoded
    )
}

fn content_type_for_ext(ext: &str, is_audio: bool) -> &'static str {
    match ext.to_lowercase().as_str() {
        "m4a" => "audio/mp4",
        "webm" if is_audio => "audio/webm",
        "webm" => "video/webm",
        "mp3" => "audio/mpeg",
        "mp4" if is_audio => "audio/mp4",
        _ => "video/mp4",
    }
}

fn map_ytdl_error(err: YtdlError) -> (StatusCode, &'static str, String) {
    match err {
        YtdlError::InvalidUrl(msg) => (StatusCode::BAD_REQUEST, "INVALID_URL", msg),
        YtdlError::ServerBusy => (
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVER_BUSY",
            "Server is experiencing high traffic. Please retry in 5 seconds.".to_string(),
        ),
        YtdlError::ExecutionTimeout => (
            StatusCode::GATEWAY_TIMEOUT,
            "TIMEOUT",
            "Extraction timed out. YouTube took too long to respond.".to_string(),
        ),
        YtdlError::ProcessFailed { code, message } => (
            StatusCode::UNPROCESSABLE_ENTITY,
            "EXTRACTION_FAILED",
            format!("{}: {}", code, message),
        ),
        YtdlError::JsonParseError(msg) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "METADATA_PARSE_ERROR",
            format!("Metadata parsing error: {}", msg),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ssrf_allowlist_blocks_bypass_hosts_and_schemes() {
        assert!(is_authorized_cdn_str("https://rr1---sn-abc.googlevideo.com/videoplayback?id=1"));
        assert!(is_authorized_cdn_str("https://googlevideo.com/videoplayback"));
        assert!(!is_authorized_cdn_str("https://evil-youtu.be/pwn"));
        assert!(!is_authorized_cdn_str("https://evilgooglevideo.com/pwn"));
        assert!(!is_authorized_cdn_str("https://www.youtube.com/watch?v=jNQXAC9IVRw"));
        assert!(!is_authorized_cdn_str("http://127.0.0.1:4416/ping"));
        assert!(!is_authorized_cdn_str("file:///etc/passwd"));
        assert!(!is_authorized_cdn_str("ftp://rr1.googlevideo.com/file"));
    }

    #[test]
    fn test_filename_no_double_extension_and_rfc5987() {
        assert_eq!(ensure_filename_ext(Some("My Video.mp4"), "mp4"), "My Video.mp4");
        assert_eq!(ensure_filename_ext(Some("My Video"), "m4a"), "My Video.m4a");
        assert_eq!(ensure_filename_ext(Some("Track: 1/2?.webm"), "webm"), "Track_ 1_2_.webm");
        let cd = build_content_disposition("Satu Kelas! 🎬.mp4");
        assert!(cd.starts_with("attachment; filename=\"Satu Kelas_ _.mp4\"; filename*=UTF-8''"));
    }

    #[test]
    fn test_sanitize_download_token_prevents_header_injection() {
        assert_eq!(sanitize_download_token(Some("dl_12345_678")).as_deref(), Some("dl_12345_678"));
        assert_eq!(sanitize_download_token(Some("bad; Path=/admin")), None);
        assert_eq!(sanitize_download_token(Some("bad\r\nX-Injected: 1")), None);
    }

    #[tokio::test]
    async fn test_rate_limiter_error_is_plain_text_not_double_json() {
        let rl = RateLimiter::new(1, Duration::from_secs(60));
        let ip: std::net::IpAddr = "203.0.113.10".parse().unwrap();
        assert!(rl.check(ip).await.is_ok());
        let err = rl.check(ip).await.unwrap_err();
        assert_eq!(err.0, StatusCode::TOO_MANY_REQUESTS);
        assert!(!err.1.starts_with('{'));
        assert!(err.1.contains("max 1 req/min"));
    }
}
