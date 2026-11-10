use crate::models::{
    ApiResponse, InfoRequest, ProxyQuery, ResolveRequest, ResolveResponse, VideoInfo,
};
use crate::rate_limiter::RateLimiter;
use crate::ytdl::{YtdlError, YtdlManager};
use axum::{
    body::Body,
    extract::{Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Redirect, Response},
    Json,
};
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use reqwest::Client;
use std::sync::Arc;
use tracing::{error, info, warn};
use url::Url;

#[derive(Clone)]
pub struct AppState {
    pub ytdl: Arc<YtdlManager>,
    pub rate_limiter: Arc<RateLimiter>,
    pub http_client: Client,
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

    // Strict URL and format_id validation
    if let Err(_) = state.ytdl.validate_url(&payload.url) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiResponse::err("INVALID_URL", "Invalid YouTube video URL.")),
        ));
    }

    if let Err(_) = state.ytdl.validate_format_id(&payload.format_id) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiResponse::err("INVALID_FORMAT_ID", "Invalid format ID.")),
        ));
    }

    let is_audio = payload.format_id.to_lowercase().contains("audio")
        || ["139", "140", "249", "250", "251", "ba"].iter().any(|k| payload.format_id.contains(k));
    let ext = if is_audio { "m4a" } else { "mp4" };

    // Use sanitized video title for customer download filename
    let raw_title = payload.title.as_deref().unwrap_or("video");
    let safe_title: String = raw_title
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    let safe_title = safe_title.trim_matches(&[' ', '.'] as &[_]);
    let final_title = if safe_title.is_empty() { "video" } else { safe_title };
    let filename = format!("{}.{}", final_title, ext);

    match state.ytdl.resolve_stream(&payload.url, &payload.format_id).await {
        Ok(raw_direct_url) => {
            // Append &title parameter so Google Video CDN automatically sets Content-Disposition: attachment; filename="..."
            let direct_url = if raw_direct_url.contains('?') {
                format!("{}&title={}", raw_direct_url, utf8_percent_encode(final_title, NON_ALPHANUMERIC))
            } else {
                format!("{}?title={}", raw_direct_url, utf8_percent_encode(final_title, NON_ALPHANUMERIC))
            };

            let encoded_direct_url = utf8_percent_encode(&direct_url, NON_ALPHANUMERIC).to_string();
            let encoded_name = utf8_percent_encode(&filename, NON_ALPHANUMERIC).to_string();
            let proxy_url = format!("/api/proxy?url={}&filename={}", encoded_direct_url, encoded_name);

            Ok(Json(ApiResponse::ok(ResolveResponse {
                direct_url,
                proxy_url,
                format_id: payload.format_id,
                filename,
            })))
        }
        Err(err) => {
            let (status, code, message) = map_ytdl_error(err);
            Err((status, Json(ApiResponse::err(code, message))))
        }
    }
}

/// Handler for GET /api/proxy (Zero-disk, pure async byte pipe or 302 redirect)
pub async fn stream_proxy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<ProxyQuery>,
) -> Response {
    let client_ip = RateLimiter::extract_ip(&headers);
    if let Err((status, msg)) = state.rate_limiter.check(client_ip).await {
        return (status, Json(ApiResponse::<()>::err("RATE_LIMITED", msg))).into_response();
    }

    // If query has format_id, resolve directly and 302 redirect immediately (zero disk, throws link to user)
    let cdn_url = if let Some(ref raw_fid) = query.format_id {
        let canonical_url = match state.ytdl.validate_url(&query.url) {
            Ok(u) => u,
            Err(_) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiResponse::<()>::err("INVALID_URL", "Invalid YouTube video URL.")),
                )
                    .into_response();
            }
        };

        let fid = match state.ytdl.validate_format_id(raw_fid) {
            Ok(f) if !f.starts_with('-') => f,
            _ => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiResponse::<()>::err("INVALID_FORMAT_ID", "Format identifier is invalid.")),
                )
                    .into_response();
            }
        };

        match state.ytdl.resolve_stream(&canonical_url, &fid).await {
            Ok(raw_u) => {
                let safe_title = query.filename.as_deref().unwrap_or("video");
                let direct_u = if raw_u.contains('?') {
                    format!("{}&title={}", raw_u, utf8_percent_encode(safe_title, NON_ALPHANUMERIC))
                } else {
                    format!("{}?title={}", raw_u, utf8_percent_encode(safe_title, NON_ALPHANUMERIC))
                };
                return Redirect::temporary(&direct_u).into_response();
            }
            Err(e) => {
                let (status, code, message) = map_ytdl_error(e);
                return (status, Json(ApiResponse::<()>::err(code, message))).into_response();
            }
        }
    } else {
        query.url.clone()
    };

    // SSRF Defense: Verify destination host is an authentic Google Video or YouTube CDN
    let target_url = match Url::parse(&cdn_url) {
        Ok(u) => u,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiResponse::<()>::err("INVALID_PROXY_URL", "Supplied URL is malformed.")),
            )
                .into_response();
        }
    };

    let host = target_url.host_str().unwrap_or("");
    let is_authorized_cdn = host.ends_with(".googlevideo.com")
        || host == "googlevideo.com"
        || host.ends_with(".youtube.com")
        || host == "youtube.com"
        || host.ends_with("youtu.be")
        || host == "youtu.be";

    if !is_authorized_cdn {
        warn!("SSRF attempt blocked for target host: {}", host);
        return (
            StatusCode::FORBIDDEN,
            Json(ApiResponse::<()>::err(
                "SSRF_DENIED",
                "Destination is not an authorized video streaming CDN.",
            )),
        )
            .into_response();
    }

    // Direct redirect mode if requested (throws link directly to user)
    if query.redirect.as_deref() == Some("1") || query.direct.as_deref() == Some("1") {
        return Redirect::temporary(&cdn_url).into_response();
    }

    info!("Streaming async proxy connection for CDN target: {}", host);

    // Invoke upstream request with streaming client (Zero-disk streaming pipe)
    let mut req_builder = state
        .http_client
        .get(cdn_url.as_str())
        .header(
            header::USER_AGENT,
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
        );

    // Forward Range header from browser to prevent Google CDN throttling & enable parallel chunks
    if let Some(range) = headers.get(header::RANGE) {
        req_builder = req_builder.header(header::RANGE, range);
    }

    let upstream_res = match req_builder.send().await {
        Ok(res) => res,
        Err(e) => {
            error!("Upstream CDN connection error: {}", e);
            return (
                StatusCode::BAD_GATEWAY,
                Json(ApiResponse::<()>::err("UPSTREAM_GATEWAY_ERROR", "Failed to connect to media CDN.")),
            )
                .into_response();
        }
    };

    if !upstream_res.status().is_success() {
        let code = upstream_res.status();
        warn!("Upstream CDN returned non-200 code: {}", code);
        return (
            StatusCode::BAD_GATEWAY,
            Json(ApiResponse::<()>::err(
                "CDN_EXPIRED",
                "Upstream CDN link expired or access denied. Please re-resolve the format.",
            )),
        )
            .into_response();
    }

    // Extract headers for forced file download
    let content_type = upstream_res
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();

    let content_length = upstream_res.headers().get(header::CONTENT_LENGTH).cloned();
    let content_range = upstream_res.headers().get(header::CONTENT_RANGE).cloned();

    // Sanitize and format filename
    let raw_name = query.filename.unwrap_or_else(|| "download.mp4".to_string());
    let safe_filename: String = raw_name
        .chars()
        .map(|c| if c.is_alphanumeric() || c == '.' || c == '-' || c == '_' { c } else { '_' })
        .collect();

    let disposition = format!("attachment; filename=\"{}\"", safe_filename);

    let status = if upstream_res.status() == StatusCode::PARTIAL_CONTENT {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };

    let mut response_builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CONTENT_DISPOSITION, disposition)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CACHE_CONTROL, "no-store, no-cache, must-revalidate");

    if let Some(cl) = content_length {
        response_builder = response_builder.header(header::CONTENT_LENGTH, cl);
    }
    if let Some(cr) = content_range {
        response_builder = response_builder.header(header::CONTENT_RANGE, cr);
    }

    if let Some(ref token) = query.token {
        response_builder = response_builder.header(
            header::SET_COOKIE,
            format!("dl_token_{}=1; Path=/; SameSite=Lax", token),
        );
    }

    // Pure async streaming pipe: zero memory buffer, zero disk storage
    let stream = upstream_res.bytes_stream();
    let body = Body::from_stream(stream);

    response_builder.body(body).unwrap_or_else(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiResponse::<()>::err("STREAM_BUILD_ERROR", e.to_string())),
        )
            .into_response()
    })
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
        YtdlError::ProcessFailed { code, message } => {
            (StatusCode::UNPROCESSABLE_ENTITY, "EXTRACTION_FAILED", format!("{}: {}", code, message))
        }
        YtdlError::JsonParseError(msg) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "METADATA_PARSE_ERROR",
            format!("Metadata parsing error: {}", msg),
        ),
    }
}
