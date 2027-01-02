//! HTTP request limits, origin checks and response headers for the Web server.

use actix_cors::Cors;
use actix_web::body::MessageBody;
use actix_web::dev::{ServiceFactory, ServiceRequest, ServiceResponse};
use actix_web::http::header;
use actix_web::middleware::{Condition, DefaultHeaders, Next};
use actix_web::{web, App};
use std::collections::HashSet;
use std::net::IpAddr;
use std::num::NonZeroUsize;
use std::str::FromStr;
use tracing::{info, warn};

use crate::rate_limit::{KeyExtractor, RateLimit, RateLimiterConfig, SimpleKeyExtractionError};

fn env_or<T: FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

/// Uses the peer IP by default and groups IPv6 addresses by /56.
/// Enable `BAMBOO_RATE_LIMIT_TRUST_XFF` only behind trusted proxies.
/// A directly reachable client can supply its own `X-Forwarded-For` header.
/// Missing or invalid entries at the trusted position fall back to the peer.
#[derive(Clone, Debug)]
pub struct ClientIpKeyExtractor {
    /// Count nonempty entries from the right, starting at the nearest proxy.
    trusted_hops: Option<NonZeroUsize>,
}

impl ClientIpKeyExtractor {
    fn client_ip_from_xff(&self, req: &ServiceRequest) -> Option<IpAddr> {
        let hops = self.trusted_hops?;
        req.headers()
            .get_all("x-forwarded-for")
            .filter_map(|value| value.to_str().ok())
            .flat_map(|line| line.split(','))
            .filter_map(bamboo_domain::trim_nonempty)
            .nth_back(hops.get() - 1)
            .and_then(parse_forwarded_ip)
    }
}

impl KeyExtractor for ClientIpKeyExtractor {
    type Key = IpAddr;
    type KeyExtractionError = SimpleKeyExtractionError;

    fn extract(&self, req: &ServiceRequest) -> Result<Self::Key, Self::KeyExtractionError> {
        self.client_ip_from_xff(req)
            .or_else(|| req.peer_addr().map(|socket| socket.ip()))
            .map(mask_ipv6_to_56_bits)
            .ok_or_else(|| {
                SimpleKeyExtractionError::new("Could not extract peer IP address from request")
            })
    }
}

fn mask_ipv6_to_56_bits(ip: IpAddr) -> IpAddr {
    let IpAddr::V6(address) = ip else {
        return ip;
    };
    let mut bytes = address.octets();
    bytes[7..].fill(0);
    IpAddr::V6(bytes.into())
}

fn unbracket(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
}

fn parse_forwarded_ip(entry: &str) -> Option<IpAddr> {
    let entry = entry.trim();
    unbracket(entry).parse().ok().or_else(|| {
        entry
            .parse::<std::net::SocketAddr>()
            .ok()
            .map(|addr| addr.ip())
    })
}

fn rate_limiter_config(
    per_second: u64,
    burst: u32,
    trusted_hops: Option<NonZeroUsize>,
    serve_frontend_assets: bool,
) -> RateLimiterConfig<ClientIpKeyExtractor> {
    // Governor needs a nonzero period and burst, even for invalid operator settings.
    let period = std::time::Duration::from_millis((1000 / per_second.max(1)).max(1));
    let limiter =
        RateLimiterConfig::new(period, burst.max(1), ClientIpKeyExtractor { trusted_hops });
    if serve_frontend_assets {
        // Cold page loads must not consume the API and login budget.
        limiter.with_frontend_asset_quota(period, 256)
    } else {
        limiter
    }
}

/// Build the shared per-IP quota for network binds.
/// `BAMBOO_RATE_LIMIT_PER_SECOND` defaults to 10 and `BAMBOO_RATE_LIMIT_BURST` to 20.
/// With proxy trust enabled, `BAMBOO_RATE_LIMIT_TRUSTED_HOPS` defaults to one.
/// See [`ClientIpKeyExtractor`] for the trust boundary.
pub fn build_rate_limiter() -> RateLimiterConfig<ClientIpKeyExtractor> {
    production_rate_limiter(false)
}

pub(crate) fn production_rate_limiter(
    serve_frontend_assets: bool,
) -> RateLimiterConfig<ClientIpKeyExtractor> {
    let per_second = env_or("BAMBOO_RATE_LIMIT_PER_SECOND", 10);
    let burst = env_or("BAMBOO_RATE_LIMIT_BURST", 20);
    let trusted_hops = std::env::var("BAMBOO_RATE_LIMIT_TRUST_XFF")
        .is_ok_and(|value| {
            let value = value.trim();
            value == "1" || value.eq_ignore_ascii_case("true")
        })
        .then(|| env_or("BAMBOO_RATE_LIMIT_TRUSTED_HOPS", NonZeroUsize::MIN));

    if let Some(trusted_hops) = trusted_hops {
        warn!(
            "Rate limiter is trusting X-Forwarded-For (trusted_hops={trusted_hops}). \
             Only enable this when the server is reachable exclusively through a trusted \
             reverse proxy — otherwise clients can spoof their rate-limit key."
        );
    }

    rate_limiter_config(per_second, burst, trusted_hops, serve_frontend_assets)
}

/// Loopback binds skip the rate limiter. CORS uses its own literal bind rules.
pub fn is_loopback_bind(bind: &str) -> bool {
    let host = unbracket(bind.trim());
    host.eq_ignore_ascii_case("localhost")
        || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// Reject network binds on serve paths that cannot install the per-IP limiter.
pub fn require_limiter_for_nonloopback(bind: &str, limiter_applied: bool) -> Result<(), String> {
    if !limiter_applied && !is_loopback_bind(bind) {
        return Err(format!(
            "refusing to serve on non-loopback bind '{bind}' without a rate limiter: it would \
             run unthrottled and re-open the per-IP DoS surface closed by #13. Use a \
             limiter-applying serve path (e.g. start_with_bind_and_static / run_with_bind) or \
             bind to loopback (127.0.0.1 / localhost / ::1)."
        ));
    }
    Ok(())
}

fn default_csp(extra_sources: &[String]) -> String {
    let mut connect_src = String::from(
        "'self' ws: wss: http://127.0.0.1:* http://localhost:* http://bodhi.bigduu.com:9562 https://bodhi.bigduu.com:9562",
    );
    for source in extra_sources {
        if !connect_src.split_whitespace().any(|token| token == source) {
            connect_src.push(' ');
            connect_src.push_str(source);
        }
    }

    // Lotus injects styles at runtime. Scripts stay restricted to the same origin.
    format!(
        concat!(
            "default-src 'self'; ",
            "base-uri 'self'; ",
            "object-src 'none'; ",
            "frame-ancestors 'none'; ",
            "frame-src 'self' http://127.0.0.1:4317 http://localhost:4317; ",
            "script-src 'self'; ",
            "style-src 'self' 'unsafe-inline'; ",
            "img-src 'self' data: blob: https:; ",
            "media-src 'self' blob:; ",
            "font-src 'self' data:; ",
            "connect-src {}; ",
            "form-action 'self';"
        ),
        connect_src
    )
}

fn parse_csp_connect_src_append(raw: &str) -> Vec<String> {
    raw.split(|c: char| c == ',' || c.is_ascii_whitespace())
        .filter_map(bamboo_domain::trim_nonempty)
        .map(|token| normalize_origin(token).unwrap_or_else(|| token.to_owned()))
        .collect()
}

fn resolve_csp_header_value(
    override_value: Option<&str>,
    connect_src: &str,
) -> header::HeaderValue {
    let extra_sources = parse_csp_connect_src_append(connect_src);
    if !extra_sources.is_empty() {
        info!(
            "Extending CSP connect-src via BAMBOO_CSP_CONNECT_SRC with {} source(s)",
            extra_sources.len()
        );
    }

    let default = default_csp(&extra_sources);
    let csp = override_value.unwrap_or(&default);
    match header::HeaderValue::from_str(csp) {
        Ok(v) => v,
        Err(e) => {
            warn!(
                "Invalid BAMBOO_CSP value ({}); falling back to DEFAULT_CSP",
                e
            );
            header::HeaderValue::from_str(&default).unwrap_or_else(|_| {
                header::HeaderValue::from_str(&default_csp(&[]))
                    .expect("built-in CSP is a valid header")
            })
        }
    }
}

struct CorsAllowlist {
    allow_local: bool,
    exact_origins: HashSet<String>,
    hosts: Vec<HostPattern>,
}

enum HostPattern {
    Exact(String),
    Suffix(String),
}

fn normalize_origin(origin: &str) -> Option<String> {
    let url = url::Url::parse(origin).ok()?;
    origin_key(&url)
}

fn origin_key(url: &url::Url) -> Option<String> {
    let scheme = url.scheme();
    let host = match url.host()? {
        url::Host::Domain(name) => name.to_ascii_lowercase(),
        url::Host::Ipv4(ip) => ip.to_string(),
        url::Host::Ipv6(ip) => format!("[{ip}]"),
    };
    Some(match url.port() {
        Some(port) => format!("{scheme}://{host}:{port}"),
        None => format!("{scheme}://{host}"),
    })
}

impl CorsAllowlist {
    fn for_bind(bind: &str, configured: &str) -> Self {
        let mut exact_origins = HashSet::new();
        let mut hosts = Vec::new();

        for token in configured
            .split(',')
            .filter_map(bamboo_domain::trim_nonempty)
        {
            if token.contains("://") {
                if let Some(origin) = normalize_origin(token) {
                    exact_origins.insert(origin);
                } else {
                    warn!("Invalid CORS origin entry '{token}'; expected an origin like https://app.example.com");
                }
            } else if let Some(domain) = token.strip_prefix("*.") {
                if !domain.is_empty() {
                    hosts.push(HostPattern::Suffix(format!(
                        ".{}",
                        domain.to_ascii_lowercase()
                    )));
                }
            } else {
                hosts.push(HostPattern::Exact(token.to_ascii_lowercase()));
            }
        }

        if !exact_origins.is_empty() || !hosts.is_empty() {
            info!(
                "CORS allowlist enabled via BAMBOO_CORS_ALLOW_ORIGINS ({} exact origin(s), {} host pattern(s))",
                exact_origins.len(),
                hosts.len()
            );
        }

        let allow_local = match bind {
            "127.0.0.1" | "localhost" | "::1" => {
                info!("CORS configured for development mode: allowing local/Tauri origins (+ optional allowlist)");
                true
            }
            "0.0.0.0" => {
                info!("CORS configured for 0.0.0.0 bind: allowing localhost/loopback origins (+ optional allowlist)");
                true
            }
            host => {
                info!("CORS configured for custom bind address: {host} (+ optional allowlist)");
                hosts.push(HostPattern::Exact(host.to_ascii_lowercase()));
                false
            }
        };
        Self {
            allow_local,
            exact_origins,
            hosts,
        }
    }

    fn allows(&self, origin: &str) -> bool {
        if (self.allow_local && is_local_dev_origin(origin)) || self.exact_origins.contains(origin)
        {
            return true;
        }
        if self.hosts.is_empty() && self.exact_origins.is_empty() {
            return false;
        }
        let Ok(url) = url::Url::parse(origin) else {
            return false;
        };
        if !self.exact_origins.is_empty()
            && origin_key(&url).is_some_and(|key| self.exact_origins.contains(&key))
        {
            return true;
        }
        let Some(host) = url.host_str() else {
            return false;
        };
        let host = host.to_ascii_lowercase();
        self.hosts.iter().any(|pattern| match pattern {
            HostPattern::Exact(name) => host == *name,
            HostPattern::Suffix(suffix) => host.ends_with(suffix),
        })
    }
}

pub(crate) fn is_local_dev_origin(origin: &str) -> bool {
    let Some(("http" | "https", authority)) = origin.split_once("://") else {
        return origin == "tauri://localhost";
    };
    authority == "tauri.localhost"
        || [
            "localhost:",
            "127.0.0.1:",
            "mac.local:",
            "bodhi.bigduu.com:",
            "[::1]:",
        ]
        .iter()
        .any(|prefix| authority.starts_with(prefix))
}

pub(crate) fn configure_body_limits(cfg: &mut web::ServiceConfig) {
    const MAX_JSON_BODY_BYTES: usize = 25 * 1024 * 1024;
    const MAX_PAYLOAD_BYTES: usize = 30 * 1024 * 1024;

    cfg.app_data(web::JsonConfig::default().limit(MAX_JSON_BODY_BYTES))
        .app_data(web::PayloadConfig::new(MAX_PAYLOAD_BYTES));
}

/// Set default security headers. `BAMBOO_CSP` overrides the whole policy.
/// `BAMBOO_CSP_CONNECT_SRC` extends the default connection sources only.
pub fn build_security_headers() -> DefaultHeaders {
    let csp_override = std::env::var("BAMBOO_CSP").ok();
    let connect_src = std::env::var("BAMBOO_CSP_CONNECT_SRC").unwrap_or_default();
    let csp_value = resolve_csp_header_value(csp_override.as_deref(), &connect_src);

    DefaultHeaders::new()
        .add(("X-Frame-Options", "DENY"))
        .add(("X-Content-Type-Options", "nosniff"))
        .add(("X-XSS-Protection", "1; mode=block"))
        .add(("Referrer-Policy", "strict-origin-when-cross-origin"))
        .add((header::CONTENT_SECURITY_POLICY, csp_value))
}

/// Mark every response under `/assets/` immutable for one year.
/// The frontend must use a new URL when an asset changes.
pub async fn add_asset_cache_headers<B: MessageBody + 'static>(
    req: ServiceRequest,
    next: Next<B>,
) -> Result<ServiceResponse<B>, actix_web::Error> {
    let is_asset = req.path().starts_with("/assets/");
    let mut res = next.call(req).await?;
    if is_asset {
        res.headers_mut().insert(
            header::CACHE_CONTROL,
            header::HeaderValue::from_static("public, max-age=31536000, immutable"),
        );
    }
    Ok(res)
}

/// Build credentialed CORS middleware. The bind address selects the default
/// origins. `BAMBOO_CORS_ALLOW_ORIGINS` adds comma-separated origins, hostnames
/// and wildcard subdomains such as `*.example.com` on every bind.
/// The server port does not restrict the origin port.
pub fn build_cors(bind_addr: &str, _port: u16) -> Cors {
    let configured = std::env::var("BAMBOO_CORS_ALLOW_ORIGINS").unwrap_or_default();
    let allowlist = CorsAllowlist::for_bind(bind_addr, &configured);
    Cors::default()
        .allowed_origin_fn(move |origin, _| {
            origin.to_str().is_ok_and(|value| allowlist.allows(value))
        })
        .allow_any_method()
        .allow_any_header()
        .supports_credentials()
        .max_age(3600)
        .expose_headers([
            "etag",
            "x-frame-seq",
            "x-tab-id",
            "x-page-epoch",
            "x-viewport-width",
            "x-viewport-height",
            "bamboo-input-id",
            "bamboo-ingress-seq",
            "bamboo-session-created-at",
            "bamboo-output-scope",
            "bamboo-run-id",
        ])
}

/// Keep CORS outside the rate limiter so preflight requests do not consume
/// a token and browsers can read the CORS headers on a 429 response.
pub fn wrap_governor_and_cors<T, B>(
    app: App<T>,
    rate_limiter: &RateLimiterConfig<ClientIpKeyExtractor>,
    apply_rate_limit: bool,
    bind_addr: &str,
    port: u16,
) -> App<
    impl ServiceFactory<
        ServiceRequest,
        Config = (),
        Response = ServiceResponse<impl MessageBody>,
        Error = actix_web::Error,
        InitError = (),
    >,
>
where
    T: ServiceFactory<
            ServiceRequest,
            Config = (),
            Response = ServiceResponse<B>,
            Error = actix_web::Error,
            InitError = (),
        > + 'static,
    B: MessageBody + 'static,
{
    app.wrap(Condition::new(
        apply_rate_limit,
        RateLimit::new(rate_limiter),
    ))
    .wrap(build_cors(bind_addr, port))
    .wrap(actix_web::middleware::from_fn(
        crate::handlers::llm_compat::forward_headers::expose,
    ))
}

#[cfg(test)]
mod tests;
