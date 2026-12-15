use actix_web::{
    http::{header, uri::Authority},
    HttpRequest,
};
use std::net::IpAddr;

/// Reject browser and proxied traffic even if a local relay owns the socket.
pub(super) fn is_direct_loopback(req: &HttpRequest) -> bool {
    if crate::server::tailscale::is_ingress(req)
        || !req
            .peer_addr()
            .is_some_and(|peer| peer.ip().to_canonical().is_loopback())
        || [
            "origin",
            "forwarded",
            "x-forwarded-for",
            "x-forwarded-host",
            "x-forwarded-port",
            "x-forwarded-proto",
            "x-forwarded-prefix",
            "x-real-ip",
            "x-original-host",
            "tailscale-user-login",
            "tailscale-funnel-request",
        ]
        .into_iter()
        .any(|name| req.headers().contains_key(name))
    {
        return false;
    }

    req.headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<Authority>().ok())
        .is_some_and(|authority| {
            let host = authority.host().trim_matches(['[', ']']);
            host.eq_ignore_ascii_case("localhost")
                || host
                    .parse::<IpAddr>()
                    .is_ok_and(|ip| ip.to_canonical().is_loopback())
        })
}
