//! Match Bodhi's two-round npm selection. A probe can only reorder
//! authorized transports for one immutable package.
use super::{invalid, sha256_hex, OfficialRelease, PluginError, PluginResult, PluginTrustConfig};
use base64::{engine::general_purpose::STANDARD, Engine};
use futures::{stream::FuturesUnordered, StreamExt};
use reqwest::{
    header::{ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_RANGE, LOCATION, RANGE},
    Client, Response, StatusCode,
};
use sha2::{Digest, Sha512};
use std::time::Duration;
use tokio::time::{timeout, Instant};

pub(super) struct Archive<'a> {
    total: u64,
    integrity: &'a str,
}

pub(super) fn archive(release: &OfficialRelease) -> PluginResult<Archive<'_>> {
    if let Some((_, integrity)) = &release.distribution {
        return Ok(Archive {
            total: 0,
            integrity,
        });
    }
    // Frozen migration receipts for packages published before signed
    // distribution metadata. Never extend this table for a new release.
    let (total, sha256) = match (release.id, release.version.as_str()) {
        ("nova", "0.3.3") => (
            27566269,
            "f5808ab73180901494730f0414c85736bd2df80b012fb11fcc0a05361be7b80e",
        ),
        ("jiandu", "0.10.0") => (
            29958615,
            "480f40bb6aa2c5614ab5d4626d91e577943b1cec6c343937b12d80156746d992",
        ),
        _ => return Err(invalid("unreviewed npm archive")),
    };
    Ok(Archive {
        total,
        integrity: sha256,
    })
}

struct Route {
    client: Client,
    url: String,
    source: &'static str,
    cdn: Option<String>,
}

fn identity_encoding(response: &Response) -> bool {
    response
        .headers()
        .get_all(CONTENT_ENCODING)
        .iter()
        .all(|value| value.as_bytes().eq_ignore_ascii_case(b"identity"))
}

impl Route {
    async fn request(&self, sample: Option<u64>) -> Option<Response> {
        let get = |url: &str| {
            let req = self.client.get(url).header(ACCEPT_ENCODING, "identity");
            if let Some(end) = sample {
                req.header(RANGE, format!("bytes=0-{}", end - 1))
            } else {
                req
            }
        };
        let response = get(&self.url).send().await.ok()?;
        if !response.status().is_redirection() {
            return Some(response);
        }
        // Only the built-in npmmirror registry can use this exact one-hop CDN.
        let cdn = self.cdn.as_ref()?;
        if response.headers().get(LOCATION)?.as_bytes() != cdn.as_bytes() {
            return None;
        }
        get(cdn).send().await.ok()
    }

    async fn fetch(&self, pin: &Archive<'_>) -> Option<Vec<u8>> {
        let mut response = self.request(None).await?;
        // Legacy archives have an exact reviewed size. npm SRI covers the
        // compressed bytes of newer archives, with a separate transfer cap.
        let limit = if pin.total == 0 {
            128 * 1024 * 1024
        } else {
            pin.total
        };
        if response.status() != StatusCode::OK
            || !identity_encoding(&response)
            || response
                .content_length()
                .is_some_and(|len| len > limit || (pin.total != 0 && len != pin.total))
        {
            return None;
        }
        let mut bytes = Vec::with_capacity(pin.total as usize);
        while let Some(chunk) = response.chunk().await.ok()? {
            if bytes.len() + chunk.len() > limit as usize {
                return None;
            }
            bytes.extend_from_slice(&chunk);
        }
        if pin.total != 0 && bytes.len() as u64 != pin.total {
            return None;
        }
        let sri = pin.integrity.starts_with("sha512-");
        let (hash, bytes) = tokio::task::spawn_blocking(move || {
            let digest = if sri {
                format!("sha512-{}", STANDARD.encode(Sha512::digest(&bytes)))
            } else {
                sha256_hex(&bytes)
            };
            (digest, bytes)
        })
        .await
        .ok()?;
        (hash == pin.integrity).then_some(bytes)
    }
}
const WINDOW: Duration = Duration::from_millis(1250);
const SAMPLE: u64 = 8192;
const OFFICIAL: usize = 0;

impl Route {
    // Some registries ignore Range. Stop after the sample even on HTTP 200.
    async fn sample(&self, total: u64) -> Option<Duration> {
        let start = Instant::now();
        let end = if total == 0 {
            SAMPLE
        } else {
            total.min(SAMPLE)
        };
        let mut response = self.request(Some(end)).await?;
        let total = if total != 0 {
            total
        } else if response.status() == StatusCode::PARTIAL_CONTENT {
            response
                .headers()
                .get(CONTENT_RANGE)?
                .to_str()
                .ok()?
                .split_once('/')?
                .1
                .parse()
                .ok()?
        } else {
            response.content_length()?
        };
        if total < end || total > 128 * 1024 * 1024 {
            return None;
        }
        let range = format!("bytes 0-{}/{total}", end - 1);
        let length = match response.status() {
            StatusCode::PARTIAL_CONTENT
                if response.headers().get(CONTENT_RANGE)?.as_bytes() == range.as_bytes() =>
            {
                end
            }
            StatusCode::OK => total,
            _ => return None,
        };
        if !identity_encoding(&response)
            || response.content_length().is_some_and(|size| size != length)
        {
            return None;
        }
        let mut received = 0;
        let magic = [0x1f, 0x8b, 0x08];
        while received < end {
            let chunk = response.chunk().await.ok()??;
            if received < 3 {
                let header = &magic[received as usize..];
                if !chunk
                    .iter()
                    .zip(header)
                    .all(|(actual, expected)| actual == expected)
                {
                    return None;
                }
            }
            received += chunk.len() as u64;
        }
        Some(start.elapsed())
    }
}

type Samples = [Option<Duration>; 3];

async fn round(routes: &[Route], total: u64) -> Samples {
    let mut pending = routes
        .iter()
        .enumerate()
        .map(|(index, route)| async move {
            (
                index,
                timeout(WINDOW, route.sample(total)).await.ok().flatten(),
            )
        })
        .collect::<FuturesUnordered<_>>();
    let mut samples = [None; 3];
    while let Some((i, value)) = pending.next().await {
        samples[i] = value;
        // A pending mirror cannot beat an official response that already won.
        if i == OFFICIAL && value.is_some() && samples[1..].iter().all(Option::is_none) {
            break;
        }
    }
    tracing::debug!(?samples, "Plugin npm probes in allowed source order");
    samples
}

fn winner(samples: Samples) -> usize {
    let Some((index, best)) = samples
        .iter()
        .enumerate()
        .skip(1)
        .filter_map(|(i, sample)| sample.map(|d| (i, d)))
        .min_by_key(|p| p.1)
    else {
        return OFFICIAL;
    };
    // A near tie between the mirrors is also inconclusive.
    if samples[OFFICIAL].is_some_and(|official| {
        best + Duration::from_millis(80) > official || best * 4 > official * 3
    }) || samples
        .iter()
        .enumerate()
        .skip(1)
        .any(|(i, t)| i != index && t.is_some_and(|other| other < best + Duration::from_millis(20)))
    {
        return OFFICIAL;
    }
    index
}

fn choose(first: Samples, second: Samples) -> usize {
    let candidate = winner(first);
    if first[OFFICIAL].is_some() != second[OFFICIAL].is_some() || candidate != winner(second) {
        return OFFICIAL;
    }
    candidate
}

async fn transfer(
    mut routes: Vec<Route>,
    pin: &Archive<'_>,
) -> PluginResult<(Vec<u8>, &'static str)> {
    if routes.len() > 1 {
        let first = round(&routes, pin.total).await;
        if winner(first) != OFFICIAL {
            let choice = choose(first, round(&routes, pin.total).await);
            routes[..=choice].rotate_right(1);
        }
    }
    let mut tried = vec![];
    for (index, route) in routes.iter().enumerate() {
        let seconds = if routes.len() == 1 {
            60
        } else if index + 1 < routes.len() {
            30
        } else {
            50
        };
        if let Ok(Some(bytes)) = timeout(Duration::from_secs(seconds), route.fetch(pin)).await {
            return Ok((bytes, route.source));
        }
        tracing::warn!(
            source = route.source,
            "npm download failed or archive integrity mismatch"
        );
        tried.push(route.source);
    }
    Err(PluginError::Npm(format!(
        "could not download a verified package from {}",
        tried.join(", ")
    )))
}

pub(in crate::plugin_source) async fn download(
    release: &OfficialRelease,
    policy: &PluginTrustConfig,
) -> PluginResult<(Vec<u8>, &'static str)> {
    let pin = archive(release)?;
    let allowed = policy.npm_routes(release.id, &release.version);
    let mut builder = Client::builder().redirect(reqwest::redirect::Policy::none());
    if allowed.len() > 1 {
        builder = builder.read_timeout(Duration::from_secs(10));
    }
    let client = builder
        .build()
        .map_err(|_| PluginError::Npm("cannot create npm client".into()))?;
    let routes = allowed.into_iter().map(|(source, url)| Route {
        client: client.clone(),
        url,
        source,
        cdn: (source == "npmmirror").then(|| {
            let package = format!("{}-plugin", release.id);
            let version = &release.version;
            format!("https://cdn.npmmirror.com/packages/%40bigduu/{package}/{version}/{package}-{version}.tgz")
        }),
    }).collect();
    transfer(routes, &pin).await
}

#[cfg(test)]
mod tests;
