//! Generation-time identifier coverage. Never store quotes or identifiers in the event.
use super::{admitted_user, codes, safe_id, HashMap, HashSet, Message, Session, SummaryQuality};
use bamboo_domain::{SummaryCheck, SummaryOutcome};
use sha2::{Digest, Sha256};

const EXAMPLES: usize = 12;

fn row_key(session: &Session, row: &Message) -> Sha256 {
    let mut hash = Sha256::new();
    hash.update(serde_json::to_vec(&(&session.id, &row.id, row.created_at)).unwrap());
    hash.update(row.content.as_bytes());
    hash.update([0]);
    hash
}

fn fingerprint(key: &Sha256, code: &str) -> String {
    hex::encode(key.clone().chain_update(code.as_bytes()).finalize())
}

pub(super) fn finish(
    session: &Session,
    rows: &[&Message],
    body: &str,
    revised: String,
    mut quality: SummaryQuality,
    notes: &[serde_json::Value],
) -> (String, Option<SummaryQuality>) {
    let present: HashSet<_> = codes(body).collect();
    // Only accepted payloads can recover a code. A source ID in a footer cannot.
    let recovered: HashSet<_> = notes
        .iter()
        .flat_map(|note| {
            note.as_object()
                .into_iter()
                .flatten()
                .filter(|(k, _)| k.as_str() != "source")
                .flat_map(|(_, v)| {
                    v.as_str().into_iter().chain(
                        v.as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(|v| v.as_str()),
                    )
                })
                .flat_map(codes)
        })
        .collect();
    let mut seen = HashSet::new();
    let mut buckets = [Vec::new(), Vec::new(), Vec::new()];
    for row in rows.iter().rev() {
        let mut key = None;
        for code in codes(&row.content)
            .take(8)
            .filter(|code| seen.insert(*code))
        {
            let (index, outcome) = if present.contains(code) {
                quality.retained += 1;
                (2, SummaryOutcome::Retained)
            } else if recovered.contains(code) {
                quality.recovered += 1;
                (1, SummaryOutcome::Recovered)
            } else {
                quality.missing += 1;
                (0, SummaryOutcome::Missing)
            };
            if buckets[index].len() < EXAMPLES {
                buckets[index].push(SummaryCheck {
                    source: row.id.clone(),
                    outcome,
                    fingerprint: fingerprint(
                        key.get_or_insert_with(|| row_key(session, row)),
                        code,
                    ),
                });
            }
        }
    }
    quality.examples = buckets.into_iter().flatten().take(EXAMPLES).collect();
    (revised, Some(quality))
}

/// Resolve only still-visible, authentic and unchanged archived sources for the history view.
pub fn summary_check_codes(session: &Session) -> HashMap<(String, String), String> {
    resolve_codes(session, session.compression_events.iter().rev())
}

/// A bounded history view may include older events that own pinned sources.
/// Only resolve checks from the selected events in this session.
pub fn summary_check_codes_for_events(
    session: &Session,
    owners: &HashSet<&str>,
) -> HashMap<(String, String), String> {
    resolve_codes(
        session,
        session
            .compression_events
            .iter()
            .rev()
            .filter(|event| owners.contains(event.id.as_str())),
    )
}

fn resolve_codes<'a>(
    session: &Session,
    events: impl Iterator<Item = &'a bamboo_domain::CompressionEvent>,
) -> HashMap<(String, String), String> {
    let mut wanted = HashMap::<&str, HashSet<&str>>::new();
    for check in events
        .take(32)
        .filter_map(|e| e.quality.as_ref())
        .flat_map(|q| q.examples.iter().take(EXAMPLES))
    {
        wanted
            .entry(check.source.as_str())
            .or_default()
            .insert(&check.fingerprint);
    }
    if wanted.is_empty() {
        return HashMap::new();
    }
    let mut unique = HashMap::new();
    for row in session
        .messages
        .iter()
        .filter(|m| wanted.contains_key(m.id.as_str()))
    {
        unique
            .entry(&row.id)
            .and_modify(|item| *item = None)
            .or_insert(Some(row));
    }
    let mut result = HashMap::new();
    for row in unique.into_values().flatten() {
        if !row.compressed
            || row.compressed_by_event_id.is_none()
            || !safe_id(&row.id)
            || !admitted_user(session, row)
        {
            continue;
        }
        let key = row_key(session, row);
        for code in codes(&row.content).take(8) {
            let digest = fingerprint(&key, code);
            if wanted[row.id.as_str()].contains(digest.as_str()) {
                result.insert((row.id.clone(), digest), code.to_owned());
            }
        }
    }
    result
}
