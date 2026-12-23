//! Cooperative team membership. Only the caller's current tool invocation
//! parks. A wake cannot override an approval, a runtime wait or a stop.
use super::*;
use serde_json::{json, Value};

#[derive(Clone, Serialize, Deserialize)]
pub struct Member {
    pub birth: DateTime<Utc>,
    revision: u64,
    until: Option<DateTime<Utc>>,
    reason: String,
    woken_by: Option<String>,
}
impl Member {
    pub fn state(&self) -> &'static str {
        match self.until {
            None => "retired",
            Some(t) if self.woken_by.is_none() && t > Utc::now() => "waiting",
            _ => "active",
        }
    }
}

impl Board {
    pub(super) fn unavailable(&self, a: &SessionCallerReference) -> bool {
        self.members
            .get(&a.session_id)
            .is_some_and(|m| m.birth == a.created_at && m.state() != "active")
    }
    pub(super) fn members(&self, after: Option<u64>) -> Value {
        let mut rows: Vec<_> = self
            .members
            .iter()
            .filter(|(_, m)| m.revision > after.unwrap_or(0))
            .collect();
        rows.sort_by_key(|(_, m)| m.revision);
        let next = (rows.len() > 16).then(|| rows[15].1.revision);
        let members:Vec<_>=rows.into_iter().take(16).map(|(id,m)|json!({"session_id":id,"revision":m.revision,"state":m.state(),"reason":m.reason,"until":m.until})).collect();
        json!({"members":members,"next_after":next})
    }
    pub(super) fn park(
        &mut self,
        a: &SessionCallerReference,
        reason: String,
        seconds: Option<u32>,
    ) -> io::Result<Value> {
        if reason.trim().is_empty()
            || reason.len() > 512
            || seconds.is_some_and(|s| !(1..=60).contains(&s))
        {
            return Err(other_io_error(
                "Expected a handoff or reason up to 512 bytes and wait of 1 to 60 seconds",
            ));
        }
        if !self.members.contains_key(&a.session_id) && self.members.len() >= 512 {
            return Err(other_io_error("Team member limit reached"));
        }
        let mut released = 0;
        if seconds.is_none() {
            if a.kind != SessionKind::Child {
                return Err(other_io_error("Only a Child can retire"));
            }
            // Return every advisory claim to the team in this same commit.
            // Never release an execution lease or modify a Ticket.
            let claims: Vec<_> = self
                .current
                .values()
                .filter(|n| {
                    n.kind == Kind::Claim
                        && n.author == a.session_id
                        && n.author_created_at == a.created_at
                })
                .cloned()
                .collect();
            released = claims.len();
            for n in claims {
                self.update(a, n.key, Some(n.revision), Some(Kind::Offer), Some(n.text))?;
            }
        }
        self.revision = self.revision.checked_add(1).ok_or_else(denied)?;
        let m = Member {
            birth: a.created_at,
            revision: self.revision,
            until: seconds.map(|s| Utc::now() + chrono::Duration::seconds(s.into())),
            reason,
            woken_by: None,
        };
        let result = json!({"state":m.state(),"revision":m.revision,"released":released,"instruction":"Return a final handoff now. Team retirement never settles outstanding assignments."});
        self.members.insert(a.session_id.clone(), m);
        Ok(result)
    }
    pub(super) fn wake(
        &mut self,
        a: &SessionCallerReference,
        target: String,
        revision: u64,
    ) -> io::Result<Value> {
        let m = self
            .members
            .get_mut(&target)
            .filter(|m| m.revision == revision && m.until.is_some())
            .ok_or_else(|| other_io_error("No matching voluntary wait"))?;
        if m.woken_by.as_ref() != Some(&a.session_id) {
            if m.state() != "waiting" || a.session_id == target {
                return Err(other_io_error("Wait already ended"));
            }
            m.woken_by = Some(a.session_id.clone());
        }
        Ok(json!({"signalled":true,"target":target,"revision":revision}))
    }
}

impl SessionStoreV2 {
    pub async fn team_snapshot(
        &self,
        caller: &SessionCallerReference,
    ) -> io::Result<(Vec<Note>, BTreeMap<String, Member>)> {
        self.with_board(caller, false, |b| {
            Ok((
                std::mem::take(&mut b.current).into_values().collect(),
                std::mem::take(&mut b.members),
            ))
        })
        .await
    }

    pub async fn team_unavailable(
        &self,
        caller: &SessionCallerReference,
    ) -> io::Result<Vec<(String, DateTime<Utc>)>> {
        self.with_board(caller, false, |b| {
            Ok(b.members
                .iter()
                .filter(|(_, m)| m.state() != "active")
                .map(|(id, m)| (id.clone(), m.birth))
                .collect())
        })
        .await
    }

    pub(super) async fn wait_for_team(
        &self,
        caller: &SessionCallerReference,
        revision: u64,
        seconds: u32,
    ) -> io::Result<Value> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds.into());
        loop {
            // The stored revision is the cross-process signal. No lock or
            // model call is held across this bounded sleep.
            tokio::time::sleep_until(
                deadline.min(tokio::time::Instant::now() + Duration::from_secs(1)),
            )
            .await;
            let id = caller.session_id.clone();
            let member = self
                .with_board(caller, false, move |b| {
                    b.members.remove(&id).ok_or_else(denied)
                })
                .await?;
            if member.birth != caller.created_at || member.revision != revision {
                return Err(denied());
            }
            if member.state() != "waiting" || tokio::time::Instant::now() >= deadline {
                return Ok(
                    json!({"revision":revision,"woken_by":member.woken_by,"timed_out":member.woken_by.is_none(),"next":"Search current notes and recheck dependencies."}),
                );
            }
        }
    }
}
