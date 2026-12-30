//! One listener, one approval. The confirmation code is derived separately at
//! each end and is never sent on the LAN or included in the Host snapshot.
use super::{error, transport, Admission, Hello, Task};
use crate::AppError;
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use std::{net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::{sync::Mutex, time::timeout};
use uuid::Uuid;

pub(super) const WINDOW: Duration = Duration::from_secs(300);
const MAX_PENDING: usize = 4;

pub(super) struct Offer {
    link: String,
    fingerprint: String,
    advertised: bool,
    expires: DateTime<Utc>,
    pending: Arc<Mutex<Vec<Admission>>>,
    listener: Task,
}

impl Offer {
    pub async fn open(address: Ipv4Addr, advertised: bool) -> Result<Self, AppError> {
        let invitation = transport::listen(address, advertised)
            .await
            .map_err(|_| error("Cannot open pairing invitation on this interface"))?;
        let link = invitation.link.clone();
        let fingerprint = invitation.fingerprint.clone();
        let expires = Utc::now() + WINDOW;
        let pending = Arc::new(Mutex::new(Vec::<Admission>::new()));
        let queue = pending.clone();
        let listener = Task(tokio::spawn(async move {
            let _ = timeout(WINDOW, async {
                loop {
                    let Ok(mut channel) = invitation.accept().await else {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    };
                    let Ok(Ok(hello)) =
                        timeout(Duration::from_secs(5), channel.receive::<Hello>()).await
                    else {
                        continue;
                    };
                    let mut list = queue.lock().await;
                    list.retain(|a|!a.claim.is_closed());
                    if list.len() < MAX_PENDING && hello.valid() {
                        let (claim,receive)=tokio::sync::oneshot::channel();
                        list.push(Admission {
                            id: Uuid::new_v4().to_string(),
                            hello,
                            claim,
                            code:channel.code(),
                        });
                        // The only valid next message is a grant from the Host.
                        // EOF or unsolicited guest input withdraws this request.
                        tokio::spawn(async move {
                            tokio::select! {
                                sender=receive=>if let Ok(sender)=sender { let _=sender.send(channel); },
                                _=channel.receive::<Value>()=>(),
                            }
                        });
                    }
                }
            })
            .await;
            queue.lock().await.clear();
        }));
        Ok(Self {
            link,
            fingerprint,
            advertised,
            expires,
            pending,
            listener,
        })
    }

    pub fn expired(&self) -> bool {
        self.expires <= Utc::now() || self.listener.0.is_finished()
    }

    pub async fn status(&self) -> Value {
        let pending: Vec<_> = self
            .pending
            .lock()
            .await
            .iter()
            .filter(|r| !r.claim.is_closed())
            .map(|r| json!({"id":r.id,"label":r.hello.label,"mode":r.hello.mode}))
            .collect();
        json!({"link":self.link,"fingerprint":self.fingerprint,"advertised":self.advertised,"expires_at":self.expires,"pending":pending})
    }

    // Consume the offer even on a wrong code. Retrying needs a fresh certificate.
    pub async fn confirm(self, id: &str, code: &str) -> Result<Admission, AppError> {
        if self.expired() {
            return Err(AppError::ConfigFieldConflict);
        }
        let mut requests = self.pending.lock().await;
        let i = requests
            .iter()
            .position(|r| r.id == id)
            .ok_or(AppError::ConfigFieldConflict)?;
        let request = requests.swap_remove(i);
        if request.code != code {
            return Err(error(
                "Confirmation code did not match. Create a new invitation.",
            ));
        }
        Ok(request)
    }
}
