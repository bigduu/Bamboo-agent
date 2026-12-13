use std::collections::BTreeMap;

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    binding_unavailable, bounded, invalid, AuthorKind, Discussions, Group, Member, Message, Page,
    Post, Result, MAX_MEMBERS,
};
use crate::error::AppError;

pub(crate) const FEATURE: &str = "agent_discussion_guests_v1";
pub(crate) const TOKEN_PREFIX: &str = "bdg1_";
const INVITE_LIMIT: usize = 48;
const INVITE_LIFETIME: TimeDelta = TimeDelta::minutes(30);

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields, default)]
pub(super) struct Permissions {
    read: bool,
    post: bool,
    invite: bool,
}

impl Permissions {
    fn validate(self) -> Result<()> {
        require(self.read || self.post)
            .map_err(|_| invalid("Allow reading or posting in this discussion"))
    }

    fn can_grant(self, requested: Self) -> bool {
        self.invite
            && !requested.invite
            && (!requested.read || self.read)
            && (!requested.post || self.post)
    }
}

#[derive(Default, Deserialize, Serialize)]
pub(super) struct Guests {
    invitations: BTreeMap<String, Invitation>,
    members: BTreeMap<Uuid, Guest>,
}

impl Guests {
    pub(super) fn cancel_invitations(&mut self) {
        self.invitations.clear();
    }

    pub(super) fn members(&self) -> impl Iterator<Item = &Member> {
        self.members.values().map(|guest| &guest.member)
    }

    fn guest(&self, credential: &str) -> Result<&Guest> {
        let digest = digest(credential);
        self.members
            .values()
            .find(|guest| guest.credential_digest == digest)
            .ok_or_else(unauthorized)
    }
}

#[derive(Clone, Deserialize, Serialize)]
struct Invitation {
    expires_at: DateTime<Utc>,
    issuer: Option<Uuid>,
    permissions: Permissions,
}

#[derive(Deserialize, Serialize)]
struct Guest {
    member: Member,
    permissions: Permissions,
    credential_digest: String,
}

#[derive(Serialize)]
pub(super) struct GuestIdentity {
    member: Member,
    permissions: Permissions,
}

impl From<&Guest> for GuestIdentity {
    fn from(guest: &Guest) -> Self {
        Self {
            member: guest.member.clone(),
            permissions: guest.permissions,
        }
    }
}

#[derive(Serialize)]
pub(super) struct Membership {
    group_id: Uuid,
    title: String,
    multi_mentions: bool,
    #[serde(flatten)]
    identity: GuestIdentity,
    #[serde(skip_serializing_if = "Option::is_none")]
    token: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Redeem {
    code: String,
    name: String,
    kind: AuthorKind,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EditGuest {
    role: String,
    permissions: Permissions,
}

#[derive(Serialize)]
pub(super) struct InviteLink {
    code: String,
    expires_at: DateTime<Utc>,
}

fn digest(value: &str) -> String {
    hex::encode(Sha256::digest(value.as_bytes()))
}

fn random_secret() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}

pub(super) fn require(allowed: bool) -> Result<()> {
    if allowed {
        Ok(())
    } else {
        Err(AppError::Forbidden("Discussion permission required".into()))
    }
}

fn unauthorized() -> AppError {
    AppError::Unauthorized("Discussion guest access required".into())
}

fn invite_unavailable() -> AppError {
    AppError::NotFound("Discussion invitation".into())
}

impl Group {
    fn membership(&self, group_id: Uuid, guest: &Guest, token: Option<String>) -> Membership {
        Membership {
            group_id,
            title: self.name.clone(),
            multi_mentions: true,
            identity: guest.into(),
            token,
        }
    }
}

impl Discussions {
    pub(super) async fn invite_guest(
        &self,
        room: Uuid,
        permissions: Permissions,
        bearer: Option<String>,
    ) -> Result<InviteLink> {
        permissions.validate()?;
        let code = random_secret();
        let key = digest(&code);
        let store = if bearer.is_some() {
            self.store.for_guest()?
        } else {
            self.store.clone()
        };
        store
            .update(move |state| {
                let group = state.groups.get_mut(&room).ok_or_else(|| {
                    if bearer.is_some() {
                        unauthorized()
                    } else {
                        binding_unavailable()
                    }
                })?;
                let guests = &mut group.guests;
                let issuer = bearer
                    .as_deref()
                    .map(|credential| {
                        let guest = guests.guest(credential)?;
                        require(guest.permissions.can_grant(permissions))?;
                        Ok::<Uuid, AppError>(guest.member.id)
                    })
                    .transpose()?;
                let now = Utc::now();
                guests
                    .invitations
                    .retain(|_, invite| invite.expires_at > now);
                if guests.invitations.len() >= INVITE_LIMIT {
                    return Err(invalid(
                        "This discussion has too many outstanding invitations",
                    ));
                }
                let expires_at = now + INVITE_LIFETIME;
                guests.invitations.insert(
                    key.clone(),
                    Invitation {
                        expires_at,
                        issuer,
                        permissions,
                    },
                );
                Ok(InviteLink {
                    code: code.clone(),
                    expires_at,
                })
            })
            .await
    }

    pub(super) async fn redeem_guest(&self, room: Uuid, request: Redeem) -> Result<Membership> {
        let name = request.name.trim();
        bounded(name, 96, "Enter a display name of up to 96 UTF-8 bytes")?;
        let member = Member {
            id: Uuid::new_v4(),
            name: name.to_owned(),
            role: String::new(),
            guest_kind: Some(request.kind),
        };
        let token = format!("{TOKEN_PREFIX}{}", random_secret());
        let credential_digest = digest(&token);
        let key = digest(&request.code);
        self.store
            .for_guest()?
            .update(move |state| {
                let local_count = state.group_bindings(room).count();
                let group = state.groups.get_mut(&room).ok_or_else(invite_unavailable)?;
                let pending = group
                    .guests
                    .invitations
                    .get(&key)
                    .filter(|invite| invite.expires_at > Utc::now())
                    .ok_or_else(invite_unavailable)?;
                if let Some(issuer) = pending.issuer {
                    require(
                        group
                            .guests
                            .members
                            .get(&issuer)
                            .is_some_and(|guest| guest.permissions.can_grant(pending.permissions)),
                    )?;
                }
                if local_count + group.guests.members.len() >= MAX_MEMBERS {
                    return Err(invalid("This discussion is full"));
                }
                let guest = Guest {
                    member: member.clone(),
                    credential_digest: credential_digest.clone(),
                    permissions: pending.permissions,
                };
                let membership = group.membership(room, &guest, Some(token.clone()));
                group.guests.members.insert(member.id, guest);
                group.guests.invitations.remove(&key);
                Ok(membership)
            })
            .await
    }

    pub(super) async fn guest_membership(&self, room: Uuid, token: String) -> Result<Membership> {
        self.store
            .for_guest()?
            .read(move |state| {
                let group = state.groups.get(&room).ok_or_else(unauthorized)?;
                Ok(group.membership(room, group.guests.guest(&token)?, None))
            })
            .await
    }

    pub(super) async fn guest_view(
        &self,
        room: Uuid,
        token: String,
        after: Option<u64>,
    ) -> Result<Page> {
        self.store
            .for_guest()?
            .read(move |state| {
                let group = state.groups.get(&room).ok_or_else(unauthorized)?;
                require(group.guests.guest(&token)?.permissions.read)?;
                Ok(group.page(
                    room,
                    state.group_members(room, group).cloned().collect(),
                    after,
                ))
            })
            .await
    }

    pub(super) async fn guest_post(
        &self,
        room: Uuid,
        token: String,
        post: Post,
    ) -> Result<Message> {
        post.validate()?;
        self.store
            .for_guest()?
            .update(move |state| {
                let group = state.groups.get(&room).ok_or_else(unauthorized)?;
                let guest = group.guests.guest(&token)?;
                require(
                    guest.permissions.post
                        && (post.recipients().next().is_none() || guest.permissions.read),
                )?;
                let author = guest.member.clone();
                let kind = author.guest_kind.ok_or_else(unauthorized)?;
                let can_read = guest.permissions.read;
                state.publish(room, author, kind, &post, can_read)
            })
            .await
    }

    pub(super) async fn guest_roster(&self, room: Uuid) -> Result<Vec<GuestIdentity>> {
        self.store
            .read(move |state| {
                let group = state.groups.get(&room).ok_or_else(binding_unavailable)?;
                Ok(group
                    .guests
                    .members
                    .values()
                    .map(GuestIdentity::from)
                    .collect())
            })
            .await
    }

    pub(super) async fn edit_guest(
        &self,
        room: Uuid,
        id: Uuid,
        edit: EditGuest,
    ) -> Result<GuestIdentity> {
        let role = edit.role.trim().to_owned();
        if !role.is_empty() {
            bounded(&role, 512, "Enter a role of up to 512 UTF-8 bytes")?;
        }
        edit.permissions.validate()?;
        self.store
            .update(move |state| {
                let guests = &mut state
                    .groups
                    .get_mut(&room)
                    .ok_or_else(binding_unavailable)?
                    .guests;
                let guest = guests
                    .members
                    .get_mut(&id)
                    .ok_or_else(binding_unavailable)?;
                guest.member.role.clone_from(&role);
                guest.permissions = edit.permissions;
                let updated = GuestIdentity::from(&*guest);
                guests.invitations.retain(|_, invitation| {
                    invitation.issuer != Some(id)
                        || edit.permissions.can_grant(invitation.permissions)
                });
                Ok(updated)
            })
            .await
    }

    pub(super) async fn remove_guest(&self, room: Uuid, id: Uuid) -> Result<()> {
        self.store
            .update(move |state| {
                let guests = &mut state
                    .groups
                    .get_mut(&room)
                    .ok_or_else(binding_unavailable)?
                    .guests;
                guests.members.remove(&id);
                guests
                    .invitations
                    .retain(|_, invite| invite.issuer != Some(id));
                Ok(())
            })
            .await
    }
}
