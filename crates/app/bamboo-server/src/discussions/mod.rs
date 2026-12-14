//! A discussion binds independent Sessions to a shared message history.
//! Targeted posts are delivered into each recipient's own Session Inbox.
use std::path::Path;
use std::sync::Arc;

use bamboo_domain::{Session, SessionCallerReference, SessionInboxPort, Storage};
use bamboo_engine::SessionActivationRouter;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::error::AppError;

mod delivery;
pub(crate) mod guests;
mod guide;
pub(crate) mod http;
mod management;
mod mentions;
mod store;
#[cfg(test)]
mod tests;
mod tool;

pub(crate) use tool::DiscussionTool;
pub(crate) const FEATURE: &str = "agent_discussions_v1";
pub(crate) const MULTIPLE_MENTIONS_FEATURE: &str = "agent_discussion_multi_mentions_v1";
pub(crate) const PARTICIPATION_FEATURE: &str = "agent_discussion_participation_v1";
pub(crate) const ACTIVITY_FEATURE: &str = "agent_discussion_activity_v1";
pub(crate) const MANAGEMENT_FEATURE: &str = "agent_discussion_management_v1";
const MAX_GROUPS: usize = 16;
const MAX_MEMBERS: usize = 24;
const MAX_MESSAGES: usize = 1_000;
const MAX_PAGE: usize = 32;
const MAX_BODY: usize = 4_096;

type Result<T> = std::result::Result<T, AppError>;

fn internal(error: impl std::fmt::Display) -> AppError {
    tracing::warn!(%error, "discussion operation failed");
    AppError::InternalError(anyhow::anyhow!("Discussion operation failed"))
}

fn invalid(reason: &str) -> AppError {
    AppError::BadRequest(reason.into())
}

fn bounded(value: &str, max: usize, reason: &str) -> Result<()> {
    if value.trim().is_empty() || value.len() > max || value.contains('\0') {
        return Err(invalid(reason));
    }
    Ok(())
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Member {
    pub id: Uuid,
    pub name: String,
    pub role: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    guest_kind: Option<AuthorKind>,
}

impl Member {
    fn validate(&self) -> Result<()> {
        bounded(
            &self.name,
            96,
            "Enter a display name of up to 96 UTF-8 bytes",
        )?;
        bounded(&self.role, 512, "Enter a role of up to 512 UTF-8 bytes")
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Settings {
    pub session_id: String,
    pub name: String,
    pub role: String,
    #[serde(default)]
    pub wake_on_mention: bool,
    #[serde(default)]
    pub auto_participate: bool,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Group {
    name: String,
    // A member Session can predate the group. Leave legacy creation times unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    created_at: Option<DateTime<Utc>>,
    #[serde(default)]
    revision: u64,
    #[serde(default)]
    placement: Option<management::Placement>,
    messages: Vec<Message>,
    #[serde(default)]
    guests: guests::Guests,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Binding {
    group_id: Uuid,
    title: Option<String>,
    member: Member,
    session_id: String,
    session_birth: DateTime<Utc>,
    wake_on_mention: bool,
    delivery_cursor: u64,
    #[serde(default)]
    auto_participate: bool,
    #[serde(default)]
    participation_after: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    participation_start: Option<ParticipationStart>,
}

#[derive(Clone, Serialize, Deserialize)]
struct ParticipationStart {
    id: Uuid,
    created_at: DateTime<Utc>,
}

impl ParticipationStart {
    fn new() -> Self {
        Self {
            id: Uuid::new_v4(),
            created_at: Utc::now(),
        }
    }
}

#[derive(Serialize)]
pub(super) struct BindingSummary {
    #[serde(flatten)]
    recency: Recency,
    revision: u64,
    archived: bool,
    placement: Option<management::Placement>,
    group_id: Uuid,
    title: String,
    member: Member,
    session_id: String,
    wake_on_mention: bool,
    can_add_members: bool,
    can_manage_members: bool,
    local_members: Vec<LocalMemberSession>,
}

#[derive(Serialize)]
struct LocalMemberSession {
    member_id: Uuid,
    session_id: String,
    session_birth: DateTime<Utc>,
    auto_participate: bool,
}

impl Binding {
    fn follows_group_message(&self, sequence: u64) -> bool {
        self.auto_participate && sequence > self.participation_after
    }

    fn matches_session(&self, session_id: &str, birth: DateTime<Utc>) -> bool {
        self.session_id == session_id && self.session_birth == birth
    }

    fn same_agent(&self, other: &Self) -> bool {
        self.member.name == other.member.name
            && self.member.role == other.member.role
            && self.matches_session(&other.session_id, other.session_birth)
            && self.wake_on_mention == other.wake_on_mention
            && self.auto_participate == other.auto_participate
    }
}

fn summary(state: &store::State, primary: &Binding) -> Option<BindingSummary> {
    let group = state.groups.get(&primary.group_id)?;
    Some(summary_for(state, primary, group))
}

fn summary_for(state: &store::State, primary: &Binding, group: &Group) -> BindingSummary {
    BindingSummary {
        recency: group.recency(),
        revision: group.revision,
        archived: state.archived.contains_key(&primary.group_id),
        placement: group.placement.clone(),
        group_id: primary.group_id,
        title: group.name.clone(),
        member: primary.member.clone(),
        session_id: primary.session_id.clone(),
        wake_on_mention: primary.wake_on_mention,
        can_add_members: true,
        can_manage_members: true,
        local_members: state
            .group_bindings(primary.group_id)
            .map(|binding| LocalMemberSession {
                member_id: binding.member.id,
                session_id: binding.session_id.clone(),
                session_birth: binding.session_birth,
                auto_participate: binding.auto_participate,
            })
            .collect(),
    }
}

fn group_summary(state: &store::State, id: Uuid) -> Result<BindingSummary> {
    state
        .bindings
        .get(&id)
        .and_then(|binding| summary(state, binding))
        .ok_or_else(binding_unavailable)
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum AuthorKind {
    Human,
    Agent,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Post {
    pub operation_id: Uuid,
    pub text: String,
    pub mention: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mentions: Vec<Uuid>,
}

impl Post {
    fn validate(&self) -> Result<()> {
        bounded(
            &self.text,
            MAX_BODY,
            "Enter a message of up to 4,096 UTF-8 bytes",
        )?;
        if self.mentions.len() > MAX_MEMBERS
            || (self.mention.is_some() && !self.mentions.is_empty())
        {
            return Err(invalid(
                "Use mention or mentions to select discussion recipients",
            ));
        }
        if self
            .mentions
            .iter()
            .enumerate()
            .any(|(index, id)| self.mentions[..index].contains(id))
        {
            return Err(invalid("Select each discussion recipient once"));
        }
        Ok(())
    }

    fn recipients(&self) -> impl Iterator<Item = Uuid> + '_ {
        self.mention
            .into_iter()
            .chain(self.mentions.iter().copied())
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Message {
    sequence: u64,
    created_at: DateTime<Utc>,
    author: Member,
    kind: AuthorKind,
    post: Post,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mention_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mention_role: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    mention_members: Vec<Member>,
}

impl Message {
    fn mentions(&self, id: Uuid) -> bool {
        self.post.recipients().any(|recipient| recipient == id)
            || self.mention_members.iter().any(|member| member.id == id)
    }

    fn recipient_role(&self, id: Uuid) -> Option<&str> {
        if self.post.mention == Some(id) {
            self.mention_role.as_deref()
        } else {
            self.mention_members
                .iter()
                .find(|member| member.id == id)
                .map(|member| member.role.as_str())
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Page {
    group_id: Uuid,
    title: String,
    members: Vec<Member>,
    messages: Vec<Message>,
    last_sequence: u64,
}

#[derive(Serialize)]
struct Roster {
    group_id: Uuid,
    you: Uuid,
    members: Vec<RosterMember>,
}

#[derive(Serialize)]
struct RosterMember {
    id: Uuid,
    name: String,
    role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    kind: Option<AuthorKind>,
}

#[derive(Clone, Serialize)]
pub(super) struct Activity {
    group_id: Uuid,
    member_id: Uuid,
    #[serde(flatten)]
    recency: Recency,
    last_incoming_sequence: u64,
}

#[derive(Clone, Serialize)]
struct Recency {
    created_at: Option<DateTime<Utc>>,
    last_message_at: Option<DateTime<Utc>>,
    last_sequence: u64,
}

impl Group {
    // Both owner projections follow the shared transcript, including the owner's
    // own messages. Incoming-only activity is for unread counts.
    fn recency(&self) -> Recency {
        Recency {
            created_at: self.created_at,
            last_message_at: self.messages.last().map(|message| message.created_at),
            last_sequence: self.messages.len() as u64,
        }
    }

    fn page(&self, group_id: Uuid, members: Vec<Member>, after: Option<u64>) -> Page {
        let last = self.messages.len();
        let start = after.map_or(last.saturating_sub(MAX_PAGE), |after| {
            usize::try_from(after).unwrap_or(usize::MAX).min(last)
        });
        Page {
            group_id,
            title: self.name.clone(),
            members,
            messages: self
                .messages
                .iter()
                .skip(start)
                .take(MAX_PAGE)
                .cloned()
                .collect(),
            last_sequence: last as u64,
        }
    }
}

impl store::State {
    fn room_for_session(
        &self,
        group_id: Uuid,
        session_id: &str,
        session_birth: DateTime<Utc>,
    ) -> Result<(&Group, &Binding)> {
        let group = self.groups.get(&group_id).ok_or_else(binding_unavailable)?;
        let binding = self
            .group_bindings(group_id)
            .find(|binding| binding.matches_session(session_id, session_birth))
            .ok_or_else(binding_unavailable)?;
        Ok((group, binding))
    }

    fn discussion_activity(&self) -> Vec<Activity> {
        self.bindings
            .values()
            .filter(|binding| binding.title.is_some())
            .filter_map(|binding| {
                let group = self.groups.get(&binding.group_id)?;
                let member_id = binding.member.id;
                let last_incoming_sequence = group
                    .messages
                    .iter()
                    .rfind(|message| {
                        message.kind == AuthorKind::Agent || message.author.id != member_id
                    })
                    .map_or(0, |message| message.sequence);
                Some(Activity {
                    group_id: binding.group_id,
                    member_id,
                    recency: group.recency(),
                    last_incoming_sequence,
                })
            })
            .collect()
    }

    fn group_members<'a>(
        &'a self,
        room: Uuid,
        group: &'a Group,
    ) -> impl Iterator<Item = &'a Member> {
        self.group_bindings(room)
            .map(|binding| &binding.member)
            .chain(group.guests.members())
    }

    fn publish(
        &mut self,
        room: Uuid,
        author: Member,
        kind: AuthorKind,
        post: &Post,
        can_read: bool,
    ) -> Result<Message> {
        let group = self.groups.get(&room).ok_or_else(binding_unavailable)?;
        if let Some(message) = group.messages.iter().find(|message| {
            message.author.id == author.id && message.post.operation_id == post.operation_id
        }) {
            if &message.post == post && message.kind == kind {
                guests::require(can_read || message.mention_members.is_empty())?;
                return Ok(message.clone());
            }
            return Err(invalid(
                "An operation ID is already bound to a different message",
            ));
        }
        let mut recipients = post
            .recipients()
            .map(|id| {
                self.group_members(room, group)
                    .find(|member| {
                        member.id == id && (kind == AuthorKind::Human || id != author.id)
                    })
                    .cloned()
                    .ok_or_else(|| invalid("Select a recipient in this discussion"))
            })
            .collect::<Result<Vec<_>>>()?;
        if recipients.is_empty() && kind == AuthorKind::Agent && can_read {
            let members: Vec<_> = self.group_members(room, group).collect();
            recipients = mentions::resolve(&post.text, &members, author.id);
        }
        let single = if post.mention.is_some() {
            recipients.pop()
        } else {
            None
        };
        let group = self.groups.get_mut(&room).ok_or_else(binding_unavailable)?;
        if group.messages.len() >= MAX_MESSAGES {
            return Err(invalid("This discussion has reached its message limit"));
        }
        let message = Message {
            sequence: group.messages.len() as u64 + 1,
            created_at: Utc::now(),
            author,
            kind,
            post: post.clone(),
            mention_name: single.as_ref().map(|member| member.name.clone()),
            mention_role: single.map(|member| member.role),
            mention_members: recipients,
        };
        group.messages.push(message.clone());
        Ok(message)
    }
}

#[derive(Clone)]
pub(crate) struct Discussions {
    store: store::Store,
    storage: Arc<dyn Storage>,
    inbox: Arc<dyn SessionInboxPort>,
    activation: Arc<SessionActivationRouter>,
    // Serialize local membership changes with enrollment of a mention in the Inbox.
    membership: Arc<Mutex<()>>,
}

impl Discussions {
    pub(crate) fn new(
        home: &Path,
        storage: Arc<dyn Storage>,
        inbox: Arc<dyn SessionInboxPort>,
        activation: Arc<SessionActivationRouter>,
    ) -> Self {
        Self {
            store: store::Store::new(home),
            storage,
            inbox,
            activation,
            membership: Arc::new(Mutex::new(())),
        }
    }

    async fn root(&self, session_id: &str) -> Result<Session> {
        bamboo_domain::validate_supervisor_target_id(session_id)
            .map_err(|_| invalid("Select a valid local Session"))?;
        let session = self
            .storage
            .load_runtime_control_plane(session_id)
            .await
            .map_err(internal)?
            .ok_or_else(|| AppError::NotFound("Local Session".into()))?;
        if !SessionCallerReference::from(&session).is_ordinary_root() {
            return Err(invalid("Select an ordinary local Root Session"));
        }
        session.check_execution_compatibility().map_err(internal)?;
        Ok(session)
    }

    async fn proposal(
        &self,
        id: Uuid,
        title: Option<String>,
        settings: Settings,
    ) -> Result<Binding> {
        let member = Member {
            id: Uuid::new_v4(),
            name: settings.name.trim().into(),
            role: settings.role.trim().into(),
            guest_kind: None,
        };
        member.validate()?;
        let session = self.root(&settings.session_id).await?;
        Ok(Binding {
            group_id: id,
            title,
            member,
            session_id: session.id,
            session_birth: session.created_at,
            wake_on_mention: settings.wake_on_mention,
            delivery_cursor: 0,
            auto_participate: settings.auto_participate,
            participation_after: 0,
            participation_start: settings.auto_participate.then(ParticipationStart::new),
        })
    }

    async fn create(&self, id: Uuid, title: String, settings: Settings) -> Result<BindingSummary> {
        let title = title.trim().to_owned();
        bounded(
            &title,
            160,
            "Enter a discussion name of up to 160 UTF-8 bytes",
        )?;
        let proposed = self.proposal(id, Some(title.clone()), settings).await?;
        self.store
            .update(move |state| {
                if let Some(binding) = state.bindings.get(&id) {
                    if state.groups.contains_key(&id)
                        && binding.title == proposed.title
                        && binding.same_agent(&proposed)
                    {
                        return group_summary(state, id);
                    }
                    return Err(invalid("This discussion identity is already in use"));
                }
                if state.deleted.contains(&id) {
                    return Err(invalid("This discussion identity has been retired"));
                }
                check_binding_limit(state.groups.len() + state.archived.len())?;
                state.groups.insert(
                    id,
                    Group {
                        name: title.clone(),
                        created_at: Some(Utc::now()),
                        revision: 0,
                        placement: None,
                        messages: Vec::new(),
                        guests: guests::Guests::default(),
                    },
                );
                state.bindings.insert(id, proposed.clone());
                group_summary(state, id)
            })
            .await
    }

    async fn add_member(&self, id: Uuid, settings: Settings) -> Result<BindingSummary> {
        let proposed = self.proposal(id, None, settings).await?;
        self.store
            .update(move |state| {
                let existing = state
                    .group_bindings(id)
                    .find(|binding| binding.session_id == proposed.session_id)
                    .map(|binding| binding.same_agent(&proposed));
                let group = state.groups.get(&id).ok_or_else(binding_unavailable)?;
                if let Some(same_agent) = existing {
                    if same_agent {
                        return group_summary(state, id);
                    }
                    return Err(invalid(
                        "This Session already has a member in this discussion",
                    ));
                }
                if state.group_members(id, group).count() >= MAX_MEMBERS {
                    return Err(invalid("This discussion is full"));
                }
                let mut binding = proposed.clone();
                binding.title = Some(group.name.clone());
                binding.delivery_cursor = group.messages.len() as u64;
                binding.participation_after = binding.delivery_cursor;
                state.local_members.entry(id).or_default().push(binding);
                group_summary(state, id)
            })
            .await
    }

    async fn update_member(
        &self,
        id: Uuid,
        member_id: Uuid,
        role: String,
        auto_participate: Option<bool>,
    ) -> Result<BindingSummary> {
        let role = role.trim().to_owned();
        bounded(&role, 512, "Enter a role of up to 512 UTF-8 bytes")?;
        let _membership = self.membership.lock().await;
        self.store
            .update(move |state| {
                let sequence = state
                    .groups
                    .get(&id)
                    .ok_or_else(binding_unavailable)?
                    .messages
                    .len() as u64;
                let binding = state
                    .group_bindings_mut(id)
                    .find(|binding| binding.member.id == member_id)
                    .ok_or_else(binding_unavailable)?;
                binding.member.role = role.clone();
                if let Some(enabled) =
                    auto_participate.filter(|enabled| *enabled != binding.auto_participate)
                {
                    binding.auto_participate = enabled;
                    binding.participation_after = sequence;
                    binding.participation_start = enabled.then(ParticipationStart::new);
                }
                group_summary(state, id)
            })
            .await
    }

    async fn remove_member(&self, id: Uuid, member_id: Uuid) -> Result<BindingSummary> {
        let _membership = self.membership.lock().await;
        self.store
            .update(move |state| {
                let group = state.groups.get_mut(&id).ok_or_else(binding_unavailable)?;
                if state
                    .bindings
                    .get(&id)
                    .is_some_and(|binding| binding.member.id == member_id)
                {
                    return Err(invalid("Only another local Agent can be removed"));
                }
                let removed = state.local_members.get_mut(&id).and_then(|local| {
                    let index = local
                        .iter()
                        .position(|binding| binding.member.id == member_id)?;
                    Some(local.remove(index))
                });
                if let Some(removed) = removed {
                    for message in &mut group.messages {
                        if message.post.mention == Some(member_id) && message.mention_name.is_none()
                        {
                            message.mention_name = Some(removed.member.name.clone());
                        }
                    }
                }
                group_summary(state, id)
            })
            .await
    }

    async fn view(&self, binding: &Binding, after: Option<u64>) -> Result<Page> {
        let group_id = binding.group_id;
        let member_id = binding.member.id;
        self.store
            .read(move |state| {
                let group = state
                    .groups
                    .get(&group_id)
                    .ok_or_else(binding_unavailable)?;
                if !state
                    .group_bindings(group_id)
                    .any(|binding| binding.member.id == member_id)
                {
                    return Err(binding_unavailable());
                }
                let members = state.group_members(group_id, group).cloned().collect();
                Ok(group.page(group_id, members, after))
            })
            .await
    }

    async fn publish(&self, binding: &Binding, kind: AuthorKind, post: Post) -> Result<Message> {
        post.validate()?;
        let group_id = binding.group_id;
        let member_id = binding.member.id;
        self.store
            .update(move |state| {
                let author = state
                    .group_bindings(group_id)
                    .find(|binding| binding.member.id == member_id)
                    .map(|binding| binding.member.clone())
                    .ok_or_else(binding_unavailable)?;
                state.publish(group_id, author, kind, &post, true)
            })
            .await
    }

    async fn binding(&self, id: Uuid) -> Result<Binding> {
        self.store
            .read(move |mut state| {
                if !state.groups.contains_key(&id) {
                    return Err(binding_unavailable());
                }
                state
                    .bindings
                    .remove(&id)
                    .filter(|binding| binding.title.is_some())
                    .ok_or_else(binding_unavailable)
            })
            .await
    }

    async fn bindings(&self) -> Result<Vec<Binding>> {
        self.store
            .read(|state| {
                Ok(state
                    .bindings
                    .into_values()
                    .chain(state.local_members.into_values().flatten())
                    .filter(|binding| state.groups.contains_key(&binding.group_id))
                    .collect())
            })
            .await
    }

    async fn binding_for_session(&self, id: Uuid, session: &Session) -> Result<Binding> {
        let session_id = session.id.clone();
        let birth = session.created_at;
        self.store
            .read(move |state| {
                let (_, binding) = state.room_for_session(id, &session_id, birth)?;
                Ok(binding.clone())
            })
            .await
    }

    async fn roster_for_session(&self, group_id: Uuid, session: &Session) -> Result<Roster> {
        let session_id = session.id.clone();
        let birth = session.created_at;
        self.store
            .read(move |state| {
                let (group, caller) = state.room_for_session(group_id, &session_id, birth)?;
                let local_agents = state
                    .local_members
                    .get(&group_id)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                let members = state
                    .group_members(group_id, group)
                    .map(|member| RosterMember {
                        id: member.id,
                        name: member.name.clone(),
                        role: member.role.clone(),
                        // Only a peer binding identifies an Agent-only local member. The primary
                        // member can also post as a human from the owner UI.
                        kind: member.guest_kind.or_else(|| {
                            local_agents
                                .iter()
                                .any(|binding| binding.member.id == member.id)
                                .then_some(AuthorKind::Agent)
                        }),
                    })
                    .collect();
                Ok(Roster {
                    group_id,
                    you: caller.member.id,
                    members,
                })
            })
            .await
    }

    async fn summaries(&self) -> Result<Vec<BindingSummary>> {
        self.store
            .read(|state| {
                Ok(state
                    .bindings
                    .values()
                    .filter_map(|binding| summary(&state, binding))
                    .collect())
            })
            .await
    }

    async fn activity(&self) -> Result<Vec<Activity>> {
        self.store.activity().await
    }
}

fn binding_unavailable() -> AppError {
    AppError::NotFound("Discussion binding".into())
}

fn check_binding_limit(count: usize) -> Result<()> {
    if count >= MAX_GROUPS {
        return Err(invalid("This Host has reached its discussion limit"));
    }
    Ok(())
}
