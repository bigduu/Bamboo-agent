use std::collections::VecDeque;
use std::fmt;

use bamboo_domain::session::history::{
    is_hidden_from_ui, opens_history_tool_group, RECENT_HISTORY_MESSAGE_LIMIT,
};
use bamboo_domain::{Message, Role, Session};
use serde::de::value::{MapAccessDeserializer, SeqDeserializer, StringDeserializer};
use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum View {
    Control,
    Index,
    Recent,
}

pub(super) struct ProjectedMain {
    pub session: Session,
    pub raw_count: usize,
    pub visible_count: usize,
}

impl View {
    pub(super) fn decode(self, raw: &str) -> serde_json::Result<ProjectedMain> {
        let mut decoder = serde_json::Deserializer::from_str(raw);
        let mut main = decoder.deserialize_map(self)?;
        decoder.end()?;
        let requires_full_history = main.session.pending_question.is_some()
            || (self == View::Index
                && main
                    .session
                    .metadata
                    .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY))
            || (self == View::Index
                && main
                    .session
                    .runtime_metadata
                    .as_ref()
                    .is_some_and(|runtime| runtime.supervised_root_outcomes.is_some()));
        if requires_full_history {
            drop(main.session);
            main.session = serde_json::from_str(raw)?;
        }
        Ok(main)
    }
}

impl<'de> Visitor<'de> for View {
    type Value = ProjectedMain;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a canonical Session control plane")
    }

    fn visit_map<A: MapAccess<'de>>(self, inner: A) -> Result<Self::Value, A::Error> {
        let mut map = SessionMap {
            inner,
            view: self,
            messages: false,
            rows: Rows::default(),
        };
        let mut session = Session::deserialize(MapAccessDeserializer::new(&mut map))?;
        session.messages = map.rows.tail.into();
        session.provider_transcript = Default::default();
        Ok(ProjectedMain {
            session,
            raw_count: map.rows.raw_count,
            visible_count: map.rows.visible_count,
        })
    }
}

struct SessionMap<A> {
    inner: A,
    view: View,
    messages: bool,
    rows: Rows,
}

impl<'de, A: MapAccess<'de>> MapAccess<'de> for SessionMap<A> {
    type Error = A::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Self::Error> {
        loop {
            let Some(key) = self.inner.next_key::<String>()? else {
                return Ok(None);
            };
            if self.view == View::Control && key == "provider_transcript" {
                self.inner.next_value::<IgnoredAny>()?;
                continue;
            }
            self.messages = key == "messages";
            return seed.deserialize(StringDeserializer::new(key)).map(Some);
        }
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, Self::Error> {
        if !self.messages {
            return self.inner.next_value_seed(seed);
        }
        if self.view == View::Control {
            self.inner.next_value::<IgnoredAny>()?;
        } else {
            self.rows = self.inner.next_value_seed(MessageArray(self.view))?;
        }
        seed.deserialize(SeqDeserializer::new(std::iter::empty::<u8>()))
    }
}

#[derive(Default)]
struct Rows {
    raw_count: usize,
    visible_count: usize,
    tail: VecDeque<Message>,
}

struct MessageArray(View);

impl<'de> DeserializeSeed<'de> for MessageArray {
    type Value = Rows;

    fn deserialize<D: Deserializer<'de>>(self, decoder: D) -> Result<Rows, D::Error> {
        decoder.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for MessageArray {
    type Value = Rows;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a sequence")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Rows, A::Error> {
        let mut rows = Rows::default();
        while let Some(message) = seq.next_element::<Message>()? {
            rows.raw_count += 1;
            if self.0 == View::Index || is_hidden_from_ui(&message) {
                continue;
            }
            rows.visible_count += 1;
            let tail = &mut rows.tail;
            tail.push_back(message);
            if tail.len() > RECENT_HISTORY_MESSAGE_LIMIT {
                let cut = tail.len() - RECENT_HISTORY_MESSAGE_LIMIT;
                let cut_splits_tool_group = opens_history_tool_group(&tail[0])
                    && matches!(tail[cut].role, Role::Tool | Role::System);
                if !cut_splits_tool_group {
                    tail.drain(..cut);
                }
            }
        }
        Ok(rows)
    }
}
