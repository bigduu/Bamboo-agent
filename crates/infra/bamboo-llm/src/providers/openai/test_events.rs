use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tracing::{span, Event, Metadata, Subscriber};

pub(super) type Fields = BTreeMap<String, String>;

#[derive(Clone)]
pub(super) struct Events {
    target: &'static str,
    pub(super) captured: Arc<Mutex<Vec<Fields>>>,
}

impl Events {
    pub(super) fn new(target: &'static str) -> Self {
        Self {
            target,
            captured: Arc::default(),
        }
    }
}

impl Subscriber for Events {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == self.target
    }

    fn event(&self, event: &Event<'_>) {
        let mut fields = Fields::new();
        event.record(
            &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                fields.insert(field.name().to_owned(), format!("{value:?}"));
            },
        );
        self.captured.lock().unwrap().push(fields);
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}
