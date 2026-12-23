//! Totals belong to the provider instance. Keep all samples and tokens out.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

#[derive(Clone, Default, PartialEq, Debug, serde::Serialize)]
pub struct Activity {
    pub requests: u64,
    pub replacements: u64,
    pub restored_text: u64,
    pub restored_tool_arguments: u64,
    pub by_category: BTreeMap<String, u64>,
}

impl Activity {
    pub fn merge(&mut self, other: Self) {
        self.requests = self.requests.saturating_add(other.requests);
        self.replacements = self.replacements.saturating_add(other.replacements);
        self.restored_text = self.restored_text.saturating_add(other.restored_text);
        self.restored_tool_arguments = self
            .restored_tool_arguments
            .saturating_add(other.restored_tool_arguments);
        for (label, n) in other.by_category {
            let total = self.by_category.entry(label).or_default();
            *total = total.saturating_add(n);
        }
    }

    pub(super) fn record(&mut self, label: &str, count: usize) {
        if count == 0 {
            return;
        }
        self.requests = 1;
        self.replacements += count as u64;
        *self.by_category.entry(label.to_owned()).or_default() += count as u64;
    }
}

#[derive(Clone, Default)]
pub(crate) struct Counters(Arc<Mutex<Activity>>);

impl Counters {
    pub(crate) fn snapshot(&self) -> Activity {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub(super) fn add(&self, delta: Activity) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .merge(delta);
    }
}
