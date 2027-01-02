//! Borrow typed fields from JSON values or objects without coercion.

use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashMap};

/// Missing keys, non-objects and values of the wrong type yield `None`.
/// Strings are returned verbatim. Callers own trimming and default policy.
pub trait JsonFields {
    fn json_field(&self, key: &str) -> Option<&Value>;
    fn json_field_mut(&mut self, key: &str) -> Option<&mut Value>;

    fn array_field_mut(&mut self, key: &str) -> Option<&mut Vec<Value>> {
        self.json_field_mut(key)?.as_array_mut()
    }

    fn object_field_mut(&mut self, key: &str) -> Option<&mut Map<String, Value>> {
        self.json_field_mut(key)?.as_object_mut()
    }

    fn str_field(&self, key: &str) -> Option<&str> {
        self.json_field(key)?.as_str()
    }

    fn u64_field(&self, key: &str) -> Option<u64> {
        self.json_field(key)?.as_u64()
    }

    fn bool_field(&self, key: &str) -> Option<bool> {
        self.json_field(key)?.as_bool()
    }

    fn array_field(&self, key: &str) -> Option<&Vec<Value>> {
        self.json_field(key)?.as_array()
    }

    fn object_field(&self, key: &str) -> Option<&Map<String, Value>> {
        self.json_field(key)?.as_object()
    }
}

impl JsonFields for Value {
    fn json_field(&self, key: &str) -> Option<&Value> {
        self.get(key)
    }

    fn json_field_mut(&mut self, key: &str) -> Option<&mut Value> {
        self.get_mut(key)
    }
}

impl JsonFields for Map<String, Value> {
    fn json_field(&self, key: &str) -> Option<&Value> {
        self.get(key)
    }

    fn json_field_mut(&mut self, key: &str) -> Option<&mut Value> {
        self.get_mut(key)
    }
}

impl JsonFields for BTreeMap<String, Value> {
    fn json_field(&self, key: &str) -> Option<&Value> {
        self.get(key)
    }

    fn json_field_mut(&mut self, key: &str) -> Option<&mut Value> {
        self.get_mut(key)
    }
}

impl<S: std::hash::BuildHasher> JsonFields for HashMap<String, Value, S> {
    fn json_field(&self, key: &str) -> Option<&Value> {
        self.get(key)
    }

    fn json_field_mut(&mut self, key: &str) -> Option<&mut Value> {
        self.get_mut(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn mutable_lookups_only_edit_existing_containers_of_the_requested_type() {
        let mut doc = json!({"a": [], "o": {"s": "value"}, "z": null, "n": 7});
        let mut map = doc.as_object().unwrap().clone();
        let mut tree: BTreeMap<_, _> = map.clone().into_iter().collect();
        let mut hash: HashMap<_, _> = map.clone().into_iter().collect();
        for parent in [
            &mut doc as &mut dyn JsonFields,
            &mut map,
            &mut tree,
            &mut hash,
        ] {
            assert!(parent.array_field_mut("missing").is_none());
            assert!(parent.json_field("missing").is_none());
            assert!(parent.object_field_mut("n").is_none());
            assert!(parent.array_field_mut("z").is_none());
            parent.array_field_mut("a").unwrap().push(json!(true));
            parent.object_field_mut("o").unwrap().remove("s");
            assert_eq!(parent.json_field("a"), Some(&json!([true])));
            assert_eq!(parent.json_field("o"), Some(&json!({})));
            assert_eq!(parent.u64_field("n"), Some(7));
            assert_eq!(parent.json_field("z"), Some(&Value::Null));
        }
    }

    #[test]
    fn typed_fields_match_serde_json_without_coercing_or_trimming() {
        let doc =
            json!({"s":"  hi  ", "n":u64::MAX, "b":false, "a":[1], "o":{}, "z":null, "neg":-1});
        let object = doc.as_object().unwrap();
        let extras: BTreeMap<_, _> = object.clone().into_iter().collect();
        let protocol_extras: HashMap<_, _> = object.clone().into_iter().collect();
        assert_eq!(protocol_extras.str_field("s"), Some("  hi  "));
        for parent in [
            &doc as &dyn JsonFields,
            object,
            &extras,
            &protocol_extras,
            &Value::Null,
            &json!([1]),
        ] {
            for key in ["s", "n", "b", "a", "o", "z", "neg", "absent"] {
                let raw = parent.json_field(key);
                assert_eq!(parent.str_field(key), raw.and_then(Value::as_str));
                assert_eq!(parent.u64_field(key), raw.and_then(Value::as_u64));
                assert_eq!(parent.bool_field(key), raw.and_then(Value::as_bool));
                assert_eq!(parent.array_field(key), raw.and_then(Value::as_array));
                assert_eq!(parent.object_field(key), raw.and_then(Value::as_object));
            }
        }
        assert_eq!(doc.str_field("s"), Some("  hi  "));
        assert_eq!(extras.u64_field("n"), Some(u64::MAX));
        assert_eq!(object.bool_field("b"), Some(false));
        assert_eq!(doc.u64_field("neg"), None);
    }
}
