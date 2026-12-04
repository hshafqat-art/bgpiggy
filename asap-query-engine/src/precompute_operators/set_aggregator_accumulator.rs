use crate::data_model::{
    AggregateCore, AggregationType, KeyByLabelValues, MergeableAccumulator,
    MultipleSubpopulationAggregate, SerializableToSink,
};
use asap_sketchlib::{message_pack_format::MessagePackCodec, SetAggregator};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(test)]
static DEEP_CLONE_COUNT: AtomicU64 = AtomicU64::new(0);

use promql_utilities::query_logics::enums::Statistic;

/// Set aggregator accumulator — wraps asap_sketchlib::sketches::SetAggregator.
/// Core struct, merge/serde logic live in `asap_sketchlib::sketches`.
/// This file retains QE-specific trait impls, KeyByLabelValues conversion,
/// and legacy deserializers.
#[derive(Debug, Clone)]
pub struct SetAggregatorAccumulator {
    pub added: HashSet<KeyByLabelValues>,
    /// Compact storage for the overwhelmingly common SQL shape where the
    /// exact-set member is one column (for example origin ASN or prefix).
    /// A `KeyByLabelValues` holding one String needs a Vec allocation, a
    /// String allocation, and two 24-byte headers. Keeping the String itself
    /// removes the Vec/header overhead from every member in large MOAS sets.
    single_values: HashSet<String>,
}

impl SetAggregatorAccumulator {
    #[cfg(test)]
    pub(crate) fn reset_deep_clone_count() {
        DEEP_CLONE_COUNT.store(0, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn deep_clone_count() -> u64 {
        DEEP_CLONE_COUNT.load(Ordering::Relaxed)
    }
    pub fn new() -> Self {
        Self {
            added: HashSet::new(),
            single_values: HashSet::new(),
        }
    }

    pub fn with_added(added: HashSet<KeyByLabelValues>) -> Self {
        let mut result = Self::new();
        for key in added {
            result.add_key(key);
        }
        result
    }

    pub fn add_key(&mut self, key: KeyByLabelValues) {
        if key.labels.len() == 1 {
            if let Some(value) = key.labels.into_iter().next() {
                self.single_values.insert(value);
            }
        } else {
            self.added.insert(key);
        }
    }

    pub fn len(&self) -> usize {
        self.single_values.len() + self.added.len()
    }

    pub fn is_empty(&self) -> bool {
        self.single_values.is_empty() && self.added.is_empty()
    }

    /// Borrow the first/only label without rebuilding `KeyByLabelValues`.
    /// SQL exact-cardinality and DISTINCT handlers use this to union compact
    /// one-column members directly.
    pub fn member_strings(&self) -> impl Iterator<Item = &str> {
        self.single_values.iter().map(String::as_str).chain(
            self.added
                .iter()
                .filter_map(|key| key.get(0).map(String::as_str)),
        )
    }

    fn into_keys(self) -> impl Iterator<Item = KeyByLabelValues> {
        self.added.into_iter().chain(
            self.single_values
                .into_iter()
                .map(|value| KeyByLabelValues::new_with_labels(vec![value])),
        )
    }

    fn keys(&self) -> impl Iterator<Item = KeyByLabelValues> + '_ {
        self.added.iter().cloned().chain(
            self.single_values
                .iter()
                .cloned()
                .map(|value| KeyByLabelValues::new_with_labels(vec![value])),
        )
    }

    pub fn deserialize_from_json(data: &Value) -> Result<Self, Box<dyn std::error::Error>> {
        let mut added = HashSet::new();

        if let Some(added_array) = data["added"].as_array() {
            for item in added_array {
                let key_data = if let Some(values) = item.get("values") {
                    values
                } else {
                    item
                };
                let key = KeyByLabelValues::deserialize_from_json(key_data)?;
                added.insert(key);
            }
        }

        Ok(Self::with_added(added))
    }

    pub fn deserialize_from_bytes(buffer: &[u8]) -> Result<Self, Box<dyn std::error::Error>> {
        let mut offset = 0;
        let mut added = HashSet::new();

        if offset + 4 > buffer.len() {
            return Err("Buffer too short for added set size".into());
        }
        let added_size = u32::from_le_bytes([
            buffer[offset],
            buffer[offset + 1],
            buffer[offset + 2],
            buffer[offset + 3],
        ]) as usize;
        offset += 4;

        for _ in 0..added_size {
            if offset + 4 > buffer.len() {
                return Err("Buffer too short for added item size".into());
            }
            let item_size = u32::from_le_bytes([
                buffer[offset],
                buffer[offset + 1],
                buffer[offset + 2],
                buffer[offset + 3],
            ]) as usize;
            offset += 4;

            if offset + item_size > buffer.len() {
                return Err("Buffer too short for added item data".into());
            }
            let key =
                KeyByLabelValues::deserialize_from_bytes(&buffer[offset..offset + item_size])?;
            offset += item_size;
            added.insert(key);
        }

        Ok(Self::with_added(added))
    }

    pub fn deserialize_from_bytes_arroyo(
        buffer: &[u8],
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let sa = SetAggregator::from_msgpack(buffer)
            .map_err(|e| -> Box<dyn std::error::Error> { e.to_string().into() })?;
        let added = sa
            .values
            .into_iter()
            .map(|s| KeyByLabelValues::from_semicolon_str(&s))
            .collect();
        Ok(Self::with_added(added))
    }

    /// Serialize to Arroyo-compatible format (MessagePack StringSet).
    /// Delegates to sketch-core's canonical wire format.
    pub fn serialize_to_bytes_arroyo(&self) -> Vec<u8> {
        let mut sa = SetAggregator::new();
        for key in self.keys() {
            sa.update(&key.to_semicolon_str());
        }
        sa.to_msgpack().unwrap_or_default()
    }
}

impl Default for SetAggregatorAccumulator {
    fn default() -> Self {
        Self::new()
    }
}

impl SerializableToSink for SetAggregatorAccumulator {
    fn serialize_to_json(&self) -> Value {
        let added_json: Vec<Value> = self.keys().map(|key| key.serialize_to_json()).collect();
        serde_json::json!({ "added": added_json })
    }

    fn serialize_to_bytes(&self) -> Vec<u8> {
        // Legacy binary format; matches deserialize_from_bytes().
        let mut buffer = Vec::new();
        buffer.extend_from_slice(&(self.len() as u32).to_le_bytes());
        for key in self.keys() {
            let key_bytes = key.serialize_to_bytes();
            buffer.extend_from_slice(&(key_bytes.len() as u32).to_le_bytes());
            buffer.extend_from_slice(&key_bytes);
        }
        buffer
    }
}

impl AggregateCore for SetAggregatorAccumulator {
    fn type_name(&self) -> &'static str {
        "SetAggregatorAccumulator"
    }

    fn clone_boxed_core(&self) -> Box<dyn AggregateCore> {
        #[cfg(test)]
        DEEP_CLONE_COUNT.fetch_add(1, Ordering::Relaxed);
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn estimated_memory_bytes(&self) -> usize {
        // Do not use the trait's serialization-based fallback here. Serializing
        // a large exact set temporarily duplicates its entire payload and can
        // itself perturb the RSS measurement we are trying to explain.
        let mut bytes = std::mem::size_of::<Self>()
            + self.added.capacity() * std::mem::size_of::<KeyByLabelValues>()
            + self.single_values.capacity() * std::mem::size_of::<String>()
            + self
                .single_values
                .iter()
                .map(String::capacity)
                .sum::<usize>();
        for key in &self.added {
            bytes += key.labels.capacity() * std::mem::size_of::<String>();
            bytes += key.labels.iter().map(String::capacity).sum::<usize>();
        }
        bytes
    }

    fn merge_with(
        &self,
        other: &dyn AggregateCore,
    ) -> Result<Box<dyn AggregateCore>, Box<dyn std::error::Error + Send + Sync>> {
        if other.get_accumulator_type() != self.get_accumulator_type() {
            return Err(format!(
                "Cannot merge SetAggregatorAccumulator with {}",
                other.get_accumulator_type()
            )
            .into());
        }

        let other_set = other
            .as_any()
            .downcast_ref::<SetAggregatorAccumulator>()
            .ok_or("Failed to downcast to SetAggregatorAccumulator")?;

        let merged = Self::merge_accumulators(vec![self.clone(), other_set.clone()])?;
        Ok(Box::new(merged))
    }

    fn get_accumulator_type(&self) -> AggregationType {
        AggregationType::SetAggregator
    }

    fn get_keys(&self) -> Option<Vec<KeyByLabelValues>> {
        Some(self.keys().collect())
    }

    fn query_statistic(
        &self,
        statistic: promql_utilities::query_logics::enums::Statistic,
        _key: &Option<KeyByLabelValues>,
        _query_kwargs: &std::collections::HashMap<String, String>,
    ) -> Result<f64, Box<dyn std::error::Error + Send + Sync>> {
        // `does_precompute_operator_support_subpopulations` treats
        // SetAggregator like HLL: one instance per key, externally
        // partitioned by the store (not one structure internally
        // multiplexing many keys) - so unlike the `MultipleSubpopulationAggregate`
        // impl below (a stub - this type was only ever read through
        // `get_keys()` before, by SELECT DISTINCT/MOAS's own "render the raw
        // member list" rendering, which never calls this), a numeric query
        // needs no key lookup at all: `self.added` already IS this one key's
        // exact member set, and its size already IS this key's cardinality.
        match statistic {
            promql_utilities::query_logics::enums::Statistic::Cardinality => Ok(self.len() as f64),
            other => {
                Err(format!("Unsupported statistic in SetAggregatorAccumulator: {other:?}").into())
            }
        }
    }
}

impl MultipleSubpopulationAggregate for SetAggregatorAccumulator {
    fn query(
        &self,
        _statistic: Statistic,
        _key: &KeyByLabelValues,
        _query_kwargs: Option<&HashMap<String, String>>,
    ) -> Result<f64, Box<dyn std::error::Error + Send + Sync>> {
        Err("SetAggregatorAccumulator does not support query operation".into())
    }

    fn clone_boxed(&self) -> Box<dyn MultipleSubpopulationAggregate> {
        Box::new(self.clone())
    }
}

impl MergeableAccumulator<SetAggregatorAccumulator> for SetAggregatorAccumulator {
    fn merge_accumulators(
        accumulators: Vec<SetAggregatorAccumulator>,
    ) -> Result<SetAggregatorAccumulator, Box<dyn std::error::Error + Send + Sync>> {
        if accumulators.is_empty() {
            return Err("No accumulators to merge".into());
        }

        let mut merged = SetAggregatorAccumulator::new();
        for accumulator in accumulators {
            for key in accumulator.into_keys() {
                merged.add_key(key);
            }
        }

        Ok(merged)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_key(service: &str) -> KeyByLabelValues {
        KeyByLabelValues::new_with_labels(vec![service.to_string()])
    }

    #[test]
    fn test_set_aggregator_creation() {
        let acc = SetAggregatorAccumulator::new();
        assert!(acc.is_empty());
    }

    #[test]
    fn test_set_aggregator_add() {
        let mut acc = SetAggregatorAccumulator::new();
        let key1 = create_test_key("web");
        let key2 = create_test_key("api");
        acc.add_key(key1.clone());
        acc.add_key(key2.clone());
        let keys = acc.get_keys().unwrap();
        assert_eq!(acc.len(), 2);
        assert!(keys.contains(&key1));
        assert!(keys.contains(&key2));
    }

    #[test]
    fn one_column_members_use_compact_storage() {
        let mut acc = SetAggregatorAccumulator::new();
        for value in 0..10_000 {
            acc.add_key(create_test_key(&format!("AS{value}")));
        }
        assert_eq!(acc.len(), 10_000);
        assert!(
            acc.added.is_empty(),
            "one-column values should avoid Vec-backed keys"
        );
        assert_eq!(acc.single_values.len(), 10_000);
        assert!(acc.member_strings().any(|value| value == "AS9999"));

        // The estimate includes the hash table, String headers and payloads.
        // The previous representation needed both a Vec<String> header and a
        // KeyByLabelValues hash-table slot per value before payload bytes.
        let bytes = AggregateCore::estimated_memory_bytes(&acc);
        assert!(
            bytes < 700_000,
            "compact set unexpectedly used {bytes} bytes"
        );
    }

    #[test]
    fn test_set_aggregator_get_keys() {
        let mut acc = SetAggregatorAccumulator::new();
        let key1 = create_test_key("web");
        let key2 = create_test_key("api");
        acc.add_key(key1.clone());
        acc.add_key(key2.clone());
        let keys = acc.get_keys().unwrap();
        assert_eq!(keys.len(), 2);
        assert!(keys.contains(&key1));
        assert!(keys.contains(&key2));
    }

    #[test]
    fn test_set_aggregator_merge() {
        let mut acc1 = SetAggregatorAccumulator::new();
        let mut acc2 = SetAggregatorAccumulator::new();
        let key1 = create_test_key("web");
        let key2 = create_test_key("api");
        let key3 = create_test_key("db");
        acc1.add_key(key1.clone());
        acc1.add_key(key2.clone());
        acc2.add_key(key2.clone());
        acc2.add_key(key3.clone());
        let merged = SetAggregatorAccumulator::merge_accumulators(vec![acc1, acc2]).unwrap();
        let keys = merged.get_keys().unwrap();
        assert_eq!(merged.len(), 3);
        assert!(keys.contains(&key1));
        assert!(keys.contains(&key2));
        assert!(keys.contains(&key3));
    }

    #[test]
    fn test_set_aggregator_query() {
        let acc = SetAggregatorAccumulator::new();
        let key = create_test_key("test");
        assert!(acc.query(Statistic::Sum, &key, None).is_err());
    }

    #[test]
    fn test_set_aggregator_serialization() {
        let mut acc = SetAggregatorAccumulator::new();
        let key1 = create_test_key("web");
        let key2 = create_test_key("api");
        acc.add_key(key1.clone());
        acc.add_key(key2.clone());

        // Test JSON serialization
        let json_value = acc.serialize_to_json();
        let deserialized = SetAggregatorAccumulator::deserialize_from_json(&json_value).unwrap();
        let keys = deserialized.get_keys().unwrap();
        assert_eq!(deserialized.len(), 2);
        assert!(keys.contains(&key1));
        assert!(keys.contains(&key2));

        // Test binary serialization
        let bytes = acc.serialize_to_bytes();
        let deserialized_bytes = SetAggregatorAccumulator::deserialize_from_bytes(&bytes).unwrap();
        let keys = deserialized_bytes.get_keys().unwrap();
        assert_eq!(deserialized_bytes.len(), 2);
        assert!(keys.contains(&key1));
        assert!(keys.contains(&key2));
    }

    #[test]
    fn test_trait_object() {
        let mut acc = SetAggregatorAccumulator::new();
        let key = create_test_key("web");
        acc.add_key(key.clone());
        let trait_obj: Box<dyn AggregateCore> = Box::new(acc);
        assert_eq!(trait_obj.type_name(), "SetAggregatorAccumulator");

        let multi_trait_obj: Box<dyn MultipleSubpopulationAggregate> =
            Box::new(SetAggregatorAccumulator::new());
        let keys = multi_trait_obj.get_keys().unwrap();
        assert_eq!(keys.len(), 0);
    }

    #[test]
    fn test_arroyo_roundtrip() {
        // Verify serialize_to_bytes_arroyo / deserialize_from_bytes_arroyo round-trip.
        // Both now delegate to sketch-core's SetAggregator which uses the same
        // StringSet { values: HashSet<String> } format as Arroyo's setaggregator_ UDF.
        let mut acc = SetAggregatorAccumulator::new();
        acc.add_key(KeyByLabelValues::new_with_labels(vec![
            "web".to_string(),
            "prod".to_string(),
        ]));
        acc.add_key(KeyByLabelValues::new_with_labels(vec!["api".to_string()]));

        let bytes = acc.serialize_to_bytes_arroyo();
        let deserialized = SetAggregatorAccumulator::deserialize_from_bytes_arroyo(&bytes).expect(
            "deserialize_from_bytes_arroyo failed — format mismatch with serialize_to_bytes_arroyo",
        );

        assert_eq!(
            deserialized.len(),
            acc.len(),
            "roundtrip changed the number of keys"
        );
        let deserialized_keys = deserialized.get_keys().unwrap();
        for key in acc.get_keys().unwrap() {
            assert!(
                deserialized_keys.contains(&key),
                "key {key:?} missing after arroyo roundtrip"
            );
        }
    }
}
