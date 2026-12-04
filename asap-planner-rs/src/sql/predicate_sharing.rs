//! Workload-level sharing for states that differ only by a literal resource
//! predicate.
//!
//! A dashboard commonly instantiates the same panel for many prefixes or ASNs.
//! Maintaining one filtered state per literal makes state and ingest work grow
//! linearly with the number of resources.  This pass replaces such states with
//! one state grouped by the predicate column.  The original query registration
//! remains unchanged; the query engine applies the literal as a residual and
//! projects the internal grouping column out of the result.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use indexmap::IndexMap;
use sql_utilities::ast_matching::spatial_filter::literal_equality_lifts;

use crate::planner::agg_config::IntermediateAggConfig;

#[derive(Debug, Clone)]
struct LiftMember {
    old_key: String,
    literal: String,
}

#[derive(Debug, Clone)]
struct LiftGroup {
    shared: IntermediateAggConfig,
    lifted_column: String,
    members: Vec<LiftMember>,
}

fn bounded_domain_filter(remainder: &str, column: &str, literals: &BTreeSet<&str>) -> String {
    let domain = literals
        .iter()
        .map(|literal| format!("'{literal}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let guard = format!("{column} IN ({domain})");
    if remainder.trim().is_empty() {
        guard
    } else {
        format!("{} AND {guard}", remainder.trim())
    }
}

/// Rewrites otherwise-identical states whose filters differ only by one
/// literal equality into a single grouped state.
///
/// Returns the number of physical states removed.  A lift is only selected
/// when it shares at least two distinct literal values, and overlapping
/// opportunities are resolved deterministically by preferring the group that
/// eliminates the most states.
pub fn lift_shared_literal_predicates(
    dedup_map: &mut IndexMap<String, IntermediateAggConfig>,
    query_keys_map: &mut IndexMap<String, Vec<(String, Option<u64>)>>,
) -> usize {
    let original_state_count = dedup_map.len();
    let mut candidates: BTreeMap<String, LiftGroup> = BTreeMap::new();

    for (old_key, config) in dedup_map.iter() {
        for (column, literal, remainder) in literal_equality_lifts(&config.spatial_filter) {
            let mut shared = config.clone();
            shared.spatial_filter = remainder;
            // A keyed accumulator already partitions its state by every
            // aggregated label.  Reuse that physical dimension instead of
            // adding a duplicate outer grouping column (which would inflate
            // keys and make specialized keyed serving paths lose the
            // relationship between the predicate and the inner key).
            if !shared.grouping_labels.labels.contains(&column)
                && !shared.aggregated_labels.labels.contains(&column)
            {
                shared.grouping_labels.push(column.clone());
            }
            let shared_key = shared.identifying_key();
            candidates
                .entry(shared_key)
                .or_insert_with(|| LiftGroup {
                    shared,
                    lifted_column: column,
                    members: Vec::new(),
                })
                .members
                .push(LiftMember {
                    old_key: old_key.clone(),
                    literal,
                });
        }
    }

    let mut groups = candidates.into_iter().collect::<Vec<_>>();
    groups.sort_by(|(left_key, left), (right_key, right)| {
        right
            .members
            .len()
            .cmp(&left.members.len())
            .then_with(|| left_key.cmp(right_key))
    });

    let mut claimed = HashSet::new();
    let mut replacements = HashMap::new();
    let mut selected = Vec::new();

    for (_candidate_key, mut group) in groups {
        let distinct_states = group
            .members
            .iter()
            .map(|member| member.old_key.as_str())
            .collect::<HashSet<_>>();
        let distinct_literals = group
            .members
            .iter()
            .map(|member| member.literal.as_str())
            .collect::<BTreeSet<_>>();
        if distinct_states.len() < 2
            || distinct_literals.len() < 2
            // The spatial-filter parser does not currently unescape doubled
            // SQL quotes. Do not manufacture a guard it cannot evaluate.
            || distinct_literals.iter().any(|literal| literal.contains('\''))
            || distinct_states.iter().any(|key| claimed.contains(*key))
        {
            continue;
        }

        // Grouping by the lifted resource without retaining its workload
        // domain would maintain one accumulator for *every* value observed
        // in the stream. For high-cardinality BGP prefixes that can turn a
        // four-resource dashboard into millions of fixed-size sketches.
        // Keep the shared state bounded to exactly the literals represented
        // by the registrations that selected it.
        group.shared.spatial_filter = bounded_domain_filter(
            &group.shared.spatial_filter,
            &group.lifted_column,
            &distinct_literals,
        );
        let shared_key = group.shared.identifying_key();

        for old_key in distinct_states {
            claimed.insert(old_key.to_string());
            replacements.insert(old_key.to_string(), shared_key.clone());
        }
        selected.push((shared_key, group.shared));
    }

    if replacements.is_empty() {
        return 0;
    }

    for (shared_key, config) in selected {
        dedup_map.entry(shared_key).or_insert(config);
    }
    for bindings in query_keys_map.values_mut() {
        for (state_key, _) in bindings.iter_mut() {
            if let Some(replacement) = replacements.get(state_key) {
                *state_key = replacement.clone();
            }
        }
        bindings.dedup();
    }

    let referenced = query_keys_map
        .values()
        .flat_map(|bindings| bindings.iter().map(|(key, _)| key))
        .cloned()
        .collect::<HashSet<_>>();
    dedup_map.retain(|key, _| referenced.contains(key));
    original_state_count.saturating_sub(dedup_map.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_types::enums::WindowType;
    use promql_utilities::data_model::KeyByLabelNames;
    use promql_utilities::query_logics::enums::AggregationType;

    fn state(prefix: &str) -> IntermediateAggConfig {
        IntermediateAggConfig {
            aggregation_type: AggregationType::MultipleSum,
            aggregation_sub_type: "count".into(),
            window_type: WindowType::Tumbling,
            window_size_ms: 300_000,
            slide_interval_ms: 300_000,
            offset_ms: 0,
            spatial_filter: format!(
                "collector = 'rrc00' AND operation = 'A' AND prefix = '{prefix}'"
            ),
            metric: "bgp.__event_count__".into(),
            table_name: Some("bgp".into()),
            value_column: None,
            parameters: HashMap::new(),
            rollup_labels: KeyByLabelNames::empty(),
            grouping_labels: KeyByLabelNames::new(vec!["peer_asn".into()]),
            aggregated_labels: KeyByLabelNames::empty(),
        }
    }

    #[test]
    fn prefix_variants_share_one_grouped_state() {
        let first = state("10.0.0.0/8");
        let second = state("192.0.2.0/24");
        let first_key = first.identifying_key();
        let second_key = second.identifying_key();
        let mut states = IndexMap::from([(first_key.clone(), first), (second_key.clone(), second)]);
        let mut queries = IndexMap::from([
            ("query-a".into(), vec![(first_key, Some(3))]),
            ("query-b".into(), vec![(second_key, Some(3))]),
        ]);

        assert_eq!(lift_shared_literal_predicates(&mut states, &mut queries), 1);
        assert_eq!(states.len(), 1);
        let (shared_key, shared) = states.first().unwrap();
        assert_eq!(
            shared.spatial_filter,
            "collector = 'rrc00' AND operation = 'A' AND prefix IN ('10.0.0.0/8', '192.0.2.0/24')"
        );
        assert_eq!(shared.grouping_labels.labels, vec!["peer_asn", "prefix"]);
        assert!(queries
            .values()
            .all(|bindings| bindings[0].0 == *shared_key));
    }

    #[test]
    fn a_single_literal_is_not_lifted() {
        let only = state("10.0.0.0/8");
        let key = only.identifying_key();
        let mut states = IndexMap::from([(key.clone(), only)]);
        let mut queries = IndexMap::from([("query-a".into(), vec![(key, Some(3))])]);

        assert_eq!(lift_shared_literal_predicates(&mut states, &mut queries), 0);
        assert_eq!(states.len(), 1);
        assert_eq!(
            states.first().unwrap().1.spatial_filter,
            "collector = 'rrc00' AND operation = 'A' AND prefix = '10.0.0.0/8'"
        );
    }

    #[test]
    fn reuses_an_existing_aggregated_resource_dimension() {
        let mut first = state("10.0.0.0/8");
        first.grouping_labels = KeyByLabelNames::empty();
        first.aggregated_labels = KeyByLabelNames::new(vec!["prefix".into()]);
        let mut second = first.clone();
        second.spatial_filter = second.spatial_filter.replace("10.0.0.0/8", "192.0.2.0/24");
        let first_key = first.identifying_key();
        let second_key = second.identifying_key();
        let mut states = IndexMap::from([(first_key.clone(), first), (second_key.clone(), second)]);
        let mut queries = IndexMap::from([
            ("query-a".into(), vec![(first_key, None)]),
            ("query-b".into(), vec![(second_key, None)]),
        ]);

        assert_eq!(lift_shared_literal_predicates(&mut states, &mut queries), 1);
        let shared = &states.first().unwrap().1;
        assert!(shared.grouping_labels.labels.is_empty());
        assert_eq!(shared.aggregated_labels.labels, vec!["prefix"]);
        assert_eq!(
            shared.spatial_filter,
            "collector = 'rrc00' AND operation = 'A' AND prefix IN ('10.0.0.0/8', '192.0.2.0/24')"
        );
    }
}
