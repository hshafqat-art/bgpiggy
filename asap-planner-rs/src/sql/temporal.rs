use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};

/// Workload-facing temporal requirements.  Query refresh cadence and state
/// pane width are deliberately separate: a dashboard may refresh every
/// minute while reading a six-hour range.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TemporalQueryContract {
    pub range_ms: u64,
    pub cadence_ms: u64,
    pub latency_slo_ms: u64,
    #[serde(default = "default_max_panes")]
    pub max_panes_per_query: u32,
}

const fn default_max_panes() -> u32 {
    32
}

/// A hierarchy selected for one temporal query.  The first level is the
/// boundary resolution; later levels compact completed panes.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HierarchicalWindowPlan {
    pub range_ms: u64,
    pub cadence_ms: u64,
    pub levels_ms: Vec<u64>,
    pub estimated_worst_case_panes: u32,
    pub max_panes_per_query: u32,
    pub feasible: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkloadWindowPlan {
    pub selected_levels_ms: Vec<u64>,
    pub query_plans: Vec<HierarchicalWindowPlan>,
    pub total_estimated_panes: u64,
    pub feasible: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct TemporalCadenceDiagnostic {
    pub query_id: String,
    pub requested_repetition_ms: u64,
    pub shortest_required_duration_ms: Option<u64>,
    pub effective_repetition_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hierarchical_window: Option<HierarchicalWindowPlan>,
    pub reason: String,
}

/// Build a geometric, mergeable pane hierarchy from a fixed set of supported
/// resolutions.  Every coarser level must be an integer multiple of the
/// previous level, and the query range must be exactly representable by the
/// boundary level.  The estimate includes two boundary fragments per level
/// plus full panes at the coarsest level.
pub fn plan_hierarchical_windows(
    contract: &TemporalQueryContract,
    ingestion_interval_ms: u64,
    supported_levels_ms: &[u64],
) -> HierarchicalWindowPlan {
    // Dashboard queries are issued only on their declared cadence, so their
    // range boundaries are cadence-aligned. Materializing a finer level than
    // that cadence cannot improve answerability; it only multiplies state and
    // per-event maintenance. Keep the ingestion interval as a lower bound for
    // deployments whose source batches are coarser than the query cadence.
    let boundary = ingestion_interval_ms.max(contract.cadence_ms).max(1);
    let mut candidates = supported_levels_ms
        .iter()
        .copied()
        .filter(|level| *level > boundary && *level <= contract.range_ms && *level % boundary == 0)
        .collect::<Vec<_>>();
    candidates.sort_unstable();
    candidates.dedup();

    // Count the exact greedy cover used by the query engine for every
    // possible cadence-aligned offset within the coarsest level's cycle.
    // This is stronger than the former `2 * levels` estimate, which could
    // undercount long fine-pane boundaries, and lets us safely avoid levels
    // that do not help the pane budget.
    let worst_case = |levels: &[u64], stop_after: Option<u32>| -> u32 {
        let cycle = *levels.last().unwrap_or(&boundary);
        let mut worst = 0_u64;
        for start in (0..cycle).step_by(boundary as usize) {
            let end = start.saturating_add(contract.range_ms);
            let mut cursor = start;
            let mut panes = 0_u64;
            while cursor < end {
                let Some(level) = levels
                    .iter()
                    .rev()
                    .copied()
                    .find(|level| cursor % level == 0 && cursor + level <= end)
                else {
                    return u32::MAX;
                };
                cursor += level;
                panes += 1;
                if stop_after.is_some_and(|limit| panes > limit as u64) {
                    break;
                }
            }
            worst = worst.max(panes);
            if stop_after.is_some_and(|limit| worst > limit as u64) {
                return worst.min(u32::MAX as u64) as u32;
            }
        }
        worst.min(u32::MAX as u64) as u32
    };

    // Directly maintained rollups have real ingest and memory cost. Search
    // the small supported-level space and choose the fewest levels that meet
    // the pane budget; among equally small plans, prefer fewer query panes.
    let mut best: Option<(Vec<u64>, u32)> = None;
    for mask in 0_u64..(1_u64 << candidates.len()) {
        let mut levels = vec![boundary];
        for (index, level) in candidates.iter().copied().enumerate() {
            if mask & (1_u64 << index) != 0 {
                levels.push(level);
            }
        }
        let panes = worst_case(&levels, Some(contract.max_panes_per_query));
        if panes > contract.max_panes_per_query {
            continue;
        }
        let replace = best.as_ref().is_none_or(|(current, current_panes)| {
            (levels.len(), panes, levels.clone()) < (current.len(), *current_panes, current.clone())
        });
        if replace {
            best = Some((levels, panes));
        }
    }
    let (levels, estimated) = best.unwrap_or_else(|| {
        let mut levels = vec![boundary];
        levels.extend(candidates);
        // No subset meets the target. Compute the true estimate for the
        // fallback rather than retaining the search's early-stop value; the
        // serving-cost model must see the real finite merge work.
        let panes = worst_case(&levels, None);
        (levels, panes)
    });
    HierarchicalWindowPlan {
        range_ms: contract.range_ms,
        cadence_ms: contract.cadence_ms,
        levels_ms: levels,
        estimated_worst_case_panes: estimated,
        max_panes_per_query: contract.max_panes_per_query,
        feasible: contract.range_ms > 0
            && contract.cadence_ms > 0
            && contract.range_ms % boundary == 0
            && estimated <= contract.max_panes_per_query,
    }
}

/// Select one shared hierarchy for a workload.  Intermediate levels are kept
/// only when they are required to cap compaction fan-in; this prevents the
/// optimizer from materializing every possible resolution by default.
pub fn plan_workload_hierarchy(
    contracts: &[TemporalQueryContract],
    ingestion_interval_ms: u64,
    supported_levels_ms: &[u64],
    _max_rollup_fan_in: u64,
) -> WorkloadWindowPlan {
    let base = ingestion_interval_ms.max(1);
    let mut candidates: Vec<u64> = supported_levels_ms
        .iter()
        .copied()
        .filter(|level| *level >= base && *level % base == 0)
        .collect();
    candidates.push(base);
    candidates.sort_unstable();
    candidates.dedup();

    // These levels are directly maintained physical states (see
    // materialize_temporal_hierarchy), not a compaction chain whose level L
    // must be built by merging level L-1. Requiring every supported level to
    // be close to the ingestion interval made a 1-second input unable to
    // select the first 1-minute rollup and therefore rejected every coarser
    // level too. Expose all workload-relevant levels to the per-query subset
    // search; that search still chooses the fewest levels needed to meet each
    // query's pane budget.
    let selected = candidates
        .into_iter()
        .filter(|target| {
            *target == base
                || contracts
                    .iter()
                    .any(|contract| contract.range_ms >= *target)
        })
        .collect::<Vec<_>>();

    let query_plans: Vec<_> = contracts
        .iter()
        .map(|contract| plan_hierarchical_windows(contract, ingestion_interval_ms, &selected))
        .collect();
    WorkloadWindowPlan {
        selected_levels_ms: selected,
        total_estimated_panes: query_plans
            .iter()
            .map(|plan| plan.estimated_worst_case_panes as u64)
            .sum(),
        feasible: query_plans.iter().all(|plan| plan.feasible),
        query_plans,
    }
}

#[derive(Debug, Clone, Copy)]
struct Bound {
    millis: i64,
    lower: bool,
}

fn parse_datetime_ms(value: &str) -> Option<i64> {
    ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"]
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(value, format).ok())
        .map(|value| value.and_utc().timestamp_millis())
}

fn timestamp_bounds(sql: &str) -> Vec<Bound> {
    let lower_sql = sql.to_ascii_lowercase();
    let bytes = lower_sql.as_bytes();
    let mut cursor = 0;
    let mut bounds = Vec::new();
    while let Some(relative) = lower_sql[cursor..].find("timestamp") {
        let position = cursor + relative;
        let mut index = position + "timestamp".len();
        while index < bytes.len() && bytes[index].is_ascii_whitespace() {
            index += 1;
        }
        let (lower, operator_len) = if lower_sql[index..].starts_with(">=") {
            (true, 2)
        } else if lower_sql[index..].starts_with('>') {
            (true, 1)
        } else if lower_sql[index..].starts_with("<=") {
            (false, 2)
        } else if lower_sql[index..].starts_with('<') {
            (false, 1)
        } else {
            cursor = index;
            continue;
        };
        index += operator_len;
        while index < bytes.len() && bytes[index].is_ascii_whitespace() {
            index += 1;
        }
        if index >= bytes.len() || bytes[index] != b'\'' {
            cursor = index;
            continue;
        }
        let value_start = index + 1;
        let Some(value_end_relative) = lower_sql[value_start..].find('\'') else {
            break;
        };
        let value_end = value_start + value_end_relative;
        if let Some(millis) = parse_datetime_ms(&sql[value_start..value_end]) {
            bounds.push(Bound { millis, lower });
        }
        cursor = value_end + 1;
    }
    bounds
}

/// Returns the shortest complete explicit timestamp population in any SQL scope.
/// A lower timestamp bound is paired with the next upper bound that follows it.
/// This recognizes nested/CTE populations without depending on query IDs.
pub fn explicit_population_durations_ms(sql: &str) -> Vec<u64> {
    let bounds = timestamp_bounds(sql);
    let mut durations = Vec::new();
    for (index, lower) in bounds.iter().enumerate().filter(|(_, bound)| bound.lower) {
        if let Some(upper) = bounds[index + 1..].iter().find(|bound| !bound.lower) {
            let duration = upper.millis - lower.millis;
            if duration > 0 {
                durations.push(duration as u64);
            }
        }
    }
    durations
}

pub fn select_effective_repetition(
    query_id: impl Into<String>,
    sql: &str,
    requested_repetition_ms: u64,
) -> TemporalCadenceDiagnostic {
    let durations = explicit_population_durations_ms(sql);
    let shortest = durations.iter().copied().min();
    let effective = shortest
        .map(|required| requested_repetition_ms.min(required))
        .unwrap_or(requested_repetition_ms);
    let reason = match shortest {
        Some(required) if required < requested_repetition_ms => format!(
            "shortest of {} explicit timestamp population(s) is {} ms; it constrains the requested {} ms cadence",
            durations.len(), required, requested_repetition_ms
        ),
        Some(required) => format!(
            "shortest of {} explicit timestamp population(s) is {} ms; requested cadence is already no coarser",
            durations.len(), required
        ),
        None => "no complete explicit timestamp population; using requested cadence".to_string(),
    };
    TemporalCadenceDiagnostic {
        query_id: query_id.into(),
        requested_repetition_ms,
        shortest_required_duration_ms: shortest,
        effective_repetition_ms: effective,
        hierarchical_window: None,
        reason,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requested_cadence_is_kept_without_explicit_population() {
        let d = select_effective_repetition("q001", "SELECT count(*) FROM t", 86_400_000);
        assert_eq!(d.effective_repetition_ms, 86_400_000);
        assert_eq!(d.shortest_required_duration_ms, None);
    }

    #[test]
    fn shorter_explicit_population_constrains_requested_cadence() {
        let sql = "SELECT * FROM t WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-02 12:00:00'";
        let d = select_effective_repetition("q141", sql, 86_400_000);
        assert_eq!(d.shortest_required_duration_ms, Some(43_200_000));
        assert_eq!(d.effective_repetition_ms, 43_200_000);
    }

    #[test]
    fn shortest_nested_population_wins() {
        let sql = "WITH a AS (SELECT * FROM t WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-02 12:00:00'), b AS (SELECT * FROM t WHERE timestamp >= '2024-01-02 12:00:00' AND timestamp < '2024-01-03 00:00:00') SELECT * FROM a";
        let d = select_effective_repetition("q142", sql, 86_400_000);
        assert_eq!(d.shortest_required_duration_ms, Some(43_200_000));
        assert_eq!(explicit_population_durations_ms(sql).len(), 2);
    }

    #[test]
    fn requested_finer_than_requirement_is_preserved() {
        let sql = "SELECT * FROM t WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00'";
        assert_eq!(
            select_effective_repetition("q", sql, 3_600_000).effective_repetition_ms,
            3_600_000
        );
    }

    #[test]
    fn fractional_seconds_are_supported() {
        let sql = "WHERE timestamp >= '2024-01-02 00:00:00.000' AND timestamp < '2024-01-02 01:00:00.000'";
        assert_eq!(explicit_population_durations_ms(sql), vec![3_600_000]);
    }

    #[test]
    fn unbounded_predecessor_does_not_steal_outer_upper_bound() {
        let sql = "WITH h AS (SELECT * FROM t WHERE timestamp < '2024-01-02 00:00:00') SELECT * FROM h WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00'";
        assert_eq!(explicit_population_durations_ms(sql), vec![86_400_000]);
    }

    #[test]
    fn q141_q142_q143_shapes_all_derive_twelve_hours() {
        for query_id in ["q141", "q142", "q143"] {
            let sql = "SELECT prefix FROM (SELECT DISTINCT prefix FROM bgp_updates WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-02 12:00:00') a WHERE prefix NOT IN (SELECT prefix FROM bgp_updates WHERE timestamp >= '2024-01-02 12:00:00' AND timestamp < '2024-01-03 00:00:00')";
            let d = select_effective_repetition(query_id, sql, 86_400_000);
            assert_eq!(d.shortest_required_duration_ms, Some(43_200_000));
            assert_eq!(d.effective_repetition_ms, 43_200_000);
        }
    }

    #[test]
    fn full_day_population_keeps_full_day_cadence() {
        let sql = "WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00'";
        assert_eq!(
            select_effective_repetition("q", sql, 86_400_000).effective_repetition_ms,
            86_400_000
        );
    }

    #[test]
    fn explicit_hour_bucket_does_not_change_refresh_cadence() {
        let sql = "SELECT toStartOfHour(timestamp), count(*) FROM t WHERE timestamp >= '2024-01-02 00:00:00' AND timestamp < '2024-01-03 00:00:00' GROUP BY toStartOfHour(timestamp)";
        let d = select_effective_repetition("q188", sql, 86_400_000);
        assert_eq!(d.effective_repetition_ms, 86_400_000);
        assert_eq!(d.shortest_required_duration_ms, Some(86_400_000));
    }

    #[test]
    fn daily_range_uses_coarse_interior_rollups() {
        let plan = plan_hierarchical_windows(
            &TemporalQueryContract {
                range_ms: 86_400_000,
                cadence_ms: 60_000,
                latency_slo_ms: 1_000,
                max_panes_per_query: 32,
            },
            60_000,
            &[300_000, 900_000, 3_600_000, 21_600_000, 86_400_000],
        );
        assert_eq!(plan.levels_ms.first(), Some(&60_000));
        assert!(plan.levels_ms.len() < 6);
        assert!(plan.estimated_worst_case_panes <= 32);
        assert!(plan.feasible);
    }

    #[test]
    fn range_and_cadence_are_independent() {
        let fast = plan_hierarchical_windows(
            &TemporalQueryContract {
                range_ms: 21_600_000,
                cadence_ms: 60_000,
                latency_slo_ms: 500,
                max_panes_per_query: 32,
            },
            60_000,
            &[300_000, 900_000, 3_600_000, 21_600_000],
        );
        assert_eq!(fast.range_ms, 21_600_000);
        assert_eq!(fast.cadence_ms, 60_000);
        assert_eq!(fast.levels_ms, vec![60_000, 300_000, 3_600_000]);
        assert!(fast.estimated_worst_case_panes <= 32);
        assert!(fast.feasible);
    }

    #[test]
    fn five_minute_dashboard_query_does_not_materialize_one_minute_panes() {
        let plan = plan_hierarchical_windows(
            &TemporalQueryContract {
                range_ms: 3_600_000,
                cadence_ms: 300_000,
                latency_slo_ms: 750,
                max_panes_per_query: 32,
            },
            60_000,
            &[60_000, 300_000, 900_000, 3_600_000],
        );
        assert_eq!(plan.levels_ms, vec![300_000]);
        assert!(plan.feasible);
    }

    #[test]
    fn six_hour_five_minute_query_uses_only_five_minute_and_hour_levels() {
        let plan = plan_hierarchical_windows(
            &TemporalQueryContract {
                range_ms: 21_600_000,
                cadence_ms: 300_000,
                latency_slo_ms: 1_000,
                max_panes_per_query: 32,
            },
            60_000,
            &[60_000, 300_000, 900_000, 3_600_000, 21_600_000],
        );
        assert_eq!(plan.levels_ms, vec![300_000, 3_600_000]);
        assert!(plan.estimated_worst_case_panes <= 32);
        assert!(plan.feasible);
    }

    #[test]
    fn impossible_merge_budget_is_reported() {
        let plan = plan_hierarchical_windows(
            &TemporalQueryContract {
                range_ms: 3_600_000,
                cadence_ms: 60_000,
                latency_slo_ms: 500,
                max_panes_per_query: 1,
            },
            60_000,
            &[300_000, 900_000],
        );
        assert!(!plan.feasible);
    }

    #[test]
    fn workload_selects_one_shared_bounded_fan_in_hierarchy() {
        let contracts = vec![
            TemporalQueryContract {
                range_ms: 3_600_000,
                cadence_ms: 300_000,
                latency_slo_ms: 750,
                max_panes_per_query: 32,
            },
            TemporalQueryContract {
                range_ms: 21_600_000,
                cadence_ms: 300_000,
                latency_slo_ms: 1_000,
                max_panes_per_query: 32,
            },
        ];
        let plan = plan_workload_hierarchy(
            &contracts,
            60_000,
            &[300_000, 900_000, 3_600_000, 21_600_000, 86_400_000],
            12,
        );
        assert_eq!(
            plan.selected_levels_ms,
            vec![60_000, 300_000, 900_000, 3_600_000, 21_600_000]
        );
        assert_eq!(plan.query_plans.len(), 2);
        assert!(plan.feasible);
    }

    #[test]
    fn one_second_ingestion_can_use_directly_maintained_minute_rollups() {
        let plan = plan_workload_hierarchy(
            &[TemporalQueryContract {
                range_ms: 31 * 86_400_000,
                cadence_ms: 15_000,
                latency_slo_ms: 0,
                max_panes_per_query: 64,
            }],
            1_000,
            &[60_000, 300_000, 900_000, 3_600_000, 21_600_000, 86_400_000],
            12,
        );
        assert!(plan.selected_levels_ms.contains(&60_000));
        assert!(plan.selected_levels_ms.contains(&86_400_000));
        assert!(plan.query_plans[0].feasible);
        assert!(plan.query_plans[0].estimated_worst_case_panes <= 64);
    }
}
