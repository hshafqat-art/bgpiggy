#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TemporalLevel {
    pub aggregation_id: u64,
    pub window_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TemporalCoverSegment {
    pub aggregation_id: u64,
    pub window_ms: u64,
    pub start_ms: u64,
    pub end_ms: u64,
}

pub fn levels_for_group(
    references: &[asap_types::aggregation_reference::AggregationReference],
    group: &str,
) -> Vec<TemporalLevel> {
    references
        .iter()
        .filter(|reference| reference.temporal_group.as_deref() == Some(group))
        .filter_map(|reference| {
            Some(TemporalLevel {
                aggregation_id: reference.aggregation_id,
                window_ms: reference.temporal_level_ms?,
            })
        })
        .collect()
}

/// Return an exact, non-overlapping cover of [start_ms, end_ms).  The largest
/// aligned level is selected at each position; fine panes handle boundaries.
pub fn exact_temporal_cover(
    start_ms: u64,
    end_ms: u64,
    levels: &[TemporalLevel],
    max_segments: usize,
) -> Result<Vec<TemporalCoverSegment>, String> {
    if start_ms >= end_ms {
        return Err("temporal cover requires start < end".into());
    }
    let mut levels = levels.to_vec();
    levels.sort_by_key(|level| std::cmp::Reverse(level.window_ms));
    levels.dedup_by_key(|level| level.window_ms);
    let finest = levels
        .last()
        .ok_or_else(|| "temporal cover has no levels".to_string())?;
    if finest.window_ms == 0 || start_ms % finest.window_ms != 0 || end_ms % finest.window_ms != 0 {
        return Err("requested interval is not aligned to the finest temporal level".into());
    }

    let mut cursor = start_ms;
    let mut cover = Vec::new();
    while cursor < end_ms {
        let level = levels
            .iter()
            .find(|level| {
                level.window_ms > 0
                    && cursor % level.window_ms == 0
                    && cursor.saturating_add(level.window_ms) <= end_ms
            })
            .ok_or_else(|| format!("no temporal level covers timestamp {cursor}"))?;
        cover.push(TemporalCoverSegment {
            aggregation_id: level.aggregation_id,
            window_ms: level.window_ms,
            start_ms: cursor,
            end_ms: cursor + level.window_ms,
        });
        if cover.len() > max_segments {
            return Err(format!(
                "temporal cover requires more than {max_segments} segments"
            ));
        }
        cursor += level.window_ms;
    }
    Ok(cover)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn levels() -> Vec<TemporalLevel> {
        vec![
            TemporalLevel {
                aggregation_id: 1,
                window_ms: 60_000,
            },
            TemporalLevel {
                aggregation_id: 2,
                window_ms: 300_000,
            },
            TemporalLevel {
                aggregation_id: 3,
                window_ms: 900_000,
            },
            TemporalLevel {
                aggregation_id: 4,
                window_ms: 3_600_000,
            },
            TemporalLevel {
                aggregation_id: 5,
                window_ms: 21_600_000,
            },
        ]
    }

    #[test]
    fn aligned_six_hours_uses_one_coarse_segment() {
        let cover = exact_temporal_cover(0, 21_600_000, &levels(), 32).unwrap();
        assert_eq!(cover.len(), 1);
        assert_eq!(cover[0].aggregation_id, 5);
    }

    #[test]
    fn unaligned_boundaries_use_fine_then_coarse_segments() {
        let cover = exact_temporal_cover(300_000, 21_900_000, &levels(), 32).unwrap();
        assert_eq!(cover.first().unwrap().start_ms, 300_000);
        assert_eq!(cover.last().unwrap().end_ms, 21_900_000);
        assert!(cover
            .windows(2)
            .all(|pair| pair[0].end_ms == pair[1].start_ms));
        assert!(cover.iter().any(|segment| segment.window_ms == 3_600_000));
        assert!(cover.len() <= 32);
    }

    #[test]
    fn cover_never_expands_outside_requested_interval() {
        let cover = exact_temporal_cover(60_000, 3_660_000, &levels(), 32).unwrap();
        assert_eq!(cover.first().unwrap().start_ms, 60_000);
        assert_eq!(cover.last().unwrap().end_ms, 3_660_000);
    }

    #[test]
    fn pane_budget_is_enforced() {
        let err = exact_temporal_cover(60_000, 3_660_000, &levels(), 1).unwrap_err();
        assert!(err.contains("more than 1"));
    }

    #[test]
    fn temporal_groups_do_not_mix_semantic_roles() {
        use asap_types::aggregation_reference::AggregationReference;
        let references = vec![
            AggregationReference::new(1, None).with_temporal_level("count", 60_000),
            AggregationReference::new(2, None).with_temporal_level("count", 300_000),
            AggregationReference::new(3, None).with_temporal_level("sum", 60_000),
        ];
        assert_eq!(levels_for_group(&references, "count").len(), 2);
        assert_eq!(levels_for_group(&references, "sum").len(), 1);
    }
}
