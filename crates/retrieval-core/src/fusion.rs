//! Reciprocal-rank fusion of per-source candidate lists (spec 004, US4).
//!
//! Pure functions over node ids: sources are ranked lists, the fused order is
//! `score = sum(1 / (k + rank))` with 1-based ranks. Exact tiers (T0) are placed
//! above the fused order by the caller; ties break by (first source index, rank in
//! that source), so the result is deterministic.

use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, PartialEq)]
pub struct Fused {
    pub id: String,
    pub score: f64,
    /// (source name, 1-based rank in that source) for every source that produced the id.
    pub sources: Vec<(String, usize)>,
}

pub fn rrf_fuse(lists: &[(&str, Vec<String>)], k: u32) -> Vec<Fused> {
    let mut order: Vec<String> = Vec::new();
    let mut by_id: HashMap<String, Fused> = HashMap::new();
    let mut first_seen: HashMap<String, (usize, usize)> = HashMap::new();
    for (source_index, (source, ids)) in lists.iter().enumerate() {
        let mut seen_in_source = HashSet::new();
        let mut rank = 0usize;
        for id in ids {
            if !seen_in_source.insert(id.clone()) {
                continue;
            }
            rank += 1;
            let entry = by_id.entry(id.clone()).or_insert_with(|| {
                order.push(id.clone());
                first_seen.insert(id.clone(), (source_index, rank));
                Fused {
                    id: id.clone(),
                    score: 0.0,
                    sources: Vec::new(),
                }
            });
            entry.score += 1.0 / (f64::from(k) + rank as f64);
            entry.sources.push(((*source).to_owned(), rank));
        }
    }
    let mut fused: Vec<Fused> = order
        .into_iter()
        .map(|id| by_id.remove(&id).unwrap())
        .collect();
    fused.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| first_seen[&a.id].cmp(&first_seen[&b.id]))
    });
    fused
}

/// Moves exact-tier ids (T0) ahead of every other id, keeping the relative order
/// inside each group.
pub fn apply_exact_tier(order: Vec<String>, exact: &HashSet<String>) -> Vec<String> {
    let (mut head, tail): (Vec<String>, Vec<String>) =
        order.into_iter().partition(|id| exact.contains(id));
    head.extend(tail);
    head
}

/// Part floor: every part's best id must be inside the first `page` positions
/// when the part had a candidate. A missing part top displaces the lowest-ranked
/// id inside the page that is neither a part top nor exact-tier.
pub fn apply_part_floor(
    mut order: Vec<String>,
    part_tops: &[String],
    exact: &HashSet<String>,
    page: usize,
) -> Vec<String> {
    let protected: HashSet<&String> = part_tops.iter().chain(exact.iter()).collect();
    for top in part_tops {
        let Some(position) = order.iter().position(|id| id == top) else {
            continue;
        };
        if position < page {
            continue;
        }
        let victim = (0..page.min(order.len()))
            .rev()
            .find(|&index| !protected.contains(&order[index]));
        if let Some(victim) = victim {
            let moved = order.remove(position);
            order.insert(victim, moved);
            let displaced = order.remove(victim + 1);
            order.insert(position, displaced);
        }
    }
    order
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn score_is_sum_of_reciprocal_ranks_and_dedups_across_sources() {
        let fused = rrf_fuse(&[("a", ids(&["x", "y"])), ("b", ids(&["y", "z"]))], 60);
        assert_eq!(
            fused.iter().map(|f| f.id.as_str()).collect::<Vec<_>>(),
            ["y", "x", "z"]
        );
        let y = &fused[0];
        assert!((y.score - (1.0 / 62.0 + 1.0 / 61.0)).abs() < 1e-12);
        assert_eq!(y.sources, vec![("a".to_owned(), 2), ("b".to_owned(), 1)]);
        assert_eq!(fused.iter().filter(|f| f.id == "y").count(), 1);
    }

    #[test]
    fn ties_break_by_first_source_then_rank_and_are_deterministic() {
        let lists = [("a", ids(&["p"])), ("b", ids(&["q"]))];
        let first = rrf_fuse(&lists, 60);
        assert_eq!(first, rrf_fuse(&lists, 60));
        assert_eq!(first[0].id, "p"); // equal score, earlier source wins
    }

    #[test]
    fn exact_tier_precedes_fused_order() {
        let fused = rrf_fuse(&[("a", ids(&["x", "y", "z"]))], 60);
        let order = apply_exact_tier(
            fused.into_iter().map(|f| f.id).collect(),
            &["z".to_owned()].into(),
        );
        assert_eq!(order, ids(&["z", "x", "y"]));
    }

    #[test]
    fn part_floor_pulls_each_part_top_into_the_page() {
        let order = ids(&["a", "b", "c", "d", "e", "part2"]);
        let floored = apply_part_floor(order, &ids(&["a", "part2"]), &HashSet::new(), 3);
        assert_eq!(&floored[..3], ids(&["a", "b", "part2"]).as_slice());
        assert_eq!(floored.len(), 6);
        // exact-tier ids are never displaced
        let exact: HashSet<String> = ["b".to_owned()].into();
        let floored = apply_part_floor(
            ids(&["a", "b", "c", "part2"]),
            &ids(&["a", "part2"]),
            &exact,
            3,
        );
        assert_eq!(&floored[..3], ids(&["a", "b", "part2"]).as_slice());
    }
}
