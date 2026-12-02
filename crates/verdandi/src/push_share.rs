use std::collections::BTreeMap;
use std::sync::Mutex;

use verdandi_http::push::Share;

pub const PUBLISHED_MAX: usize = 8;

#[derive(Default)]
pub struct PushShare {
    mine: Mutex<BTreeMap<String, u32>>,
    cluster: Mutex<BTreeMap<String, u32>>,
}

impl PushShare {
    pub fn set_mine(&self, url: &str, limit: u32) {
        self.mine
            .lock()
            .expect("the mine lock")
            .insert(url.to_owned(), limit);
    }

    pub fn mine(&self, cap: usize) -> Vec<(String, u32)> {
        self.mine
            .lock()
            .expect("the mine lock")
            .iter()
            .take(cap)
            .map(|(url, limit)| (url.clone(), *limit))
            .collect()
    }

    pub fn set_cluster(&self, map: BTreeMap<String, u32>) {
        *self.cluster.lock().expect("the cluster lock") = map;
    }

    pub fn shared(&self, url: &str) -> Option<u32> {
        self.cluster
            .lock()
            .expect("the cluster lock")
            .get(url)
            .copied()
    }
}

pub fn merge<S>(lists: impl IntoIterator<Item = S>) -> BTreeMap<String, u32>
where
    S: AsRef<[(String, u32)]>,
{
    let mut merged: BTreeMap<String, u32> = BTreeMap::new();
    for list in lists {
        for (url, limit) in list.as_ref() {
            merged
                .entry(url.clone())
                .and_modify(|seen| *seen = (*seen).min(*limit))
                .or_insert(*limit);
        }
    }
    merged
}

impl Share for PushShare {
    fn publish(&self, url: &str, limit: u32) {
        self.set_mine(url, limit);
    }

    fn cluster(&self, url: &str) -> Option<u32> {
        self.shared(url)
    }

    fn forget(&self, url: &str) {
        self.mine.lock().expect("the mine lock").remove(url);
        self.cluster.lock().expect("the cluster lock").remove(url);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url(name: &str) -> String {
        format!("http://{name}/push")
    }

    #[test]
    fn mine_returns_the_first_cap_entries_in_key_order() {
        let share = PushShare::default();
        for at in 0..10 {
            share.set_mine(&url(&format!("h{at}")), at as u32);
        }
        let mine = share.mine(PUBLISHED_MAX);
        assert_eq!(mine.len(), PUBLISHED_MAX);
        let keys: Vec<&str> = mine.iter().map(|(url, _)| url.as_str()).collect();
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        assert_eq!(keys, sorted);
        assert_eq!(mine[0].0, url("h0"));
        assert_eq!(mine[7].0, url("h7"));
    }

    #[test]
    fn merge_keeps_the_smallest_limit_per_url_across_all_lists() {
        let a = vec![(url("u"), 8)];
        let b = vec![(url("u"), 3), (url("v"), 2)];
        let merged = merge([&a, &b]);
        assert_eq!(merged, BTreeMap::from([(url("u"), 3), (url("v"), 2)]));
    }

    #[test]
    fn merge_of_no_lists_is_empty() {
        let lists: Vec<Vec<(String, u32)>> = Vec::new();
        assert!(merge(&lists).is_empty());
    }

    #[test]
    fn a_url_in_several_lists_keeps_the_smallest_of_them() {
        let a = vec![(url("u"), 8), (url("v"), 5)];
        let b = vec![(url("u"), 6), (url("v"), 2)];
        let c = vec![(url("u"), 4), (url("v"), 9), (url("w"), 1)];
        let merged = merge([&a, &b, &c]);
        assert_eq!(
            merged,
            BTreeMap::from([(url("u"), 4), (url("v"), 2), (url("w"), 1)])
        );
    }

    #[test]
    fn set_cluster_then_shared_round_trips_and_an_unknown_url_is_none() {
        let share = PushShare::default();
        assert_eq!(share.shared(&url("u")), None);
        share.set_cluster(BTreeMap::from([(url("u"), 3)]));
        assert_eq!(share.shared(&url("u")), Some(3));
        assert_eq!(share.shared(&url("v")), None);
    }

    #[test]
    fn forget_removes_the_url_from_mine_and_cluster_and_tolerates_an_unknown_url() {
        let share = PushShare::default();
        let as_trait = &share as &dyn Share;
        as_trait.publish(&url("u"), 4);
        share.set_cluster(BTreeMap::from([(url("u"), 3)]));
        as_trait.forget(&url("u"));
        assert!(share.mine(8).is_empty());
        assert_eq!(share.shared(&url("u")), None);
        as_trait.forget(&url("u"));
    }

    #[test]
    fn through_the_trait_a_push_share_publishes_and_reads_back() {
        let share = PushShare::default();
        let as_trait = &share as &dyn Share;
        as_trait.publish(&url("u"), 4);
        as_trait.publish(&url("u"), 2);
        assert_eq!(share.mine(8), vec![(url("u"), 2)]);
        assert_eq!(as_trait.cluster(&url("u")), None);
    }
}
