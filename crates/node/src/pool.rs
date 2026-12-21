use crate::snapshot::SlotSnapshot;
use crate::storage::{RuntimePaths, atomic_write_json, read_json};
use fh_protocol::messages::CapacitySlot;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SlotRecord {
    pub slot_id: String,
    pub backend_id: String,
    pub revision: u64,
    /// provisioning | ready | busy | draining
    pub state: String,
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub last_used_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct ExecutorsFile {
    schema: u32,
    #[serde(default)]
    slots: Vec<SlotRecord>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScaleTargetOutcome {
    pub added: usize,
    pub removed_ready: usize,
    pub marked_draining: usize,
    pub total: u64,
    pub busy: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScalePolicy {
    pub max_slots: usize,
    pub high_water_percent: u64,
    pub sustain_ms: i64,
    pub idle_timeout_ms: i64,
}

impl Default for ScalePolicy {
    fn default() -> Self {
        Self {
            max_slots: 6,
            high_water_percent: 70,
            sustain_ms: 5_000,
            idle_timeout_ms: 60_000,
        }
    }
}

pub struct ExecutorPool {
    paths: RuntimePaths,
    slots: Vec<SlotRecord>,
    next_id: u64,
}

impl ExecutorPool {
    pub fn open(paths: &RuntimePaths) -> Result<Self, String> {
        let file = paths.backend_dir().join("executors.json");
        let slots = read_json::<ExecutorsFile>(&file)?
            .filter(|value| value.schema == 1)
            .map(|value| value.slots)
            .unwrap_or_default();
        let next_id = slots
            .iter()
            .filter_map(|slot| slot.slot_id.strip_prefix("slot-")?.parse::<u64>().ok())
            .max()
            .unwrap_or(0)
            + 1;
        Ok(Self {
            paths: paths.clone(),
            slots,
            next_id,
        })
    }

    pub fn slots(&self) -> &[SlotRecord] {
        &self.slots
    }

    /// Drop persisted slots that do not belong to the currently active
    /// backend revision (for example stale executors.json entries left after
    /// the installed revision directory was removed).
    pub fn retain_active_only(&mut self, active: Option<(&str, u64)>) -> Result<bool, String> {
        let before = self.slots.len();
        match active {
            Some((backend_id, revision)) => {
                self.slots
                    .retain(|slot| slot.backend_id == backend_id && slot.revision == revision);
            }
            None => self.slots.clear(),
        }
        let changed = self.slots.len() != before;
        if changed {
            self.save()?;
        }
        Ok(changed)
    }

    fn save(&self) -> Result<(), String> {
        atomic_write_json(
            &self.paths.backend_dir().join("executors.json"),
            &ExecutorsFile {
                schema: 1,
                slots: self.slots.clone(),
            },
        )
    }

    /// Create one baseline ready slot if the revision has no live slot.
    pub fn ensure_baseline(
        &mut self,
        backend_id: &str,
        revision: u64,
        now_ms: i64,
    ) -> Result<Option<String>, String> {
        if self
            .slots
            .iter()
            .any(|slot| slot.backend_id == backend_id && slot.revision == revision)
        {
            return Ok(None);
        }
        let slot_id = format!("slot-{}", self.next_id);
        self.next_id += 1;
        self.slots.push(SlotRecord {
            slot_id: slot_id.clone(),
            backend_id: backend_id.to_owned(),
            revision,
            state: "ready".to_owned(),
            task_id: None,
            last_used_ms: now_ms,
        });
        self.save()?;
        Ok(Some(slot_id))
    }

    /// Stop idle slots for revisions that are no longer active and mark busy
    /// ones draining. New tasks can only reserve ready slots.
    pub fn drain_except(
        &mut self,
        backend_id: &str,
        keep_revision: u64,
    ) -> Result<Vec<String>, String> {
        let mut removed = Vec::new();
        self.slots.retain_mut(|slot| {
            if slot.backend_id != backend_id || slot.revision == keep_revision {
                return slot.state != "draining";
            }
            match slot.state.as_str() {
                "busy" => {
                    slot.state = "draining".to_owned();
                    true
                }
                _ => {
                    removed.push(slot.slot_id.clone());
                    false
                }
            }
        });
        if !removed.is_empty() {
            self.save()?;
        }
        Ok(removed)
    }

    /// Atomically select a free slot for backend/revision and mark it busy.
    pub fn reserve(
        &mut self,
        backend_id: &str,
        revision: u64,
        task_id: &str,
        now_ms: i64,
    ) -> Result<Option<String>, String> {
        let Some(slot) = self.slots.iter_mut().find(|slot| {
            slot.backend_id == backend_id && slot.revision == revision && slot.state == "ready"
        }) else {
            return Ok(None);
        };
        slot.state = "busy".to_owned();
        slot.task_id = Some(task_id.to_owned());
        slot.last_used_ms = now_ms;
        let id = slot.slot_id.clone();
        self.save()?;
        Ok(Some(id))
    }

    pub fn release(&mut self, slot_id: &str, now_ms: i64) -> Result<bool, String> {
        let Some(slot) = self.slots.iter_mut().find(|slot| slot.slot_id == slot_id) else {
            return Ok(false);
        };
        slot.last_used_ms = now_ms;
        slot.task_id = None;
        if slot.state == "draining" {
            self.slots.retain(|candidate| candidate.slot_id != slot_id);
        } else {
            slot.state = "ready".to_owned();
        }
        self.save()?;
        Ok(true)
    }

    pub fn busy_count(&self, backend_id: &str, revision: u64) -> usize {
        self.slots
            .iter()
            .filter(|slot| {
                slot.backend_id == backend_id
                    && slot.revision == revision
                    && (slot.state == "busy" || slot.state == "draining")
            })
            .count()
    }

    pub fn live_count(&self, backend_id: &str, revision: u64) -> usize {
        self.slots
            .iter()
            .filter(|slot| slot.backend_id == backend_id && slot.revision == revision)
            .count()
    }

    pub fn is_task_active(&self, task_id: &str) -> bool {
        self.slots
            .iter()
            .any(|slot| slot.task_id.as_deref() == Some(task_id) && slot.state == "busy")
    }

    /// True when this backend/revision pool should be considered under
    /// pressure: busy ratio at/above high water, or no free slot at all.
    pub fn high_water_reached(
        &self,
        backend_id: &str,
        revision: u64,
        policy: &ScalePolicy,
    ) -> bool {
        let live = self
            .slots
            .iter()
            .filter(|slot| slot.backend_id == backend_id && slot.revision == revision)
            .count();
        if live == 0 {
            return false;
        }
        let busy = self
            .slots
            .iter()
            .filter(|slot| {
                slot.backend_id == backend_id && slot.revision == revision && slot.state == "busy"
            })
            .count();
        let ratio = busy * 100 / live;
        let no_free = busy == live;
        ratio >= policy.high_water_percent as usize || no_free
    }

    /// Expand when all slots are busy for the sustained threshold and the hard
    /// local cap is not reached.
    pub fn maybe_scale_up(
        &mut self,
        backend_id: &str,
        revision: u64,
        policy: &ScalePolicy,
        high_since_ms: Option<i64>,
        now_ms: i64,
    ) -> Result<Option<String>, String> {
        let live = self
            .slots
            .iter()
            .filter(|slot| slot.backend_id == backend_id && slot.revision == revision)
            .count();
        if live >= policy.max_slots || live == 0 {
            return Ok(None);
        }
        let sustained =
            high_since_ms.is_some_and(|since| now_ms.saturating_sub(since) >= policy.sustain_ms);
        if !sustained || !self.high_water_reached(backend_id, revision, policy) {
            return Ok(None);
        }
        let slot_id = format!("slot-{}", self.next_id);
        self.next_id += 1;
        self.slots.push(SlotRecord {
            slot_id: slot_id.clone(),
            backend_id: backend_id.to_owned(),
            revision,
            state: "ready".to_owned(),
            task_id: None,
            last_used_ms: now_ms,
        });
        self.save()?;
        Ok(Some(slot_id))
    }

    /// Shrink surplus idle slots down to the scheduler floor (at least one
    /// baseline slot). `min_live` is the local target_slots floor.
    pub fn shrink_idle(
        &mut self,
        backend_id: &str,
        revision: u64,
        now_ms: i64,
        idle_ms: i64,
        min_live: usize,
    ) -> Result<Vec<String>, String> {
        let floor = min_live.max(1);
        let mut ready: Vec<(String, i64)> = self
            .slots
            .iter()
            .filter(|slot| {
                slot.backend_id == backend_id && slot.revision == revision && slot.state == "ready"
            })
            .map(|slot| (slot.slot_id.clone(), slot.last_used_ms))
            .collect();
        if self.live_count(backend_id, revision) <= floor {
            return Ok(Vec::new());
        }
        ready.sort_by_key(|(_, last)| *last);
        let mut removed = Vec::new();
        for (id, last) in ready {
            if self.live_count(backend_id, revision) <= floor {
                break;
            }
            if now_ms.saturating_sub(last) < idle_ms {
                continue;
            }
            removed.push(id.clone());
            self.slots.retain(|slot| slot.slot_id != id);
        }
        if !removed.is_empty() {
            self.save()?;
        }
        Ok(removed)
    }

    /// Apply an absolute scheduler target: add ready slots when below the
    /// target; when above, remove the oldest ready slots first and mark any
    /// remaining surplus busy slots draining (they finish their task and are
    /// removed on release). Running tasks are never killed.
    pub fn set_target_slots(
        &mut self,
        backend_id: &str,
        revision: u64,
        target: usize,
        now_ms: i64,
    ) -> Result<ScaleTargetOutcome, String> {
        let target = target.max(1);
        let original = self.slots.clone();
        let original_next = self.next_id;
        let mut added = 0usize;
        let mut removed_ready = 0usize;
        let mut marked_draining = 0usize;
        // Live slots exclude draining ones: capacity.update and target
        // planning both count only ready + busy.
        let live = self
            .slots
            .iter()
            .filter(|slot| {
                slot.backend_id == backend_id
                    && slot.revision == revision
                    && (slot.state == "ready" || slot.state == "busy")
            })
            .count();
        if live < target {
            for _ in 0..(target - live) {
                let slot_id = format!("slot-{}", self.next_id);
                self.next_id += 1;
                self.slots.push(SlotRecord {
                    slot_id,
                    backend_id: backend_id.to_owned(),
                    revision,
                    state: "ready".to_owned(),
                    task_id: None,
                    last_used_ms: now_ms,
                });
                added += 1;
            }
        } else if live > target {
            let surplus = live - target;
            let mut ready: Vec<(i64, String)> = self
                .slots
                .iter()
                .filter(|slot| {
                    slot.backend_id == backend_id
                        && slot.revision == revision
                        && slot.state == "ready"
                })
                .map(|slot| (slot.last_used_ms, slot.slot_id.clone()))
                .collect();
            ready.sort();
            for (_, id) in ready.into_iter().take(surplus) {
                self.slots.retain(|slot| slot.slot_id != id);
                removed_ready += 1;
            }
            let remaining = surplus.saturating_sub(removed_ready);
            if remaining > 0 {
                let mut busy: Vec<(i64, String)> = self
                    .slots
                    .iter()
                    .filter(|slot| {
                        slot.backend_id == backend_id
                            && slot.revision == revision
                            && slot.state == "busy"
                    })
                    .map(|slot| (slot.last_used_ms, slot.slot_id.clone()))
                    .collect();
                busy.sort();
                for (_, id) in busy.into_iter().take(remaining) {
                    if let Some(slot) = self.slots.iter_mut().find(|slot| slot.slot_id == id) {
                        slot.state = "draining".to_owned();
                        marked_draining += 1;
                    }
                }
            }
        }
        if added > 0 || removed_ready > 0 || marked_draining > 0 {
            if let Err(error) = self.save() {
                self.slots = original;
                self.next_id = original_next;
                return Err(error);
            }
        }
        let cap = self.capacity(backend_id, revision);
        Ok(ScaleTargetOutcome {
            added,
            removed_ready,
            marked_draining,
            total: cap.as_ref().map(|slot| slot.total).unwrap_or(0),
            busy: cap.as_ref().map(|slot| slot.busy).unwrap_or(0),
        })
    }

    pub fn capacity(&self, backend_id: &str, revision: u64) -> Option<CapacitySlot> {
        let slots: Vec<&SlotRecord> = self
            .slots
            .iter()
            .filter(|slot| slot.backend_id == backend_id && slot.revision == revision)
            .collect();
        if slots.is_empty() {
            return None;
        }
        let busy = slots.iter().filter(|slot| slot.state == "busy").count() as u64;
        let total = slots
            .iter()
            .filter(|slot| slot.state == "ready" || slot.state == "busy")
            .count() as u64;
        Some(CapacitySlot {
            backend_id: backend_id.to_owned(),
            revision,
            total,
            busy,
            free: total.saturating_sub(busy),
        })
    }

    pub fn capacity_slots(&self) -> Vec<CapacitySlot> {
        let mut keys: Vec<(String, u64)> = self
            .slots
            .iter()
            .map(|slot| (slot.backend_id.clone(), slot.revision))
            .collect();
        keys.sort();
        keys.dedup();
        keys.into_iter()
            .filter_map(|(backend, revision)| self.capacity(&backend, revision))
            .collect()
    }

    pub fn snapshot(&self) -> Vec<SlotSnapshot> {
        self.slots
            .iter()
            .map(|slot| SlotSnapshot {
                slot_id: slot.slot_id.clone(),
                backend_id: slot.backend_id.clone(),
                revision: slot.revision,
                state: slot.state.clone(),
                task_id: slot.task_id.clone(),
            })
            .collect()
    }

    /// Remove non-busy slots for a revision being removed. Returns the ids.
    pub fn remove_revision(
        &mut self,
        backend_id: &str,
        revision: u64,
    ) -> Result<Vec<String>, String> {
        if self.busy_count(backend_id, revision) > 0 {
            return Err("backend_in_use: revision has busy slots".to_owned());
        }
        let mut removed = Vec::new();
        self.slots.retain(|slot| {
            if slot.backend_id == backend_id && slot.revision == revision {
                removed.push(slot.slot_id.clone());
                false
            } else {
                true
            }
        });
        if !removed.is_empty() {
            self.save()?;
        }
        Ok(removed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserve_is_exclusive_and_capacity_is_consistent() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let mut pool = ExecutorPool::open(&paths).unwrap();
        assert!(pool.ensure_baseline("gvx", 1, 100).unwrap().is_some());
        assert_eq!(pool.ensure_baseline("gvx", 1, 101).unwrap(), None);
        let a = pool.reserve("gvx", 1, "t1", 102).unwrap();
        assert!(a.is_some());
        assert_eq!(pool.reserve("gvx", 1, "t2", 103).unwrap(), None);
        let cap = pool.capacity("gvx", 1).unwrap();
        assert_eq!((cap.total, cap.busy, cap.free), (1, 1, 0));
        pool.release(a.as_ref().unwrap(), 104).unwrap();
        assert_eq!(pool.capacity("gvx", 1).unwrap().free, 1);
    }

    #[test]
    fn state_survives_restart_and_drain_marks_busy_slots() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let mut pool = ExecutorPool::open(&paths).unwrap();
        pool.ensure_baseline("gvx", 1, 1).unwrap();
        pool.reserve("gvx", 1, "t1", 2).unwrap();
        pool.ensure_baseline("gvx", 2, 3).unwrap();
        let mut reopened = ExecutorPool::open(&paths).unwrap();
        let removed = reopened.drain_except("gvx", 2).unwrap();
        assert!(removed.is_empty());
        assert_eq!(reopened.slots()[0].state, "draining");
        assert_eq!(reopened.capacity("gvx", 1).unwrap().total, 0);
    }

    #[test]
    fn scaling_respects_sustain_and_keeps_one_baseline_when_shrinking() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let mut pool = ExecutorPool::open(&paths).unwrap();
        pool.ensure_baseline("gvx", 1, 0).unwrap();
        pool.reserve("gvx", 1, "t", 1).unwrap();
        let policy = ScalePolicy {
            max_slots: 2,
            sustain_ms: 10,
            idle_timeout_ms: 5,
            ..Default::default()
        };
        assert!(
            pool.maybe_scale_up("gvx", 1, &policy, Some(0), 5)
                .unwrap()
                .is_none()
        );
        let extra = pool.maybe_scale_up("gvx", 1, &policy, Some(0), 20).unwrap();
        assert!(extra.is_some());
        assert!(
            pool.maybe_scale_up("gvx", 1, &policy, Some(0), 30)
                .unwrap()
                .is_none()
        );
        let removed = pool.shrink_idle("gvx", 1, 100, 5, 1).unwrap();
        assert_eq!(removed.len(), 1);
        assert_eq!(pool.capacity("gvx", 1).unwrap().total, 1);
    }

    #[test]
    fn default_policy_allows_six_slots_and_high_water_predicate_matches_ratio() {
        assert_eq!(ScalePolicy::default().max_slots, 6);
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let mut pool = ExecutorPool::open(&paths).unwrap();
        pool.ensure_baseline("gvx", 1, 0).unwrap();
        let policy = ScalePolicy::default();
        assert!(!pool.high_water_reached("gvx", 1, &policy));
        pool.reserve("gvx", 1, "t", 1).unwrap();
        assert!(pool.high_water_reached("gvx", 1, &policy));
        pool.ensure_baseline("gvx", 2, 2).unwrap();
        pool.reserve("gvx", 2, "t2", 3).unwrap();
        let mut pool2 = ExecutorPool::open(&paths).unwrap();
        pool2.ensure_baseline("gvx", 3, 4).unwrap();
        assert!(!pool2.high_water_reached("gvx", 3, &policy));
    }

    #[test]
    fn set_target_slots_adds_removes_ready_and_drains_busy_without_killing_tasks() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let mut pool = ExecutorPool::open(&paths).unwrap();
        pool.ensure_baseline("gvx", 1, 0).unwrap();
        let outcome = pool.set_target_slots("gvx", 1, 3, 10).unwrap();
        assert_eq!(
            (
                outcome.added,
                outcome.removed_ready,
                outcome.marked_draining
            ),
            (2, 0, 0)
        );
        assert_eq!(pool.capacity("gvx", 1).unwrap().total, 3);
        // Shrink floor keeps all three ready slots.
        assert!(
            pool.shrink_idle("gvx", 1, 100_000, 1, 3)
                .unwrap()
                .is_empty()
        );
        assert_eq!(pool.capacity("gvx", 1).unwrap().total, 3);

        // Lower target below live while two slots are busy.
        assert_eq!(
            pool.reserve("gvx", 1, "t1", 20).unwrap().as_deref(),
            Some("slot-1")
        );
        assert_eq!(
            pool.reserve("gvx", 1, "t2", 21).unwrap().as_deref(),
            Some("slot-2")
        );
        let outcome = pool.set_target_slots("gvx", 1, 1, 30).unwrap();
        assert_eq!(outcome.removed_ready, 1);
        assert_eq!(outcome.marked_draining, 1);
        assert_eq!((outcome.total, outcome.busy), (1, 1));
        assert_eq!(
            pool.slots()
                .iter()
                .filter(|s| s.state == "draining")
                .count(),
            1
        );
        let draining = pool
            .slots()
            .iter()
            .find(|s| s.state == "draining")
            .unwrap()
            .slot_id
            .clone();
        assert!(pool.release(&draining, 40).unwrap());
        assert_eq!(pool.capacity("gvx", 1).unwrap().total, 1);
        assert_eq!(pool.slots().len(), 1);
        assert_eq!(pool.slots()[0].state, "busy");
    }

    #[test]
    fn set_target_slots_excludes_draining_from_live_count() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let mut pool = ExecutorPool::open(&paths).unwrap();
        pool.ensure_baseline("gvx", 1, 0).unwrap();
        pool.set_target_slots("gvx", 1, 2, 1).unwrap();
        assert_eq!(
            pool.reserve("gvx", 1, "t1", 2).unwrap().as_deref(),
            Some("slot-1")
        );
        assert_eq!(
            pool.reserve("gvx", 1, "t2", 3).unwrap().as_deref(),
            Some("slot-2")
        );
        let outcome = pool.set_target_slots("gvx", 1, 1, 4).unwrap();
        assert_eq!(outcome.marked_draining, 1);
        assert_eq!(pool.capacity("gvx", 1).unwrap().total, 1);
        // A draining slot is not counted as live when raising the target again.
        let outcome = pool.set_target_slots("gvx", 1, 3, 5).unwrap();
        assert_eq!(outcome.added, 2);
        assert_eq!(outcome.total, 3);
        assert_eq!(pool.capacity("gvx", 1).unwrap().total, 3);
    }

    #[test]
    fn shrink_idle_respects_scheduler_floor() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let mut pool = ExecutorPool::open(&paths).unwrap();
        pool.ensure_baseline("gvx", 1, 0).unwrap();
        pool.set_target_slots("gvx", 1, 4, 1).unwrap();
        let removed = pool.shrink_idle("gvx", 1, 100_000, 1, 2).unwrap();
        assert_eq!(removed.len(), 2);
        assert_eq!(pool.capacity("gvx", 1).unwrap().total, 2);
        assert!(
            pool.shrink_idle("gvx", 1, 200_000, 1, 2)
                .unwrap()
                .is_empty()
        );
    }
}
