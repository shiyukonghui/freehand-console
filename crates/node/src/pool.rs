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
pub struct ScalePolicy {
    pub max_slots: usize,
    pub high_water_percent: u64,
    pub sustain_ms: i64,
    pub idle_timeout_ms: i64,
}

impl Default for ScalePolicy {
    fn default() -> Self {
        Self {
            max_slots: 4,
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
        let live: Vec<&SlotRecord> = self
            .slots
            .iter()
            .filter(|slot| slot.backend_id == backend_id && slot.revision == revision)
            .collect();
        if live.len() >= policy.max_slots || live.is_empty() {
            return Ok(None);
        }
        let busy = live.iter().filter(|slot| slot.state == "busy").count();
        let ratio = busy * 100 / live.len();
        let high_water_percent = policy.high_water_percent as usize;
        let sustained =
            high_since_ms.is_some_and(|since| now_ms.saturating_sub(since) >= policy.sustain_ms);
        let no_free = busy == live.len();
        if !sustained || (ratio < high_water_percent && !no_free) {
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

    /// Shrink surplus idle slots down to the one baseline slot.
    pub fn shrink_idle(
        &mut self,
        backend_id: &str,
        revision: u64,
        now_ms: i64,
        idle_ms: i64,
    ) -> Result<Vec<String>, String> {
        let mut ready: Vec<(String, i64)> = self
            .slots
            .iter()
            .filter(|slot| {
                slot.backend_id == backend_id && slot.revision == revision && slot.state == "ready"
            })
            .map(|slot| (slot.slot_id.clone(), slot.last_used_ms))
            .collect();
        if self.live_count(backend_id, revision) <= 1 {
            return Ok(Vec::new());
        }
        ready.sort_by_key(|(_, last)| *last);
        let mut removed = Vec::new();
        for (id, last) in ready {
            if self.live_count(backend_id, revision) <= 1 {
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
        let removed = pool.shrink_idle("gvx", 1, 100, 5).unwrap();
        assert_eq!(removed.len(), 1);
        assert_eq!(pool.capacity("gvx", 1).unwrap().total, 1);
    }
}
