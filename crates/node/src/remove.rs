use crate::snapshot::PlanSnapshot;
use crate::storage::{RuntimePaths, atomic_write_json, read_json};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const PLAN_TTL_MS: i64 = 10 * 60 * 1000;
pub const REMOVE_GRACE_MS: i64 = 24 * 60 * 60 * 1000;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RemovePlan {
    pub plan_id: String,
    pub nonce: String,
    pub backend_id: String,
    pub revision: u64,
    pub active: bool,
    pub busy: u64,
    pub idle: u64,
    pub bytes_estimate: u64,
    pub affected_sandboxes: Vec<String>,
    pub expires_at: i64,
    /// planned | scheduled | cancelled | done
    pub state: String,
    #[serde(default)]
    pub created_at_ms: i64,
    #[serde(default)]
    pub execute_at_ms: Option<i64>,
    #[serde(default)]
    pub bytes_freed: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct PlansFile {
    schema: u32,
    #[serde(default)]
    plans: BTreeMap<String, RemovePlan>,
}

pub struct RemoveStore {
    paths: RuntimePaths,
    plans: BTreeMap<String, RemovePlan>,
}

impl RemoveStore {
    pub fn open(paths: &RuntimePaths) -> Result<Self, String> {
        let file = paths.backend_dir().join("remove-plans.json");
        let plans = read_json::<PlansFile>(&file)?
            .filter(|value| value.schema == 1)
            .map(|value| value.plans)
            .unwrap_or_default();
        Ok(Self {
            paths: paths.clone(),
            plans,
        })
    }

    fn save(&self) -> Result<(), String> {
        atomic_write_json(
            &self.paths.backend_dir().join("remove-plans.json"),
            &PlansFile {
                schema: 1,
                plans: self.plans.clone(),
            },
        )
    }

    pub fn insert(&mut self, plan: RemovePlan) -> Result<(), String> {
        self.plans.insert(plan.plan_id.clone(), plan);
        self.save()
    }

    pub fn get(&self, plan_id: &str) -> Option<&RemovePlan> {
        self.plans.get(plan_id)
    }

    pub fn get_mut(&mut self, plan_id: &str) -> Option<&mut RemovePlan> {
        self.plans.get_mut(plan_id)
    }

    pub fn schedule(&mut self, plan_id: &str, execute_at_ms: i64) -> Result<(), String> {
        let plan = self.plans.get_mut(plan_id).ok_or("unknown remove plan")?;
        if plan.state != "planned" {
            return Err("remove plan is not in planned state".to_owned());
        }
        plan.state = "scheduled".to_owned();
        plan.execute_at_ms = Some(execute_at_ms);
        self.save()
    }

    pub fn cancel(&mut self, plan_id: &str, now_ms: i64) -> Result<(), String> {
        let plan = self.plans.get_mut(plan_id).ok_or("unknown remove plan")?;
        if plan.state == "cancelled" {
            return Ok(());
        }
        if plan.state == "done" || plan.state == "executing" {
            return Err("plan_expired: removal already started or finished".to_owned());
        }
        if plan.state == "scheduled" && plan.execute_at_ms.is_some_and(|at| at <= now_ms) {
            return Err("plan_expired: grace period has elapsed".to_owned());
        }
        plan.state = "cancelled".to_owned();
        plan.execute_at_ms = None;
        self.save()
    }

    pub fn due(&self, now_ms: i64) -> Vec<RemovePlan> {
        self.plans
            .values()
            .filter(|plan| {
                plan.state == "scheduled" && plan.execute_at_ms.is_some_and(|at| at <= now_ms)
            })
            .cloned()
            .collect()
    }

    pub fn mark_executing(&mut self, plan_id: &str) -> Result<(), String> {
        let plan = self.plans.get_mut(plan_id).ok_or("unknown remove plan")?;
        if plan.state != "scheduled" {
            return Err("remove plan is not scheduled".to_owned());
        }
        plan.state = "executing".to_owned();
        self.save()
    }

    pub fn mark_done(&mut self, plan_id: &str, bytes_freed: u64) -> Result<(), String> {
        let plan = self.plans.get_mut(plan_id).ok_or("unknown remove plan")?;
        plan.state = "done".to_owned();
        plan.bytes_freed = Some(bytes_freed);
        self.save()
    }

    pub fn snapshot(&self) -> Vec<PlanSnapshot> {
        self.plans
            .values()
            .map(|plan| PlanSnapshot {
                plan_id: plan.plan_id.clone(),
                backend_id: plan.backend_id.clone(),
                revision: plan.revision,
                state: plan.state.clone(),
                execute_at_ms: plan.execute_at_ms,
                bytes_estimate: plan.bytes_estimate,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan() -> RemovePlan {
        RemovePlan {
            plan_id: "p1".into(),
            nonce: "n".into(),
            backend_id: "gvx".into(),
            revision: 2,
            active: false,
            busy: 0,
            idle: 1,
            bytes_estimate: 10,
            affected_sandboxes: vec![],
            expires_at: 100,
            state: "planned".into(),
            created_at_ms: 1,
            execute_at_ms: None,
            bytes_freed: None,
        }
    }

    #[test]
    fn schedule_cancel_and_due_are_persistent_and_time_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::new(dir.path());
        paths.ensure_layout().unwrap();
        let mut store = RemoveStore::open(&paths).unwrap();
        store.insert(plan()).unwrap();
        store.schedule("p1", 500).unwrap();
        let mut reopened = RemoveStore::open(&paths).unwrap();
        assert!(reopened.due(499).is_empty());
        assert_eq!(reopened.due(500).len(), 1);
        reopened.schedule("p1", 500).unwrap_err();
        reopened.cancel("p1", 499).unwrap();
        assert!(reopened.cancel("p1", 600).is_ok(), "cancel is idempotent");
        assert!(reopened.due(600).is_empty());
    }
}
