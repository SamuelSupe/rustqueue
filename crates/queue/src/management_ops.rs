use crate::management::ManagementResult;
use crate::metadata::{load_optional, store_atomic};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io;
use std::path::{Path, PathBuf};

const FORMAT: u8 = 1;
const MAX_COMPLETED: usize = 8_192;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum OperationState {
    Pending,
    Completed,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct OperationRecord {
    fingerprint: String,
    topic: String,
    state: OperationState,
    result: Option<ManagementResult>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct OperationCatalog {
    format: u8,
    #[serde(default)]
    records: BTreeMap<String, OperationRecord>,
    #[serde(default)]
    completed_order: VecDeque<String>,
    #[serde(skip)]
    pending_topics: HashMap<String, usize>,
    #[serde(skip)]
    pending_total: usize,
}

pub(crate) enum OperationLookup {
    New,
    Pending,
    Completed(ManagementResult),
}

impl Default for OperationCatalog {
    fn default() -> Self {
        Self {
            format: FORMAT,
            records: BTreeMap::new(),
            completed_order: VecDeque::new(),
            pending_topics: HashMap::new(),
            pending_total: 0,
        }
    }
}

impl OperationCatalog {
    fn rebuild_pending_index(&mut self) {
        self.pending_topics.clear();
        self.pending_total = 0;
        for record in self.records.values() {
            if record.state == OperationState::Pending {
                *self.pending_topics.entry(record.topic.clone()).or_default() += 1;
                self.pending_total += 1;
            }
        }
    }

    pub(crate) fn load(data_path: &Path) -> io::Result<(PathBuf, Self)> {
        let path = data_path.join("management-operations.json");
        let mut catalog = load_optional::<Self>(&path)?.unwrap_or_default();
        if catalog.format != FORMAT
            || catalog
                .records
                .iter()
                .any(|(id, record)| !valid_id(id) || record.topic.is_empty())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid management operation catalog",
            ));
        }
        catalog.rebuild_pending_index();
        Ok((path, catalog))
    }

    pub(crate) fn lookup(&self, id: &str, fingerprint: &str) -> io::Result<OperationLookup> {
        validate_id(id)?;
        let Some(record) = self.records.get(id) else {
            return Ok(OperationLookup::New);
        };
        if record.fingerprint != fingerprint {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "management operation ID was reused for a different action",
            ));
        }
        Ok(match (&record.state, &record.result) {
            (OperationState::Pending, _) => OperationLookup::Pending,
            (OperationState::Completed, Some(result)) => OperationLookup::Completed(result.clone()),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "completed management operation has no result",
                ))
            }
        })
    }

    pub(crate) fn prepare(
        &mut self,
        path: &Path,
        id: &str,
        fingerprint: String,
        topic: String,
    ) -> io::Result<()> {
        validate_id(id)?;
        let mut next = self.clone();
        next.records.insert(
            id.to_owned(),
            OperationRecord {
                fingerprint,
                topic,
                state: OperationState::Pending,
                result: None,
            },
        );
        store_atomic(path, &next)?;
        next.rebuild_pending_index();
        *self = next;
        Ok(())
    }

    pub(crate) fn abort(&mut self, path: &Path, id: &str) -> io::Result<()> {
        if !self
            .records
            .get(id)
            .is_some_and(|record| record.state == OperationState::Pending)
        {
            return Ok(());
        }
        let mut next = self.clone();
        next.records.remove(id);
        store_atomic(path, &next)?;
        next.rebuild_pending_index();
        *self = next;
        Ok(())
    }

    pub(crate) fn pending_id(&self, topic: &str, fingerprint: &str) -> Option<String> {
        self.records
            .iter()
            .find(|(_, record)| {
                record.topic == topic
                    && record.fingerprint == fingerprint
                    && record.state == OperationState::Pending
            })
            .map(|(id, _)| id.clone())
    }

    pub(crate) fn complete(
        &mut self,
        path: &Path,
        id: &str,
        result: ManagementResult,
    ) -> io::Result<()> {
        let mut next = self.clone();
        let record = next.records.get(id).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, "management operation disappeared")
        })?;
        let fingerprint = record.fingerprint.clone();
        let topic = record.topic.clone();
        let matching: Vec<_> = next
            .records
            .iter()
            .filter(|(_, record)| {
                record.topic == topic
                    && record.fingerprint == fingerprint
                    && record.state == OperationState::Pending
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in matching {
            let record = next
                .records
                .get_mut(&id)
                .expect("matching operation still exists");
            record.state = OperationState::Completed;
            record.result = Some(result.clone());
            next.completed_order.push_back(id);
        }
        while next.completed_order.len() > MAX_COMPLETED {
            if let Some(expired) = next.completed_order.pop_front() {
                if next
                    .records
                    .get(&expired)
                    .is_some_and(|record| record.state == OperationState::Completed)
                {
                    next.records.remove(&expired);
                }
            }
        }
        store_atomic(path, &next)?;
        next.rebuild_pending_index();
        *self = next;
        Ok(())
    }

    pub(crate) fn pending_count(&self) -> usize {
        self.pending_total
    }

    pub(crate) fn blocks_topic(&self, topic: &str) -> bool {
        self.pending_topics.contains_key(topic)
    }
}

fn validate_id(id: &str) -> io::Result<()> {
    if valid_id(id) {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "management operation ID must be 16..=128 safe ASCII characters",
        ))
    }
}

fn valid_id(id: &str) -> bool {
    (16..=128).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn pending_operations_survive_restart_and_completed_entries_do_not_block() {
        let root = tempdir().unwrap();
        let (path, mut catalog) = OperationCatalog::load(root.path()).unwrap();
        catalog
            .prepare(
                &path,
                "operation-00000001",
                "topic:create:orders".into(),
                "orders".into(),
            )
            .unwrap();
        let (_, mut catalog) = OperationCatalog::load(root.path()).unwrap();
        assert!(catalog.blocks_topic("orders"));
        catalog
            .complete(
                &path,
                "operation-00000001",
                ManagementResult {
                    revision: 2,
                    changed: true,
                },
            )
            .unwrap();
        assert!(!catalog.blocks_topic("orders"));
    }

    #[test]
    fn matching_pending_operation_can_be_adopted_after_the_caller_id_changes() {
        let root = tempdir().unwrap();
        let (path, mut catalog) = OperationCatalog::load(root.path()).unwrap();
        catalog
            .prepare(
                &path,
                "operation-00000001",
                "channel:delete:orders:worker".into(),
                "orders".into(),
            )
            .unwrap();
        assert_eq!(
            catalog.pending_id("orders", "channel:delete:orders:worker"),
            Some("operation-00000001".into())
        );
    }
}
