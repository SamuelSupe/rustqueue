use crate::management::ManagementResult;
use crate::metadata::{load_optional, store_atomic};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io;
use std::path::{Path, PathBuf};

const FORMAT: u8 = 1;
// Only the hot set is bounded. Reconciliation can replay any completed ID after
// refreshing its expected revision, even long after the original owner replied.
const HOT_COMPLETED: usize = 8_192;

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
    receipts: PathBuf,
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
            receipts: PathBuf::new(),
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
        catalog.receipts = data_path.join("management-receipts");
        catalog.rebuild_pending_index();
        Ok((path, catalog))
    }

    pub(crate) fn lookup(&self, id: &str, fingerprint: &str) -> io::Result<OperationLookup> {
        validate_id(id)?;
        let archived;
        let record = if let Some(record) = self.records.get(id) {
            record
        } else {
            archived = load_optional::<OperationRecord>(&self.receipt_path(id))?;
            match archived.as_ref() {
                None => return Ok(OperationLookup::New),
                Some(record) if record.state == OperationState::Completed => record,
                Some(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid management receipt",
                    ))
                }
            }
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

    fn receipt_path(&self, id: &str) -> PathBuf {
        // IDs are already validated as bounded, path-safe ASCII.
        self.receipts.join(format!("{id}.json"))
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
        if next.completed_order.len() > HOT_COMPLETED {
            std::fs::create_dir_all(&self.receipts)?;
            // Persist the directory entry before replacing the only catalog
            // that still has the result. A crash may leave both copies.
            std::fs::File::open(path.parent().expect("catalog parent"))?.sync_all()?;
        }
        while next.completed_order.len() > HOT_COMPLETED {
            let oldest = next.completed_order.pop_front().expect("nonempty hot set");
            if let Some(record) = next.records.get(&oldest) {
                if record.state == OperationState::Completed {
                    store_atomic(&self.receipt_path(&oldest), record)?;
                    next.records.remove(&oldest);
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
    use crate::{Broker, BrokerConfig, BrokerError, TopicManagementAction};
    use std::time::Duration;
    use tempfile::tempdir;

    #[tokio::test]
    async fn archived_empty_receipt_protects_new_messages_across_restart() {
        let root = tempdir().unwrap();
        let config = BrokerConfig {
            data_path: root.path().into(),
            ..Default::default()
        };
        let id = "empty-orders-0001";
        let broker = Broker::open(config.clone()).unwrap();
        broker.create_channel("orders", "workers").await.unwrap();
        let result = broker
            .manage_topic(
                id,
                "orders",
                TopicManagementAction::Empty,
                broker.registry_revision(),
                None,
                None,
            )
            .await
            .unwrap();
        drop(broker);

        // Populate the existing v7 hot set without thousands of fsyncs.
        let (path, mut catalog) = OperationCatalog::load(root.path()).unwrap();
        for n in 1..HOT_COMPLETED {
            let key = format!("other-operation-{n:08}");
            catalog.records.insert(
                key.clone(),
                OperationRecord {
                    fingerprint: format!("other-{n}"),
                    topic: "other".into(),
                    state: OperationState::Completed,
                    result: Some(result.clone()),
                },
            );
            catalog.completed_order.push_back(key);
        }
        store_atomic(&path, &catalog).unwrap();
        let broker = Broker::open(config.clone()).unwrap();
        broker
            .manage_topic(
                "create-other-0001",
                "other",
                TopicManagementAction::Create,
                broker.registry_revision(),
                None,
                None,
            )
            .await
            .unwrap();
        drop(broker);
        let broker = Broker::open(config).unwrap();
        broker
            .publish("orders", vec![b"new".to_vec()], Duration::ZERO)
            .await
            .unwrap();
        let replay = broker
            .manage_topic(
                id,
                "orders",
                TopicManagementAction::Empty,
                broker.registry_revision(),
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(replay, result);
        assert!(matches!(
            broker
                .manage_topic(
                    id,
                    "orders",
                    TopicManagementAction::Pause,
                    broker.registry_revision(),
                    None,
                    None
                )
                .await,
            Err(BrokerError::OperationConflict)
        ));
        let delivery = broker
            .next_message("orders", "workers", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&*delivery.body, b"new");
    }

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
