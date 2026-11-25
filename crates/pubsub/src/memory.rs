use crate::store::{ReadResult, StoreError, Topic, TopicStore};
use crate::types::{Seq, TopicId};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

#[derive(Default)]
struct LogData {
    messages: Vec<Vec<u8>>,
    dupe_index: HashMap<[u8; 32], Seq>,
}

#[derive(Default)]
struct TopicLog {
    data: RwLock<LogData>,
}

impl TopicLog {
    /// Adds `message` unless it's already here, and returns its position either way.
    fn append(&self, message: &[u8]) -> Seq {
        let message_hash = hash_message(message);
        let mut data = self.data.write().expect("topic lock poisoned");

        if let Some(&seq) = data.dupe_index.get(&message_hash) {
            return seq;
        }

        let seq = data.messages.len() as Seq;
        data.messages.push(message.to_vec());
        data.dupe_index.insert(message_hash, seq);
        seq
    }

    fn read(&self, start: Seq, max: Option<usize>) -> ReadResult {
        let data = self.data.read().expect("topic lock poisoned");

        let len = data.messages.len();
        let total_count = len as Seq;

        let start = match usize::try_from(start) {
            Ok(start) if start < len => start,
            _ => {
                return ReadResult {
                    messages: Vec::new(),
                    total_count,
                };
            }
        };

        let end = match max {
            Some(max) => len.min(start.saturating_add(max)),
            None => len,
        };

        ReadResult {
            messages: data.messages[start..end].to_vec(),
            total_count,
        }
    }
}

#[derive(Default)]
pub struct MemoryStore {
    topics: RwLock<HashMap<TopicId, Arc<TopicLog>>>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }
}

fn hash_message(message: &[u8]) -> [u8; 32] {
    Sha256::digest(message).into()
}

impl TopicStore for MemoryStore {
    type Topic<'a> = MemoryTopic<'a>;

    fn topic(&self, id: &TopicId) -> MemoryTopic<'_> {
        MemoryTopic {
            store: self,
            id: *id,
        }
    }
}

pub struct MemoryTopic<'a> {
    store: &'a MemoryStore,
    id: TopicId,
}

impl MemoryTopic<'_> {
    fn existing_log(&self) -> Option<Arc<TopicLog>> {
        self.store
            .topics
            .read()
            .expect("topics lock poisoned")
            .get(&self.id)
            .cloned()
    }
}

impl Topic for MemoryTopic<'_> {
    async fn append(&self, message: &[u8]) -> Result<Seq, StoreError> {
        let log = match self.existing_log() {
            Some(log) => log,
            None => {
                let mut topics = self.store.topics.write().expect("topics lock poisoned");
                Arc::clone(topics.entry(self.id).or_default())
            }
        };
        Ok(log.append(message))
    }

    async fn read(&self, start: Seq, max: Option<usize>) -> Result<ReadResult, StoreError> {
        // Reading must never create a topic.
        let Some(log) = self.existing_log() else {
            return Ok(ReadResult {
                messages: Vec::new(),
                total_count: 0,
            });
        };

        Ok(log.read(start, max))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::MemoryStore;
    use crate::store::{Topic, TopicStore, store_contract::store_contract_tests};
    use crate::types::TopicId;

    store_contract_tests!(async { MemoryStore::new() });

    #[tokio::test]
    async fn read_unknown_topic_creates_nothing() {
        let store = MemoryStore::new();
        store
            .topic(&TopicId::new([1; 16]))
            .read(0, None)
            .await
            .unwrap();
        assert!(store.topics.read().unwrap().is_empty());
    }
}
