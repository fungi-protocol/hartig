use crate::types::{Seq, TopicId};
use std::future::Future;

/// The storage backend itself failed, not the caller's input.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("storage backend failed: {0}")]
    Backend(String),
}

/// Messages read from a topic, plus the topic's length at that moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadResult {
    /// Messages in position order, starting at the requested position.
    pub messages: Vec<Vec<u8>>,
    /// Total messages in the topic, taken in the same atomic step as `messages`.
    pub total_count: Seq,
}

/// Per-topic message logs. Every backend must guarantee:
/// - Messages are append-only and kept in arrival order.
/// - Positions start at 0 per topic and never shift or get reused.
/// - Methods are safe to call concurrently; the backend does its own locking.
/// - Message size is not checked here; the HTTP layer enforces it.
pub trait TopicStore: Send + Sync + 'static {
    type Topic<'a>: Topic
    where
        Self: 'a;

    /// The topic `id`. Getting a topic never creates it.
    fn topic(&self, id: &TopicId) -> Self::Topic<'_>;
}

/// One topic's message log.
pub trait Topic: Send + Sync {
    /// Append `message` and return its position.
    /// - The first append creates the topic; until a message is stored, reading it looks the same as reading an unknown topic.
    /// - A duplicate (same bytes, same topic) stores nothing and returns the original position.
    fn append(&self, message: &[u8]) -> impl Future<Output = Result<Seq, StoreError>> + Send;

    /// Read up to `max` messages from position `start` (`None` reads to the end).
    /// - Reading past the end, or an unknown topic, returns no messages and is not an error.
    /// - Reading never creates a topic.
    fn read(
        &self,
        start: Seq,
        max: Option<usize>,
    ) -> impl Future<Output = Result<ReadResult, StoreError>> + Send;
}

/// Checks that every `TopicStore` backend must pass. Each backend calls these from its own tests.
#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(crate) mod store_contract {
    use super::{ReadResult, Topic, TopicStore};
    use crate::types::{Seq, TopicId};
    use std::sync::Arc;

    fn topic(n: u8) -> TopicId {
        TopicId::new([n; 16])
    }

    fn msg(n: u8) -> Vec<u8> {
        vec![n; 4]
    }

    async fn read_all(store: &impl TopicStore, t: &TopicId) -> ReadResult {
        store.topic(t).read(0, None).await.unwrap()
    }

    pub(crate) async fn positions_increase_by_one(store: Arc<impl TopicStore>) {
        let t = topic(1);
        for n in 0..3 {
            assert_eq!(store.topic(&t).append(&msg(n)).await.unwrap(), Seq::from(n));
        }
    }

    pub(crate) async fn topics_are_isolated(store: Arc<impl TopicStore>) {
        let (a, b) = (topic(1), topic(2));
        assert_eq!(store.topic(&a).append(&msg(1)).await.unwrap(), 0);
        assert_eq!(store.topic(&b).append(&msg(2)).await.unwrap(), 0);
        assert_eq!(store.topic(&a).append(&msg(3)).await.unwrap(), 1);
        assert_eq!(store.topic(&b).append(&msg(4)).await.unwrap(), 1);

        let expected_a = ReadResult {
            messages: vec![msg(1), msg(3)],
            total_count: 2,
        };
        let expected_b = ReadResult {
            messages: vec![msg(2), msg(4)],
            total_count: 2,
        };
        assert_eq!(read_all(&*store, &a).await, expected_a);
        assert_eq!(read_all(&*store, &b).await, expected_b);
    }

    pub(crate) async fn duplicate_is_stored_once(store: Arc<impl TopicStore>) {
        let t = topic(1);
        assert_eq!(store.topic(&t).append(&msg(1)).await.unwrap(), 0);
        assert_eq!(store.topic(&t).append(&msg(2)).await.unwrap(), 1);
        assert_eq!(store.topic(&t).append(&msg(1)).await.unwrap(), 0);
        assert_eq!(store.topic(&t).append(&msg(2)).await.unwrap(), 1);
        assert_eq!(store.topic(&t).append(&msg(3)).await.unwrap(), 2);

        let expected = ReadResult {
            messages: vec![msg(1), msg(2), msg(3)],
            total_count: 3,
        };
        assert_eq!(read_all(&*store, &t).await, expected);
    }

    pub(crate) async fn duplicates_are_per_topic(store: Arc<impl TopicStore>) {
        let (a, b) = (topic(1), topic(2));
        assert_eq!(store.topic(&a).append(&msg(1)).await.unwrap(), 0);
        assert_eq!(store.topic(&b).append(&msg(1)).await.unwrap(), 0);

        let expected = ReadResult {
            messages: vec![msg(1)],
            total_count: 1,
        };
        assert_eq!(read_all(&*store, &a).await, expected);
        assert_eq!(read_all(&*store, &b).await, expected);
    }

    pub(crate) async fn read_from_position_returns_newer(store: Arc<impl TopicStore>) {
        let t = topic(1);
        for n in 0..4 {
            store.topic(&t).append(&msg(n)).await.unwrap();
        }

        let expected = ReadResult {
            messages: vec![msg(2), msg(3)],
            total_count: 4,
        };
        assert_eq!(store.topic(&t).read(2, None).await.unwrap(), expected);
    }

    pub(crate) async fn read_respects_max(store: Arc<impl TopicStore>) {
        let t = topic(1);
        for n in 0..4 {
            store.topic(&t).append(&msg(n)).await.unwrap();
        }

        let expected = ReadResult {
            messages: vec![msg(0), msg(1)],
            total_count: 4,
        };
        assert_eq!(store.topic(&t).read(0, Some(2)).await.unwrap(), expected);

        let from_middle = ReadResult {
            messages: vec![msg(1), msg(2)],
            total_count: 4,
        };
        assert_eq!(store.topic(&t).read(1, Some(2)).await.unwrap(), from_middle);

        let none = ReadResult {
            messages: vec![],
            total_count: 4,
        };
        assert_eq!(store.topic(&t).read(0, Some(0)).await.unwrap(), none);

        let from_middle_to_end = ReadResult {
            messages: vec![msg(2), msg(3)],
            total_count: 4,
        };
        assert_eq!(
            store.topic(&t).read(2, Some(usize::MAX)).await.unwrap(),
            from_middle_to_end
        );

        assert_eq!(
            store.topic(&t).read(0, Some(usize::MAX)).await.unwrap(),
            read_all(&*store, &t).await
        );
    }

    pub(crate) async fn read_past_end_returns_nothing(store: Arc<impl TopicStore>) {
        let t = topic(1);
        for n in 0..4 {
            store.topic(&t).append(&msg(n)).await.unwrap();
        }

        let expected = ReadResult {
            messages: vec![],
            total_count: 4,
        };
        assert_eq!(store.topic(&t).read(4, None).await.unwrap(), expected);
        assert_eq!(store.topic(&t).read(100, None).await.unwrap(), expected);
        assert_eq!(
            store.topic(&t).read(Seq::MAX, None).await.unwrap(),
            expected
        );
    }

    pub(crate) async fn read_unknown_topic_returns_nothing(store: Arc<impl TopicStore>) {
        let t = topic(1);
        let empty = ReadResult {
            messages: vec![],
            total_count: 0,
        };
        assert_eq!(read_all(&*store, &t).await, empty);

        // An empty topic created by the read is invisible through the trait,
        // so each backend checks "reading creates nothing" in its own tests.
        assert_eq!(store.topic(&t).append(&msg(1)).await.unwrap(), 0);
        let expected = ReadResult {
            messages: vec![msg(1)],
            total_count: 1,
        };
        assert_eq!(read_all(&*store, &t).await, expected);
    }

    pub(crate) async fn fan_out(store: Arc<impl TopicStore>) {
        let t = topic(1);
        let sent = vec![msg(1), msg(2), msg(3)];
        for m in &sent {
            store.topic(&t).append(m).await.unwrap();
        }

        let expected = ReadResult {
            messages: sent,
            total_count: 3,
        };
        for _ in 0..3 {
            assert_eq!(read_all(&*store, &t).await, expected);
        }
    }

    pub(crate) async fn appends_continue_after_reads(store: Arc<impl TopicStore>) {
        let t = topic(1);
        store.topic(&t).append(&msg(1)).await.unwrap();
        store.topic(&t).append(&msg(2)).await.unwrap();
        read_all(&*store, &t).await;
        store.topic(&t).read(1, Some(1)).await.unwrap();

        assert_eq!(store.topic(&t).append(&msg(3)).await.unwrap(), 2);
        let expected = ReadResult {
            messages: vec![msg(1), msg(2), msg(3)],
            total_count: 3,
        };
        assert_eq!(read_all(&*store, &t).await, expected);
    }

    pub(crate) async fn reads_during_appends_see_a_consistent_prefix(store: Arc<impl TopicStore>) {
        const WRITERS: u8 = 4;
        const PER_WRITER: u8 = 100;
        let t = topic(1);

        let mut writers = tokio::task::JoinSet::new();
        for writer in 0..WRITERS {
            let store = Arc::clone(&store);
            writers.spawn(async move {
                for i in 0..PER_WRITER {
                    store.topic(&t).append(&[writer, i]).await.unwrap();
                }
            });
        }
        let mut readers = tokio::task::JoinSet::new();
        for _ in 0..WRITERS {
            let store = Arc::clone(&store);
            readers.spawn(async move {
                let mut snapshots = Vec::with_capacity(PER_WRITER.into());
                for _ in 0..PER_WRITER {
                    snapshots.push(read_all(&*store, &t).await);
                }
                snapshots
            });
        }
        writers.join_all().await;
        let snapshots: Vec<Vec<ReadResult>> = readers.join_all().await;

        let all = read_all(&*store, &t).await;
        assert_eq!(all.total_count, Seq::from(WRITERS) * Seq::from(PER_WRITER));
        for per_reader in &snapshots {
            assert!(
                per_reader
                    .windows(2)
                    .all(|w| w[0].total_count <= w[1].total_count)
            );
            for snapshot in per_reader {
                assert_eq!(snapshot.messages.len() as Seq, snapshot.total_count);
                assert_eq!(
                    snapshot.messages[..],
                    all.messages[..snapshot.messages.len()]
                );
            }
        }
    }

    pub(crate) async fn concurrent_appends_get_unique_gap_free_positions(
        store: Arc<impl TopicStore>,
    ) {
        const TASKS: u8 = 8;
        const PER_TASK: u8 = 100;
        let t = topic(1);

        let mut tasks = tokio::task::JoinSet::new();
        for task in 0..TASKS {
            let store = Arc::clone(&store);
            tasks.spawn(async move {
                let mut appended = Vec::with_capacity(PER_TASK.into());
                for i in 0..PER_TASK {
                    let seq = store.topic(&t).append(&[task, i]).await.unwrap();
                    appended.push((task, i, seq));
                }
                appended
            });
        }
        let appended: Vec<Vec<(u8, u8, Seq)>> = tasks.join_all().await;

        for per_task in &appended {
            assert!(per_task.windows(2).all(|w| w[0].2 < w[1].2));
        }

        let total = Seq::from(TASKS) * Seq::from(PER_TASK);
        let mut seqs: Vec<Seq> = appended.iter().flatten().map(|&(_, _, seq)| seq).collect();
        seqs.sort_unstable();
        assert_eq!(seqs, (0..total).collect::<Vec<_>>());

        let all = read_all(&*store, &t).await;
        assert_eq!(all.total_count, total);
        assert_eq!(all.messages.len() as Seq, total);
        for &(task, i, seq) in appended.iter().flatten() {
            assert_eq!(all.messages[seq as usize], vec![task, i]);
        }
    }

    pub(crate) async fn concurrent_duplicates_share_one_position(store: Arc<impl TopicStore>) {
        const TASKS: u8 = 8;
        let t = topic(1);
        store.topic(&t).append(&msg(0)).await.unwrap();

        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..TASKS {
            let store = Arc::clone(&store);
            tasks.spawn(async move { store.topic(&t).append(&msg(1)).await.unwrap() });
        }
        let seqs: Vec<Seq> = tasks.join_all().await;
        assert!(seqs.iter().all(|&seq| seq == 1));

        let expected = ReadResult {
            messages: vec![msg(0), msg(1)],
            total_count: 2,
        };
        assert_eq!(read_all(&*store, &t).await, expected);
    }

    macro_rules! store_contract_tests {
        ($new:expr) => {
            $crate::store::store_contract::store_contract_tests!(
                @each $new;
                positions_increase_by_one,
                topics_are_isolated,
                duplicate_is_stored_once,
                duplicates_are_per_topic,
                read_from_position_returns_newer,
                read_respects_max,
                read_past_end_returns_nothing,
                read_unknown_topic_returns_nothing,
                fan_out,
                appends_continue_after_reads,
                reads_during_appends_see_a_consistent_prefix,
                concurrent_appends_get_unique_gap_free_positions,
                concurrent_duplicates_share_one_position,
            );
        };
        (@each $new:expr; $($name:ident),* $(,)?) => {
            $(
                #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
                async fn $name() {
                    $crate::store::store_contract::$name(std::sync::Arc::new($new.await)).await;
                }
            )*
        };
    }

    pub(crate) use store_contract_tests;
}
