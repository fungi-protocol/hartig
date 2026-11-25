use crate::store::{ReadResult, StoreError, TopicStore};
use crate::types::{Seq, TopicId};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::fs;
use tokio::io::AsyncWriteExt;

// file name separator for topics directory
const TOPIC_DIR_DOMAIN: &[u8] = b"hartig-pubsub/topic-dir";

#[derive(Default)]
struct TopicIndex {
    len: Seq,
    dupe_index: HashMap<[u8; 32], Seq>,
}

type TopicSlot = Arc<tokio::sync::Mutex<Option<TopicIndex>>>;

pub struct FileStore {
    root: PathBuf,
    topics: Mutex<HashMap<TopicId, TopicSlot>>,
    // Never read: holding it keeps other stores out of this root.
    _lock: std::fs::File,
}

impl FileStore {
    pub async fn open(root: impl AsRef<Path>) -> io::Result<Self> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root).await?;
        // Lock before clearing tmp/, or we could wipe a live store's in-flight writes.
        let lock = lock_root(&root).await?;

        // Anything left in tmp/ is a write that crashed before it was linked.
        let tmp = root.join("tmp");
        if fs::try_exists(&tmp).await? {
            fs::remove_dir_all(&tmp).await?;
        }
        fs::create_dir_all(&tmp).await?;
        fs::create_dir_all(root.join("topics")).await?;
        sync_dir(&root).await?;

        Ok(Self {
            root,
            topics: Mutex::default(),
            _lock: lock,
        })
    }

    fn topic_name(topic: &TopicId) -> String {
        let digest: [u8; 32] = Sha256::new()
            .chain_update(TOPIC_DIR_DOMAIN)
            .chain_update(topic.as_bytes())
            .finalize()
            .into();
        hex::encode(digest)
    }

    fn topic_dir(&self, name: &str) -> PathBuf {
        self.root.join("topics").join(name)
    }

    fn slot(&self, topic: &TopicId) -> TopicSlot {
        let mut topics = self.topics.lock().expect("topics lock poisoned");
        Arc::clone(topics.entry(*topic).or_default())
    }

    fn existing_slot(&self, topic: &TopicId) -> Option<TopicSlot> {
        self.topics
            .lock()
            .expect("topics lock poisoned")
            .get(topic)
            .cloned()
    }

    async fn write_message(&self, name: &str, seq: Seq, message: &[u8]) -> io::Result<()> {
        let tmp_path = self.root.join("tmp").join(format!("{name}-{seq}"));
        let final_path = self.topic_dir(name).join(seq.to_string());

        let mut file = fs::File::create(&tmp_path).await?;
        file.write_all(message).await?;
        file.sync_data().await?;
        drop(file);

        // a hard link refuses to replace a position that already exists.
        let linked = fs::hard_link(&tmp_path, &final_path).await;
        // A leftover temp file is harmless and cleared on the next open
        let _ = fs::remove_file(&tmp_path).await;
        linked
    }
}

async fn lock_root(root: &Path) -> io::Result<std::fs::File> {
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(root.join("lock"))
        .await?
        .into_std()
        .await;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "store directory is in use by another FileStore",
        )),
        Err(std::fs::TryLockError::Error(err)) => Err(err),
    }
}

// Syncing a file doesn't persist its directory entry.
async fn sync_dir(dir: &Path) -> io::Result<()> {
    fs::File::open(dir).await?.sync_all().await
}

fn backend(err: io::Error) -> StoreError {
    StoreError::Backend(err.to_string())
}

fn hash_message(message: &[u8]) -> [u8; 32] {
    Sha256::digest(message).into()
}

fn invalid_data(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

async fn load_index(dir: &Path) -> io::Result<TopicIndex> {
    let mut index = TopicIndex::default();
    let mut entries = match fs::read_dir(dir).await {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(index),
        Err(err) => return Err(err),
    };

    let mut seqs = Vec::new();
    while let Some(entry) = entries.next_entry().await? {
        let seq = entry
            .file_name()
            .to_str()
            .and_then(|name| {
                name.parse::<Seq>()
                    .ok()
                    .filter(|seq| seq.to_string() == name)
            })
            .ok_or_else(|| invalid_data("unexpected file in topic directory"))?;
        seqs.push(seq);
    }
    seqs.sort_unstable();

    // Clients hold positions, so refusing a damaged topic beats renumbering it.
    for (expected, seq) in (0..).zip(seqs) {
        if seq != expected {
            return Err(invalid_data("topic directory has a gap"));
        }
        let message = fs::read(dir.join(seq.to_string())).await?;
        index
            .dupe_index
            .entry(hash_message(&message))
            .or_insert(seq);
        index.len = seq + 1;
    }

    Ok(index)
}

impl TopicStore for FileStore {
    async fn append(&self, topic: &TopicId, message: Vec<u8>) -> Result<Seq, StoreError> {
        let name = Self::topic_name(topic);
        let dir = self.topic_dir(&name);
        let slot = self.slot(topic);
        let mut guard = slot.lock().await;
        let index = match &mut *guard {
            Some(index) => index,
            empty => empty.insert(load_index(&dir).await.map_err(backend)?),
        };

        let message_hash = hash_message(&message);
        if let Some(&seq) = index.dupe_index.get(&message_hash) {
            return Ok(seq);
        }

        let seq = index.len;
        if seq == 0 {
            fs::create_dir_all(&dir).await.map_err(backend)?;
            sync_dir(&self.root.join("topics")).await.map_err(backend)?;
        }
        self.write_message(&name, seq, &message)
            .await
            .map_err(backend)?;

        // The file exists now, so advance even if the sync fails; otherwise every
        // later append would retry a position that is already taken.
        index.len = seq + 1;
        index.dupe_index.insert(message_hash, seq);
        sync_dir(&dir).await.map_err(backend)?;
        Ok(seq)
    }

    async fn read(
        &self,
        topic: &TopicId,
        start: Seq,
        max: Option<usize>,
    ) -> Result<ReadResult, StoreError> {
        let dir = self.topic_dir(&Self::topic_name(topic));
        let slot = match self.existing_slot(topic) {
            Some(slot) => slot,
            // The map starts empty on every open, but topics on disk persist.
            None if fs::try_exists(&dir).await.map_err(backend)? => self.slot(topic),
            None => {
                return Ok(ReadResult {
                    messages: Vec::new(),
                    total_count: 0,
                });
            }
        };

        // Messages below the length never change, so files are read without the lock.
        let total_count = {
            let mut guard = slot.lock().await;
            match &mut *guard {
                Some(index) => index.len,
                empty => empty.insert(load_index(&dir).await.map_err(backend)?).len,
            }
        };

        let end = match max {
            Some(max) => start
                .saturating_add(Seq::try_from(max).unwrap_or(Seq::MAX))
                .min(total_count),
            None => total_count,
        };

        let mut messages = Vec::new();
        for seq in start..end {
            messages.push(fs::read(dir.join(seq.to_string())).await.map_err(backend)?);
        }

        Ok(ReadResult {
            messages,
            total_count,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::FileStore;
    use crate::store::{ReadResult, StoreError, TopicStore, store_contract::store_contract_tests};
    use crate::types::{Seq, TopicId};
    use std::future::Future;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "hartig-pubsub-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&path);
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    struct TempStore {
        store: FileStore,
        _dir: TempDir,
    }

    impl TempStore {
        async fn new() -> Self {
            let dir = TempDir::new();
            let store = FileStore::open(dir.path()).await.unwrap();
            Self { store, _dir: dir }
        }
    }

    impl TopicStore for TempStore {
        fn append(
            &self,
            topic: &TopicId,
            message: Vec<u8>,
        ) -> impl Future<Output = Result<Seq, StoreError>> + Send {
            self.store.append(topic, message)
        }

        fn read(
            &self,
            topic: &TopicId,
            start: Seq,
            max: Option<usize>,
        ) -> impl Future<Output = Result<ReadResult, StoreError>> + Send {
            self.store.read(topic, start, max)
        }
    }

    store_contract_tests!(TempStore::new());

    fn topic(n: u8) -> TopicId {
        TopicId::new([n; 16])
    }

    fn files_under(dir: &Path) -> Vec<PathBuf> {
        let mut found = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                found.extend(files_under(&path));
            }
            found.push(path);
        }
        found
    }

    #[tokio::test]
    async fn messages_and_duplicates_survive_reopen() {
        let dir = TempDir::new();
        let t = topic(1);
        {
            let store = FileStore::open(dir.path()).await.unwrap();
            assert_eq!(store.append(&t, vec![1; 4]).await.unwrap(), 0);
            assert_eq!(store.append(&t, vec![2; 4]).await.unwrap(), 1);
        }

        let store = FileStore::open(dir.path()).await.unwrap();
        let expected = ReadResult {
            messages: vec![vec![1; 4], vec![2; 4]],
            total_count: 2,
        };
        assert_eq!(store.read(&t, 0, None).await.unwrap(), expected);
        assert_eq!(store.append(&t, vec![1; 4]).await.unwrap(), 0);
        assert_eq!(store.append(&t, vec![3; 4]).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn read_unknown_topic_creates_nothing() {
        let dir = TempDir::new();
        let store = FileStore::open(dir.path()).await.unwrap();
        store.read(&topic(1), 0, None).await.unwrap();
        assert!(files_under(&dir.path().join("topics")).is_empty());
        assert!(store.topics.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn open_clears_unfinished_writes() {
        let dir = TempDir::new();
        std::fs::create_dir_all(dir.path().join("tmp")).unwrap();
        std::fs::write(dir.path().join("tmp").join("leftover"), b"partial").unwrap();

        FileStore::open(dir.path()).await.unwrap();
        assert!(files_under(&dir.path().join("tmp")).is_empty());
    }

    #[tokio::test]
    async fn paths_never_contain_the_topic_id() {
        let dir = TempDir::new();
        let store = FileStore::open(dir.path()).await.unwrap();
        let t = topic(0xab);
        store.append(&t, vec![1; 4]).await.unwrap();

        let id = hex::encode(t.as_bytes());
        for path in files_under(dir.path()) {
            assert!(!path.to_string_lossy().contains(&id), "{path:?}");
        }
    }

    #[tokio::test]
    async fn gap_on_disk_is_a_backend_error() {
        let dir = TempDir::new();
        let t = topic(1);
        {
            let store = FileStore::open(dir.path()).await.unwrap();
            store.append(&t, vec![1; 4]).await.unwrap();
            store.append(&t, vec![2; 4]).await.unwrap();
        }
        let topic_dir = dir.path().join("topics").join(FileStore::topic_name(&t));
        std::fs::remove_file(topic_dir.join("0")).unwrap();

        let store = FileStore::open(dir.path()).await.unwrap();
        assert!(matches!(
            store.append(&t, vec![3; 4]).await,
            Err(StoreError::Backend(_))
        ));
    }

    #[tokio::test]
    async fn second_open_of_a_locked_root_fails() {
        let dir = TempDir::new();
        let first = FileStore::open(dir.path()).await.unwrap();
        std::fs::write(dir.path().join("tmp").join("in-flight"), b"partial").unwrap();

        let second = FileStore::open(dir.path()).await;
        assert_eq!(
            second.err().map(|err| err.kind()),
            Some(std::io::ErrorKind::WouldBlock)
        );
        assert_eq!(names_in(&dir.path().join("tmp")), vec!["in-flight"]);

        drop(first);
        FileStore::open(dir.path()).await.unwrap();
    }

    fn names_in(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort_unstable();
        names
    }

    #[tokio::test]
    async fn messages_are_stored_as_one_file_per_position() {
        use sha2::{Digest, Sha256};

        let dir = TempDir::new();
        let store = FileStore::open(dir.path()).await.unwrap();
        let t = topic(7);
        let first = vec![1; 4];
        let second = vec![2; 8];
        assert_eq!(store.append(&t, first.clone()).await.unwrap(), 0);
        assert_eq!(store.append(&t, second.clone()).await.unwrap(), 1);
        assert_eq!(store.append(&t, first.clone()).await.unwrap(), 0);

        let expected_name = hex::encode(
            Sha256::new()
                .chain_update(b"hartig-pubsub/topic-dir")
                .chain_update(t.as_bytes())
                .finalize(),
        );
        let topics = dir.path().join("topics");
        assert_eq!(names_in(&topics), vec![expected_name.clone()]);

        let topic_dir = topics.join(&expected_name);
        assert_eq!(names_in(&topic_dir), vec!["0", "1"]);
        assert_eq!(std::fs::read(topic_dir.join("0")).unwrap(), first);
        assert_eq!(std::fs::read(topic_dir.join("1")).unwrap(), second);

        assert!(names_in(&dir.path().join("tmp")).is_empty());
    }
}
