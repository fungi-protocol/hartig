use crate::store::{ReadResult, StoreError, Topic, TopicStore};
use crate::types::{Seq, TopicId};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs as std_fs;
use std::io::{self, Write};
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use tokio::fs;

// file name separator for topics directory
const TOPIC_DIR_DOMAIN: &[u8] = b"hartig-pubsub/topic-dir";

const BY_HASH: &str = "by-hash";
const BY_SEQ: &str = "by-seq";
const HASH_TO_SEQ: &str = "hash-to-seq";

#[derive(Default)]
struct TopicState {
    len: Mutex<Option<Seq>>,
    dirs_ready: AtomicBool,
}

pub struct FileStore {
    root: PathBuf,
    topics: Mutex<HashMap<TopicId, Arc<TopicState>>>,
    next_tmp: AtomicU64,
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
        fs::File::open(&root).await?.sync_all().await?;

        Ok(Self {
            root,
            topics: Mutex::default(),
            next_tmp: AtomicU64::new(0),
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

    fn topic_dir(&self, topic: &TopicId) -> PathBuf {
        self.root.join("topics").join(Self::topic_name(topic))
    }

    fn tmp_path(&self) -> PathBuf {
        let n = self.next_tmp.fetch_add(1, Ordering::Relaxed);
        self.root.join("tmp").join(n.to_string())
    }

    fn state(&self, topic: &TopicId) -> Arc<TopicState> {
        let mut topics = self.topics.lock().expect("topics lock poisoned");
        Arc::clone(topics.entry(*topic).or_default())
    }

    fn existing_state(&self, topic: &TopicId) -> Option<Arc<TopicState>> {
        self.topics
            .lock()
            .expect("topics lock poisoned")
            .get(topic)
            .cloned()
    }
}

impl TopicStore for FileStore {
    type Topic<'a> = FileTopic<'a>;

    fn topic(&self, id: &TopicId) -> FileTopic<'_> {
        FileTopic {
            store: self,
            id: *id,
            dir: self.topic_dir(id),
        }
    }
}

pub struct FileTopic<'a> {
    store: &'a FileStore,
    id: TopicId,
    dir: PathBuf,
}

impl Topic for FileTopic<'_> {
    async fn append(&self, message: &[u8]) -> Result<Seq, StoreError> {
        let state = self.store.state(&self.id);
        let dir = self.dir.clone();
        let tmp = self.store.tmp_path();
        let message = message.to_vec();
        blocking(move || append_blocking(&dir, &tmp, &state, &message)).await
    }

    async fn read(&self, start: Seq, max: Option<usize>) -> Result<ReadResult, StoreError> {
        let state = match self.store.existing_state(&self.id) {
            Some(state) => state,
            // The map starts empty on every open, but topics on disk persist.
            None if fs::try_exists(&self.dir).await.map_err(backend)? => self.store.state(&self.id),
            None => {
                return Ok(ReadResult {
                    messages: Vec::new(),
                    total_count: 0,
                });
            }
        };
        let dir = self.dir.clone();
        blocking(move || read_blocking(&dir, &state, start, max)).await
    }
}

async fn blocking<T, F>(work: F) -> Result<T, StoreError>
where
    T: Send + 'static,
    F: FnOnce() -> io::Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|err| StoreError::Backend(err.to_string()))?
        .map_err(backend)
}

fn append_blocking(dir: &Path, tmp: &Path, state: &TopicState, message: &[u8]) -> io::Result<Seq> {
    let hash = hex::encode(hash_message(message));
    if let Some(seq) = seq_of(dir, &hash)? {
        return Ok(seq);
    }

    if !state.dirs_ready.load(Ordering::Acquire) {
        create_topic_dirs(dir)?;
        state.dirs_ready.store(true, Ordering::Release);
    }
    store_by_hash(dir, tmp, &hash, message)?;
    assign_seq(dir, state, &hash)
}

fn create_topic_dirs(dir: &Path) -> io::Result<()> {
    for sub in [BY_HASH, BY_SEQ, HASH_TO_SEQ] {
        std_fs::create_dir_all(dir.join(sub))?;
    }
    sync_dir(dir)?;
    match dir.parent() {
        Some(topics) => sync_dir(topics),
        None => Ok(()),
    }
}

fn store_by_hash(dir: &Path, tmp: &Path, hash: &str, message: &[u8]) -> io::Result<()> {
    let written = std_fs::File::create_new(tmp).and_then(|mut file| {
        file.write_all(message)?;
        file.sync_data()
    });
    let stored = written.and_then(|()| std_fs::rename(tmp, dir.join(BY_HASH).join(hash)));
    if stored.is_err() {
        let _ = std_fs::remove_file(tmp);
    }
    stored?;
    sync_dir(&dir.join(BY_HASH))
}

fn assign_seq(dir: &Path, state: &TopicState, hash: &str) -> io::Result<Seq> {
    let mut len = state.len.lock().unwrap_or_else(PoisonError::into_inner);
    let next = match len.take() {
        Some(next) => next,
        None => load_len(dir)?,
    };

    if let Some(seq) = seq_of(dir, hash)? {
        *len = Some(next);
        return Ok(seq);
    }

    symlink(
        Path::new("..").join(BY_HASH).join(hash),
        dir.join(BY_SEQ).join(next.to_string()),
    )?;
    sync_dir(&dir.join(BY_SEQ))?;
    link_hash_to_seq(dir, hash, next)?;

    *len = Some(next + 1);
    Ok(next)
}

fn link_hash_to_seq(dir: &Path, hash: &str, seq: Seq) -> io::Result<()> {
    symlink(
        Path::new("..").join(BY_SEQ).join(seq.to_string()),
        dir.join(HASH_TO_SEQ).join(hash),
    )?;
    sync_dir(&dir.join(HASH_TO_SEQ))
}

fn seq_of(dir: &Path, hash: &str) -> io::Result<Option<Seq>> {
    match std_fs::read_link(dir.join(HASH_TO_SEQ).join(hash)) {
        Ok(target) => link_name(&target)
            .and_then(parse_seq)
            .map(Some)
            .ok_or_else(|| invalid_data("unexpected hash-to-seq link")),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

fn hash_at(dir: &Path, seq: Seq) -> io::Result<String> {
    let target = std_fs::read_link(dir.join(BY_SEQ).join(seq.to_string()))?;
    link_name(&target)
        .map(str::to_owned)
        .ok_or_else(|| invalid_data("unexpected by-seq link"))
}

fn link_name(target: &Path) -> Option<&str> {
    target.file_name().and_then(|name| name.to_str())
}

fn parse_seq(name: &str) -> Option<Seq> {
    name.parse::<Seq>()
        .ok()
        .filter(|seq| seq.to_string() == name)
}

fn load_len(dir: &Path) -> io::Result<Seq> {
    let entries = match std_fs::read_dir(dir.join(BY_SEQ)) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err),
    };

    let mut seqs = Vec::new();
    for entry in entries {
        let seq = entry?
            .file_name()
            .to_str()
            .and_then(parse_seq)
            .ok_or_else(|| invalid_data("unexpected file in by-seq directory"))?;
        seqs.push(seq);
    }
    seqs.sort_unstable();

    // Clients remember sequence numbers, so better to fail than to renumber
    let mut len: Seq = 0;
    for seq in seqs {
        if seq != len {
            return Err(invalid_data("topic directory has a gap"));
        }
        len += 1;
    }

    if let Some(last) = len.checked_sub(1) {
        let hash = hash_at(dir, last)?;
        if seq_of(dir, &hash)?.is_none() {
            link_hash_to_seq(dir, &hash, last)?;
        }
    }
    Ok(len)
}

fn read_blocking(
    dir: &Path,
    state: &TopicState,
    start: Seq,
    max: Option<usize>,
) -> io::Result<ReadResult> {
    // Messages below the length never change, so files are read without the lock.
    let total_count = {
        let mut len = state.len.lock().unwrap_or_else(PoisonError::into_inner);
        match *len {
            Some(len) => len,
            None => *len.insert(load_len(dir)?),
        }
    };

    let end = match max {
        Some(max) => start
            .saturating_add(Seq::try_from(max).unwrap_or(Seq::MAX))
            .min(total_count),
        None => total_count,
    };

    let messages = (start..end)
        .map(|seq| std_fs::read(dir.join(BY_SEQ).join(seq.to_string())))
        .collect::<io::Result<_>>()?;

    Ok(ReadResult {
        messages,
        total_count,
    })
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
fn sync_dir(dir: &Path) -> io::Result<()> {
    std_fs::File::open(dir)?.sync_all()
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

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::{BY_HASH, BY_SEQ, FileStore, FileTopic, HASH_TO_SEQ};
    use crate::store::{
        ReadResult, StoreError, Topic, TopicStore, store_contract::store_contract_tests,
    };
    use crate::types::{Seq, TopicId};
    use sha2::{Digest, Sha256};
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
        type Topic<'a> = FileTopic<'a>;

        fn topic(&self, id: &TopicId) -> FileTopic<'_> {
            self.store.topic(id)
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
            assert_eq!(store.topic(&t).append(&[1; 4]).await.unwrap(), 0);
            assert_eq!(store.topic(&t).append(&[2; 4]).await.unwrap(), 1);
        }

        let store = FileStore::open(dir.path()).await.unwrap();
        let expected = ReadResult {
            messages: vec![vec![1; 4], vec![2; 4]],
            total_count: 2,
        };
        assert_eq!(store.topic(&t).read(0, None).await.unwrap(), expected);
        assert_eq!(store.topic(&t).append(&[1; 4]).await.unwrap(), 0);
        assert_eq!(store.topic(&t).append(&[3; 4]).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn read_unknown_topic_creates_nothing() {
        let dir = TempDir::new();
        let store = FileStore::open(dir.path()).await.unwrap();
        store.topic(&topic(1)).read(0, None).await.unwrap();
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
        store.topic(&t).append(&[1; 4]).await.unwrap();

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
            store.topic(&t).append(&[1; 4]).await.unwrap();
            store.topic(&t).append(&[2; 4]).await.unwrap();
        }
        let topic_dir = dir.path().join("topics").join(FileStore::topic_name(&t));
        std::fs::remove_file(topic_dir.join(BY_SEQ).join("0")).unwrap();

        let store = FileStore::open(dir.path()).await.unwrap();
        assert!(matches!(
            store.topic(&t).append(&[3; 4]).await,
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

    fn hash_name(message: &[u8]) -> String {
        hex::encode(Sha256::digest(message))
    }

    #[tokio::test]
    async fn messages_are_stored_by_hash_and_linked_by_seq() {
        let dir = TempDir::new();
        let store = FileStore::open(dir.path()).await.unwrap();
        let t = topic(7);
        let first = vec![1; 4];
        let second = vec![2; 8];
        assert_eq!(store.topic(&t).append(&first).await.unwrap(), 0);
        assert_eq!(store.topic(&t).append(&second).await.unwrap(), 1);
        assert_eq!(store.topic(&t).append(&first).await.unwrap(), 0);

        let expected_name = hex::encode(
            Sha256::new()
                .chain_update(b"hartig-pubsub/topic-dir")
                .chain_update(t.as_bytes())
                .finalize(),
        );
        let topics = dir.path().join("topics");
        assert_eq!(names_in(&topics), vec![expected_name.clone()]);

        let topic_dir = topics.join(&expected_name);
        assert_eq!(names_in(&topic_dir), vec![BY_HASH, BY_SEQ, HASH_TO_SEQ]);

        let (first_hash, second_hash) = (hash_name(&first), hash_name(&second));
        let mut hashes = vec![first_hash.clone(), second_hash.clone()];
        hashes.sort_unstable();
        assert_eq!(names_in(&topic_dir.join(BY_HASH)), hashes);
        assert_eq!(names_in(&topic_dir.join(HASH_TO_SEQ)), hashes);
        assert_eq!(names_in(&topic_dir.join(BY_SEQ)), vec!["0", "1"]);

        for (seq, hash, message) in [(0, &first_hash, &first), (1, &second_hash, &second)] {
            let by_seq = topic_dir.join(BY_SEQ).join(seq.to_string());
            assert_eq!(
                std::fs::read_link(&by_seq).unwrap(),
                Path::new("..").join(BY_HASH).join(hash)
            );
            assert_eq!(
                std::fs::read_link(topic_dir.join(HASH_TO_SEQ).join(hash)).unwrap(),
                Path::new("..").join(BY_SEQ).join(seq.to_string())
            );
            assert_eq!(&std::fs::read(&by_seq).unwrap(), message);
        }

        assert!(names_in(&dir.path().join("tmp")).is_empty());
    }

    #[tokio::test]
    async fn missing_hash_to_seq_link_is_restored_on_load() {
        let dir = TempDir::new();
        let t = topic(1);
        {
            let store = FileStore::open(dir.path()).await.unwrap();
            store.topic(&t).append(&[1; 4]).await.unwrap();
            store.topic(&t).append(&[2; 4]).await.unwrap();
        }
        let topic_dir = dir.path().join("topics").join(FileStore::topic_name(&t));
        let link = topic_dir.join(HASH_TO_SEQ).join(hash_name(&[2; 4]));
        std::fs::remove_file(&link).unwrap();

        let store = FileStore::open(dir.path()).await.unwrap();
        assert_eq!(store.topic(&t).append(&[3; 4]).await.unwrap(), 2);
        assert_eq!(store.topic(&t).append(&[2; 4]).await.unwrap(), 1);
        assert_eq!(
            std::fs::read_link(&link).unwrap(),
            Path::new("..").join(BY_SEQ).join("1")
        );
        assert_eq!(store.topic(&t).read(0, None).await.unwrap().total_count, 3);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dropped_appends_leave_the_topic_consistent() {
        use std::future::Future;
        use std::task::{Context, Waker};

        const MESSAGES: u8 = 20;
        let dir = TempDir::new();
        let store = FileStore::open(dir.path()).await.unwrap();
        let t = topic(1);

        for n in 0..MESSAGES {
            let topic = store.topic(&t);
            let message = [n; 4];
            let mut append = std::pin::pin!(topic.append(&message));
            let _ = append
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()));
        }

        let mut seqs = Vec::new();
        for n in 0..MESSAGES {
            seqs.push(store.topic(&t).append(&[n; 4]).await.unwrap());
        }
        let mut sorted = seqs.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, (0..Seq::from(MESSAGES)).collect::<Vec<_>>());

        let all = store.topic(&t).read(0, None).await.unwrap();
        assert_eq!(all.total_count, Seq::from(MESSAGES));
        for (n, seq) in (0..MESSAGES).zip(seqs) {
            assert_eq!(all.messages[seq as usize], vec![n; 4]);
        }
    }
}
