//! SQLite LRU index of tracked objects.

use std::collections::{HashMap, HashSet};
use std::path::Path;
#[cfg(test)]
use std::sync::MutexGuard;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{SystemTime, UNIX_EPOCH};

use derive_more::{Display, Error, From};
use rusqlite::{Connection, OptionalExtension as _, params};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

/// Possible errors returned by index operations.
#[derive(Debug, Display, Error, From)]
pub enum IndexError {
    /// SQLite operation failed.
    #[display("sqlite: {_0}")]
    Sqlite(#[from] rusqlite::Error),
}

/// One row of the LRU index.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    /// Storage ID `bucket/key`.
    pub id: String,

    /// Object size in bytes.
    pub size: u64,

    /// Last access time in nanoseconds since the Unix epoch.
    pub last_access: i64,
}

/// Returns the current time in nanoseconds since the Unix epoch.
pub fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_nanos()).unwrap_or(i64::MAX)
        })
}

struct Inner {
    conn: Connection,
    total: u64,
    count: u64,
}

impl Inner {
    fn to_i64(value: u64) -> i64 {
        i64::try_from(value).unwrap_or(i64::MAX)
    }

    fn to_u64(value: i64) -> u64 {
        u64::try_from(value).unwrap_or_default()
    }

    fn record_put(&mut self, id: &str, size: u64, now: i64) -> Result<(), IndexError> {
        let transaction = self.conn.transaction()?;
        let old = transaction
            .query_row("SELECT size FROM objects WHERE key = ?1", [id], |row| {
                row.get::<_, i64>(0)
            })
            .optional()?;
        transaction.execute(
            "INSERT INTO objects (key, size, last_access) \
             VALUES (?1, ?2, ?3) \
             ON CONFLICT(key) DO UPDATE \
             SET size = excluded.size, last_access = excluded.last_access",
            params![id, Self::to_i64(size), now],
        )?;
        transaction.commit()?;
        match old {
            Some(previous) => {
                self.total = self
                    .total
                    .saturating_sub(Self::to_u64(previous))
                    .saturating_add(size);
            }
            None => {
                self.total = self.total.saturating_add(size);
                self.count += 1;
            }
        }
        Ok(())
    }

    fn touch(&mut self, id: &str, now: i64) -> Result<bool, IndexError> {
        let changed = self.conn.execute(
            "UPDATE objects SET last_access = MAX(last_access, ?2) WHERE key = ?1",
            params![id, now],
        )?;
        Ok(changed > 0)
    }

    fn remove(&mut self, id: &str) -> Result<bool, IndexError> {
        let size = self
            .conn
            .query_row(
                "DELETE FROM objects WHERE key = ?1 RETURNING size",
                [id],
                |row| row.get::<_, i64>(0),
            )
            .optional()?;
        match size {
            Some(size) => {
                self.total = self.total.saturating_sub(Self::to_u64(size));
                self.count = self.count.saturating_sub(1);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn is_unchanged(&self, id: &str, last_access: i64) -> Result<bool, IndexError> {
        let found = self
            .conn
            .query_row(
                "SELECT 1 FROM objects WHERE key = ?1 AND last_access = ?2",
                params![id, last_access],
                |_| Ok(()),
            )
            .optional()?;
        Ok(found.is_some())
    }

    fn upsert_if_absent(
        &mut self,
        id: &str,
        size: u64,
        last_access: i64,
    ) -> Result<bool, IndexError> {
        let changed = self.conn.execute(
            "INSERT OR IGNORE INTO objects (key, size, last_access) VALUES (?1, ?2, ?3)",
            params![id, Self::to_i64(size), last_access],
        )?;
        if changed > 0 {
            self.total = self.total.saturating_add(size);
            self.count += 1;
        }
        Ok(changed > 0)
    }

    fn upsert_many(&mut self, items: &[(String, u64, i64)]) -> Result<u64, IndexError> {
        let transaction = self.conn.transaction()?;
        let mut added = 0_u64;
        let mut added_bytes = 0_u64;
        {
            let mut statement = transaction.prepare_cached(
                "INSERT OR IGNORE INTO objects (key, size, last_access) VALUES (?1, ?2, ?3)",
            )?;
            for (id, size, last_access) in items {
                let changed = statement.execute(params![id, Self::to_i64(*size), last_access])?;
                if changed > 0 {
                    added += 1;
                    added_bytes = added_bytes.saturating_add(*size);
                }
            }
        }
        transaction.commit()?;
        self.total = self.total.saturating_add(added_bytes);
        self.count = self.count.saturating_add(added);
        Ok(added)
    }

    fn oldest(&self, limit: usize, skip: &HashSet<String>) -> Result<Vec<Entry>, IndexError> {
        let fetch = i64::try_from(limit.saturating_add(skip.len())).unwrap_or(i64::MAX);
        let mut statement = self.conn.prepare_cached(
            "SELECT key, size, last_access \
             FROM objects \
             ORDER BY last_access ASC, key ASC \
             LIMIT ?1",
        )?;
        let rows = statement.query_map([fetch], |row| {
            Ok(Entry {
                id: row.get(0)?,
                size: Self::to_u64(row.get(1)?),
                last_access: row.get(2)?,
            })
        })?;
        let mut found = Vec::with_capacity(limit);
        for row in rows {
            let entry = row?;
            if skip.contains(&entry.id) {
                continue;
            }
            found.push(entry);
            if found.len() == limit {
                break;
            }
        }
        Ok(found)
    }

    /// Removes rows with `last_access < before` that are not in `seen`.
    fn prune_missing(&mut self, seen: &HashSet<String>, before: i64) -> Result<u64, IndexError> {
        let transaction = self.conn.transaction()?;
        let stale = {
            let mut statement =
                transaction.prepare("SELECT key FROM objects WHERE last_access < ?1")?;
            let rows = statement.query_map([before], |row| row.get::<_, String>(0))?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        let to_remove = stale
            .iter()
            .filter(|id| !seen.contains(*id))
            .collect::<Vec<_>>();
        if to_remove.is_empty() {
            transaction.commit()?;
            return Ok(0);
        }
        let mut removed = 0_u64;
        let mut removed_bytes = 0_u64;
        {
            let mut delete =
                transaction.prepare("DELETE FROM objects WHERE key = ?1 RETURNING size")?;
            for id in to_remove {
                let size = delete
                    .query_row([id.as_str()], |row| row.get::<_, i64>(0))
                    .optional()?;
                if let Some(size) = size {
                    removed += 1;
                    removed_bytes = removed_bytes.saturating_add(Self::to_u64(size));
                }
            }
        }
        transaction.commit()?;
        self.total = self.total.saturating_sub(removed_bytes);
        self.count = self.count.saturating_sub(removed);
        Ok(removed)
    }

    fn total_bytes(&self) -> u64 {
        self.total
    }

    fn object_count(&self) -> u64 {
        self.count
    }

    fn verify_totals(&self) -> Result<bool, IndexError> {
        let (total, count) = self.conn.query_row(
            "SELECT COALESCE(SUM(size), 0), COUNT(*) FROM objects",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )?;
        Ok(Self::to_u64(total) == self.total && Self::to_u64(count) == self.count)
    }
}

#[derive(Default)]
struct KeyLocks {
    inner: Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
}

impl KeyLocks {
    async fn lock(&self, id: &str) -> OwnedMutexGuard<()> {
        let mutex = {
            let mut map = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            map.retain(|_, weak| weak.upgrade().is_some());
            if let Some(existing) = map.get(id).and_then(Weak::upgrade) {
                existing
            } else {
                let created = Arc::new(AsyncMutex::new(()));
                map.insert(id.to_owned(), Arc::downgrade(&created));
                created
            }
        };
        mutex.lock_owned().await
    }
}

/// LRU index of the tracked objects.
///
/// One mutex guards the connection and the cached totals. Async callers use the async methods,
/// which run every SQLite operation on the blocking pool.
pub struct Index {
    inner: Arc<Mutex<Inner>>,
    key_locks: KeyLocks,
}

impl Index {
    /// Opens the index at the provided path.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub fn open(path: &Path) -> Result<Self, IndexError> {
        let conn = Connection::open(path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
        Self::init(conn)
    }

    /// Opens an in-memory index.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub fn open_in_memory() -> Result<Self, IndexError> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(conn: Connection) -> Result<Self, IndexError> {
        conn.execute_batch(include_str!("schema.sql"))?;
        let (total, count) = conn.query_row(
            "SELECT COALESCE(SUM(size), 0), COUNT(*) FROM objects",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )?;
        Ok(Self {
            inner: Arc::new(Mutex::new(Inner {
                conn,
                total: Inner::to_u64(total),
                count: Inner::to_u64(count),
            })),
            key_locks: KeyLocks::default(),
        })
    }

    async fn run<F, T>(&self, operation: F) -> T
    where
        F: FnOnce(&mut Inner) -> T + Send + 'static,
        T: Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        crate::blocking(move || {
            let mut guard = inner.lock().unwrap_or_else(PoisonError::into_inner);
            operation(&mut guard)
        })
        .await
    }

    /// Serializes mutations of one key between the proxy and the evictor.
    pub async fn lock_key(&self, id: &str) -> OwnedMutexGuard<()> {
        self.key_locks.lock(id).await
    }

    /// Records a successful `PUT` of `size` bytes at `now`.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub async fn record_put(&self, id: &str, size: u64, now: i64) -> Result<(), IndexError> {
        let id = id.to_owned();
        self.run(move |inner| inner.record_put(&id, size, now))
            .await
    }

    /// Updates `last_access` to `now` without moving it backward.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub async fn touch(&self, id: &str, now: i64) -> Result<bool, IndexError> {
        let id = id.to_owned();
        self.run(move |inner| inner.touch(&id, now)).await
    }

    /// Removes one row.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub async fn remove(&self, id: &str) -> Result<bool, IndexError> {
        let id = id.to_owned();
        self.run(move |inner| inner.remove(&id)).await
    }

    /// Checks whether a row still has the given `last_access`.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub async fn is_unchanged(&self, id: &str, last_access: i64) -> Result<bool, IndexError> {
        let id = id.to_owned();
        self.run(move |inner| inner.is_unchanged(&id, last_access))
            .await
    }

    /// Inserts a row only when the ID is unknown.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub async fn upsert_if_absent(
        &self,
        id: &str,
        size: u64,
        last_access: i64,
    ) -> Result<bool, IndexError> {
        let id = id.to_owned();
        self.run(move |inner| inner.upsert_if_absent(&id, size, last_access))
            .await
    }

    /// Inserts unknown rows in one transaction and returns how many were added.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub async fn upsert_many(&self, items: &[(String, u64, i64)]) -> Result<u64, IndexError> {
        let items = items.to_vec();
        self.run(move |inner| inner.upsert_many(&items)).await
    }

    /// Returns up to `limit` oldest rows, skipping the listed IDs.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub async fn oldest(
        &self,
        limit: usize,
        skip: &HashSet<String>,
    ) -> Result<Vec<Entry>, IndexError> {
        let skip = skip.clone();
        self.run(move |inner| inner.oldest(limit, &skip)).await
    }

    /// Removes rows with `last_access < before` that are not in `seen`.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub async fn prune_missing(
        &self,
        seen: &HashSet<String>,
        before: i64,
    ) -> Result<u64, IndexError> {
        let seen = seen.clone();
        self.run(move |inner| inner.prune_missing(&seen, before))
            .await
    }

    /// Returns the cached sum of object sizes.
    pub async fn total_bytes(&self) -> u64 {
        self.run(|inner| inner.total_bytes()).await
    }

    /// Returns the cached object count.
    pub async fn object_count(&self) -> u64 {
        self.run(|inner| inner.object_count()).await
    }

    /// Checks whether the cached totals match SQL `SUM(size)` and `COUNT(*)`.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub async fn verify_totals(&self) -> Result<bool, IndexError> {
        self.run(|inner| inner.verify_totals()).await
    }

    #[cfg(test)]
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    pub(crate) fn record_put_sync(&self, id: &str, size: u64, now: i64) -> Result<(), IndexError> {
        self.lock().record_put(id, size, now)
    }

    #[cfg(test)]
    pub(crate) fn touch_sync(&self, id: &str, now: i64) -> Result<bool, IndexError> {
        self.lock().touch(id, now)
    }

    #[cfg(test)]
    pub(crate) fn remove_sync(&self, id: &str) -> Result<bool, IndexError> {
        self.lock().remove(id)
    }

    #[cfg(test)]
    pub(crate) fn is_unchanged_sync(&self, id: &str, last_access: i64) -> Result<bool, IndexError> {
        self.lock().is_unchanged(id, last_access)
    }

    #[cfg(test)]
    pub(crate) fn upsert_if_absent_sync(
        &self,
        id: &str,
        size: u64,
        last_access: i64,
    ) -> Result<bool, IndexError> {
        self.lock().upsert_if_absent(id, size, last_access)
    }

    #[cfg(test)]
    pub(crate) fn oldest_sync(
        &self,
        limit: usize,
        skip: &HashSet<String>,
    ) -> Result<Vec<Entry>, IndexError> {
        self.lock().oldest(limit, skip)
    }

    #[cfg(test)]
    pub(crate) fn prune_missing_sync(
        &self,
        seen: &HashSet<String>,
        before: i64,
    ) -> Result<u64, IndexError> {
        self.lock().prune_missing(seen, before)
    }

    #[cfg(test)]
    pub(crate) fn total_bytes_sync(&self) -> u64 {
        self.lock().total_bytes()
    }

    #[cfg(test)]
    pub(crate) fn object_count_sync(&self) -> u64 {
        self.lock().object_count()
    }

    #[cfg(test)]
    pub(crate) fn verify_totals_sync(&self) -> Result<bool, IndexError> {
        self.lock().verify_totals()
    }
}

#[cfg(test)]
mod test {
    use std::collections::HashSet;

    use super::Index;

    fn index() -> Index {
        Index::open_in_memory().expect("in-memory index")
    }

    fn ids(index: &Index, limit: usize) -> Vec<String> {
        index
            .oldest_sync(limit, &HashSet::new())
            .unwrap()
            .into_iter()
            .map(|entry| entry.id)
            .collect()
    }

    #[test]
    fn record_put_adds_size_and_count() {
        let index = index();
        index.record_put_sync("b/a", 10, 1).unwrap();
        index.record_put_sync("b/b", 20, 2).unwrap();
        assert_eq!(index.total_bytes_sync(), 30);
        assert_eq!(index.object_count_sync(), 2);
    }

    #[test]
    fn overwrite_replaces_size_and_does_not_double_count() {
        let index = index();
        index.record_put_sync("b/a", 10, 1).unwrap();
        index.record_put_sync("b/a", 25, 2).unwrap();
        assert_eq!(index.total_bytes_sync(), 25);
        assert_eq!(index.object_count_sync(), 1);
        assert_eq!(
            index.oldest_sync(1, &HashSet::new()).unwrap()[0].last_access,
            2
        );
    }

    #[test]
    fn touch_moves_an_entry_to_the_back_of_the_lru_order() {
        let index = index();
        for (id, at) in [("b/a", 1), ("b/b", 2), ("b/c", 3)] {
            index.record_put_sync(id, 1, at).unwrap();
        }
        assert!(index.touch_sync("b/a", 10).unwrap());
        assert_eq!(ids(&index, 10), ["b/b", "b/c", "b/a"]);
    }

    #[test]
    fn touch_never_moves_time_backward() {
        let index = index();
        index.record_put_sync("b/a", 1, 100).unwrap();
        index.touch_sync("b/a", 50).unwrap();
        assert_eq!(
            index.oldest_sync(1, &HashSet::new()).unwrap()[0].last_access,
            100
        );
    }

    #[test]
    fn touch_of_an_unknown_id_adds_nothing() {
        let index = index();
        assert!(!index.touch_sync("b/missing", 5).unwrap());
        assert_eq!(index.object_count_sync(), 0);
    }

    #[test]
    fn oldest_orders_by_time_then_id() {
        let index = index();
        index.record_put_sync("b/z", 1, 5).unwrap();
        index.record_put_sync("b/a", 1, 5).unwrap();
        index.record_put_sync("b/m", 1, 1).unwrap();
        assert_eq!(ids(&index, 10), ["b/m", "b/a", "b/z"]);
    }

    #[test]
    fn oldest_skips_listed_ids_and_still_fills_the_limit() {
        let index = index();
        for (id, at) in [("b/a", 1), ("b/b", 2), ("b/c", 3)] {
            index.record_put_sync(id, 1, at).unwrap();
        }
        let skip = HashSet::from(["b/a".to_owned()]);
        let got: Vec<String> = index
            .oldest_sync(2, &skip)
            .unwrap()
            .into_iter()
            .map(|e| e.id)
            .collect();
        assert_eq!(got, ["b/b", "b/c"]);
    }

    #[test]
    fn remove_updates_totals() {
        let index = index();
        index.record_put_sync("b/a", 10, 1).unwrap();
        assert!(index.remove_sync("b/a").unwrap());
        assert!(!index.remove_sync("b/a").unwrap());
        assert_eq!(
            (index.total_bytes_sync(), index.object_count_sync()),
            (0, 0)
        );
    }

    #[test]
    fn is_unchanged_compares_last_access() {
        let index = index();
        index.record_put_sync("b/a", 1, 7).unwrap();
        assert!(index.is_unchanged_sync("b/a", 7).unwrap());
        index.touch_sync("b/a", 8).unwrap();
        assert!(!index.is_unchanged_sync("b/a", 7).unwrap());
        assert!(!index.is_unchanged_sync("b/none", 7).unwrap());
    }

    #[test]
    fn upsert_if_absent_keeps_an_existing_row() {
        let index = index();
        index.record_put_sync("b/a", 10, 100).unwrap();
        assert!(!index.upsert_if_absent_sync("b/a", 99, 1).unwrap());
        assert!(index.upsert_if_absent_sync("b/new", 5, 1).unwrap());
        assert_eq!(index.total_bytes_sync(), 15);
        assert_eq!(
            index.oldest_sync(1, &HashSet::new()).unwrap()[0].id,
            "b/new"
        );
    }

    #[test]
    fn prune_missing_removes_only_old_unseen_rows() {
        let index = index();
        index.record_put_sync("b/seen", 1, 10).unwrap();
        index.record_put_sync("b/ghost", 2, 10).unwrap();
        index.record_put_sync("b/fresh", 4, 500).unwrap();
        let seen = HashSet::from(["b/seen".to_owned()]);
        assert_eq!(index.prune_missing_sync(&seen, 100).unwrap(), 1);
        assert_eq!(ids(&index, 10), ["b/seen", "b/fresh"]);
        assert_eq!(index.total_bytes_sync(), 5);
    }

    #[test]
    fn state_survives_a_reopen_with_the_same_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("index.sqlite");
        {
            let index = Index::open(&path).unwrap();
            index.record_put_sync("b/a", 10, 1).unwrap();
            index.record_put_sync("b/b", 20, 2).unwrap();
            index.touch_sync("b/a", 3).unwrap();
        }
        let index = Index::open(&path).unwrap();
        assert_eq!(index.total_bytes_sync(), 30);
        assert_eq!(ids(&index, 10), ["b/b", "b/a"]);
    }

    #[test]
    fn cached_totals_match_sql_after_mixed_operations() {
        let index = index();
        let mut seed: u64 = 42;
        for step in 0..2000_i64 {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let id = format!("b/k{}", (seed >> 33) % 50);
            match (seed >> 20) % 4 {
                0 | 1 => index
                    .record_put_sync(&id, (seed >> 40) % 1000 + 1, step)
                    .unwrap(),
                2 => {
                    index.touch_sync(&id, step).unwrap();
                }
                _ => {
                    index.remove_sync(&id).unwrap();
                }
            }
        }
        assert!(index.verify_totals_sync().unwrap());
    }
}
