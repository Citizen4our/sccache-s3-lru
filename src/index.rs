//! SQLite LRU index of tracked objects.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{SystemTime, UNIX_EPOCH};

use derive_more::{Display, Error, From};
use rusqlite::{Connection, OptionalExtension, params};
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
    /// Storage id `bucket/key`.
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
/// One mutex guards the connection and the cached totals. Async callers run the calls on the
/// blocking pool through the crate's blocking helper.
pub struct Index {
    inner: Mutex<Inner>,
    key_locks: KeyLocks,
}

impl Index {
    /// Opens the index at `path`.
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
            inner: Mutex::new(Inner {
                conn,
                total: Self::to_u64(total),
                count: Self::to_u64(count),
            }),
            key_locks: KeyLocks::default(),
        })
    }

    fn to_i64(value: u64) -> i64 {
        i64::try_from(value).unwrap_or(i64::MAX)
    }

    fn to_u64(value: i64) -> u64 {
        u64::try_from(value).unwrap_or(0)
    }

    /// Serializes mutations of one key between the proxy and the evictor.
    pub async fn lock_key(&self, id: &str) -> OwnedMutexGuard<()> {
        self.key_locks.lock(id).await
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn account_removed(inner: &mut Inner, size: Option<i64>) -> bool {
        match size {
            Some(size) => {
                inner.total = inner.total.saturating_sub(Self::to_u64(size));
                inner.count = inner.count.saturating_sub(1);
                true
            }
            None => false,
        }
    }

    /// Records a successful `PUT` of `size` bytes at `now`.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub fn record_put(&self, id: &str, size: u64, now: i64) -> Result<(), IndexError> {
        let mut guard = self.lock();
        let inner = &mut *guard;
        let transaction = inner.conn.transaction()?;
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
                inner.total = inner.total.saturating_sub(Self::to_u64(previous)) + size;
            }
            None => {
                inner.total += size;
                inner.count += 1;
            }
        }
        Ok(())
    }

    /// Updates `last_access` to `now` without moving it backwards.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub fn touch(&self, id: &str, now: i64) -> Result<bool, IndexError> {
        let guard = self.lock();
        let changed = guard.conn.execute(
            "UPDATE objects SET last_access = MAX(last_access, ?2) WHERE key = ?1",
            params![id, now],
        )?;
        Ok(changed > 0)
    }

    /// Removes one row.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub fn remove(&self, id: &str) -> Result<bool, IndexError> {
        let mut guard = self.lock();
        let inner = &mut *guard;
        let size = inner
            .conn
            .query_row(
                "DELETE FROM objects WHERE key = ?1 RETURNING size",
                [id],
                |row| row.get::<_, i64>(0),
            )
            .optional()?;
        Ok(Self::account_removed(inner, size))
    }

    /// Checks whether a row still has the given `last_access`.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub fn is_unchanged(&self, id: &str, last_access: i64) -> Result<bool, IndexError> {
        let guard = self.lock();
        let found = guard
            .conn
            .query_row(
                "SELECT 1 FROM objects WHERE key = ?1 AND last_access = ?2",
                params![id, last_access],
                |_| Ok(()),
            )
            .optional()?;
        Ok(found.is_some())
    }

    /// Inserts a row only when the id is unknown.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub fn upsert_if_absent(
        &self,
        id: &str,
        size: u64,
        last_access: i64,
    ) -> Result<bool, IndexError> {
        let mut guard = self.lock();
        let inner = &mut *guard;
        let changed = inner.conn.execute(
            "INSERT OR IGNORE INTO objects (key, size, last_access) VALUES (?1, ?2, ?3)",
            params![id, Self::to_i64(size), last_access],
        )?;
        if changed > 0 {
            inner.total += size;
            inner.count += 1;
        }
        Ok(changed > 0)
    }

    /// Returns up to `limit` oldest rows, skipping the listed ids.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub fn oldest(&self, limit: usize, skip: &HashSet<String>) -> Result<Vec<Entry>, IndexError> {
        let guard = self.lock();
        let fetch = i64::try_from(limit + skip.len()).unwrap_or(i64::MAX);
        let mut statement = guard.conn.prepare_cached(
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
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub fn prune_missing(&self, seen: &HashSet<String>, before: i64) -> Result<u64, IndexError> {
        let mut guard = self.lock();
        let inner = &mut *guard;
        let stale: Vec<String> = {
            let mut statement = inner
                .conn
                .prepare("SELECT key FROM objects WHERE last_access < ?1")?;
            let rows = statement.query_map([before], |row| row.get::<_, String>(0))?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        let to_remove: Vec<&String> = stale.iter().filter(|id| !seen.contains(*id)).collect();
        if to_remove.is_empty() {
            return Ok(0);
        }
        let mut removed = 0;
        let mut removed_bytes = 0_u64;
        {
            let transaction = inner.conn.transaction()?;
            {
                let mut delete =
                    transaction.prepare("DELETE FROM objects WHERE key = ?1 RETURNING size")?;
                for id in to_remove {
                    let size = delete
                        .query_row([id.as_str()], |row| row.get::<_, i64>(0))
                        .optional()?;
                    if let Some(size) = size {
                        removed += 1;
                        removed_bytes += Self::to_u64(size);
                    }
                }
            }
            transaction.commit()?;
        }
        inner.total = inner.total.saturating_sub(removed_bytes);
        inner.count = inner.count.saturating_sub(removed);
        Ok(removed)
    }

    /// Returns the cached sum of object sizes.
    pub fn total_bytes(&self) -> u64 {
        self.lock().total
    }

    /// Returns the cached object count.
    pub fn object_count(&self) -> u64 {
        self.lock().count
    }

    /// Checks that the cached totals match SQL `SUM(size)` and `COUNT(*)`.
    ///
    /// # Errors
    ///
    /// See [`IndexError`] for details.
    pub fn verify_totals(&self) -> Result<bool, IndexError> {
        let guard = self.lock();
        let (total, count) = guard.conn.query_row(
            "SELECT COALESCE(SUM(size), 0), COUNT(*) FROM objects",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )?;
        Ok(Self::to_u64(total) == guard.total && Self::to_u64(count) == guard.count)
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
            .oldest(limit, &HashSet::new())
            .unwrap()
            .into_iter()
            .map(|entry| entry.id)
            .collect()
    }

    #[test]
    fn record_put_adds_size_and_count() {
        let index = index();
        index.record_put("b/a", 10, 1).unwrap();
        index.record_put("b/b", 20, 2).unwrap();
        assert_eq!(index.total_bytes(), 30);
        assert_eq!(index.object_count(), 2);
    }

    #[test]
    fn overwrite_replaces_size_and_does_not_double_count() {
        let index = index();
        index.record_put("b/a", 10, 1).unwrap();
        index.record_put("b/a", 25, 2).unwrap();
        assert_eq!(index.total_bytes(), 25);
        assert_eq!(index.object_count(), 1);
        assert_eq!(index.oldest(1, &HashSet::new()).unwrap()[0].last_access, 2);
    }

    #[test]
    fn touch_moves_an_entry_to_the_back_of_the_lru_order() {
        let index = index();
        for (id, at) in [("b/a", 1), ("b/b", 2), ("b/c", 3)] {
            index.record_put(id, 1, at).unwrap();
        }
        assert!(index.touch("b/a", 10).unwrap());
        assert_eq!(ids(&index, 10), ["b/b", "b/c", "b/a"]);
    }

    #[test]
    fn touch_never_moves_time_backwards() {
        let index = index();
        index.record_put("b/a", 1, 100).unwrap();
        index.touch("b/a", 50).unwrap();
        assert_eq!(
            index.oldest(1, &HashSet::new()).unwrap()[0].last_access,
            100
        );
    }

    #[test]
    fn touch_of_an_unknown_id_adds_nothing() {
        let index = index();
        assert!(!index.touch("b/missing", 5).unwrap());
        assert_eq!(index.object_count(), 0);
    }

    #[test]
    fn oldest_orders_by_time_then_id() {
        let index = index();
        index.record_put("b/z", 1, 5).unwrap();
        index.record_put("b/a", 1, 5).unwrap();
        index.record_put("b/m", 1, 1).unwrap();
        assert_eq!(ids(&index, 10), ["b/m", "b/a", "b/z"]);
    }

    #[test]
    fn oldest_skips_listed_ids_and_still_fills_the_limit() {
        let index = index();
        for (id, at) in [("b/a", 1), ("b/b", 2), ("b/c", 3)] {
            index.record_put(id, 1, at).unwrap();
        }
        let skip = HashSet::from(["b/a".to_owned()]);
        let got: Vec<String> = index
            .oldest(2, &skip)
            .unwrap()
            .into_iter()
            .map(|e| e.id)
            .collect();
        assert_eq!(got, ["b/b", "b/c"]);
    }

    #[test]
    fn remove_updates_totals() {
        let index = index();
        index.record_put("b/a", 10, 1).unwrap();
        assert!(index.remove("b/a").unwrap());
        assert!(!index.remove("b/a").unwrap());
        assert_eq!((index.total_bytes(), index.object_count()), (0, 0));
    }

    #[test]
    fn is_unchanged_compares_last_access() {
        let index = index();
        index.record_put("b/a", 1, 7).unwrap();
        assert!(index.is_unchanged("b/a", 7).unwrap());
        index.touch("b/a", 8).unwrap();
        assert!(!index.is_unchanged("b/a", 7).unwrap());
        assert!(!index.is_unchanged("b/none", 7).unwrap());
    }

    #[test]
    fn upsert_if_absent_keeps_an_existing_row() {
        let index = index();
        index.record_put("b/a", 10, 100).unwrap();
        assert!(!index.upsert_if_absent("b/a", 99, 1).unwrap());
        assert!(index.upsert_if_absent("b/new", 5, 1).unwrap());
        assert_eq!(index.total_bytes(), 15);
        assert_eq!(index.oldest(1, &HashSet::new()).unwrap()[0].id, "b/new");
    }

    #[test]
    fn prune_missing_removes_only_old_unseen_rows() {
        let index = index();
        index.record_put("b/seen", 1, 10).unwrap();
        index.record_put("b/ghost", 2, 10).unwrap();
        index.record_put("b/fresh", 4, 500).unwrap();
        let seen = HashSet::from(["b/seen".to_owned()]);
        assert_eq!(index.prune_missing(&seen, 100).unwrap(), 1);
        assert_eq!(ids(&index, 10), ["b/seen", "b/fresh"]);
        assert_eq!(index.total_bytes(), 5);
    }

    #[test]
    fn state_survives_a_reopen_with_the_same_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("index.sqlite");
        {
            let index = Index::open(&path).unwrap();
            index.record_put("b/a", 10, 1).unwrap();
            index.record_put("b/b", 20, 2).unwrap();
            index.touch("b/a", 3).unwrap();
        }
        let index = Index::open(&path).unwrap();
        assert_eq!(index.total_bytes(), 30);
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
                    .record_put(&id, (seed >> 40) % 1000 + 1, step)
                    .unwrap(),
                2 => {
                    index.touch(&id, step).unwrap();
                }
                _ => {
                    index.remove(&id).unwrap();
                }
            }
        }
        assert!(index.verify_totals().unwrap());
    }
}
