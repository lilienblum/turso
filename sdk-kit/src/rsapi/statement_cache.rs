//! Per-connection prepared programs with a shared process budget.
//! Only immutable programs are retained. Bindings and execution state belong
//! to the caller, which may outlive an eviction.
use std::{
    collections::{hash_map::DefaultHasher, VecDeque},
    hash::{Hash, Hasher},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
        Arc, OnceLock,
    },
};
use turso_core::{Connection, PreparedProgram, QueryMode, Statement};

pub const DEFAULT_MAX_BYTES: usize = 64 * 1024 * 1024;
const CONNECTION_BYTES: usize = 512 * 1024;
const MAX_ENTRIES: usize = 64;
const HISTORY: usize = 2 * MAX_ENTRIES;

static BUDGET: OnceLock<Arc<Budget>> = OnceLock::new();

/// Set the process budget once, before opening connections. Zero disables
/// retention. Returns false if the budget was already initialized.
pub fn configure(max_bytes: usize) -> bool {
    BUDGET.set(Arc::new(Budget::new(max_bytes))).is_ok()
}

#[derive(Debug, Default)]
pub struct Stats {
    pub max_bytes: usize,
    pub retained_bytes: usize,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub compile_nanos: u64,
}

/// Approximate process-wide counters for prepare_cached. Retained bytes are
/// estimated program charges, excluding live handles and allocator overhead.
pub fn stats() -> Stats {
    BUDGET.get().map_or_else(
        || Stats {
            max_bytes: DEFAULT_MAX_BYTES,
            ..Stats::default()
        },
        |budget| budget.stats(),
    )
}

#[derive(Default)]
struct Budget {
    limit: usize,
    used: AtomicUsize,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    compile_nanos: AtomicU64,
}

impl Budget {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            ..Self::default()
        }
    }

    fn stats(&self) -> Stats {
        Stats {
            max_bytes: self.limit,
            retained_bytes: self.used.load(Relaxed),
            hits: self.hits.load(Relaxed),
            misses: self.misses.load(Relaxed),
            evictions: self.evictions.load(Relaxed),
            compile_nanos: self.compile_nanos.load(Relaxed),
        }
    }

    // Reserve only the net increase before evicting anything. If another
    // connection filled the budget we can still reuse our own space.
    fn replace(&self, old: usize, new: usize) -> bool {
        if new <= old {
            self.used.fetch_sub(old - new, Relaxed);
            return true;
        }
        let extra = new - old;
        let mut used = self.used.load(Relaxed);
        while extra <= self.limit - used {
            match self
                .used
                .compare_exchange_weak(used, used + extra, Relaxed, Relaxed)
            {
                Ok(_) => return true,
                Err(current) => used = current,
            }
        }
        false
    }
}

struct Entry {
    sql: Box<str>,
    program: Arc<PreparedProgram>,
    mode: QueryMode,
    bytes: usize,
}

pub(super) struct StatementCache {
    budget: Arc<Budget>,
    bytes: usize,
    // Most recently used first. The small hard limit bounds linear scans.
    entries: VecDeque<Entry>,
    recent: VecDeque<u64>,
}

impl Default for StatementCache {
    fn default() -> Self {
        let budget = BUDGET.get_or_init(|| Arc::new(Budget::new(DEFAULT_MAX_BYTES)));
        Self::new(budget.clone())
    }
}

impl StatementCache {
    fn new(budget: Arc<Budget>) -> Self {
        Self {
            budget,
            bytes: 0,
            entries: VecDeque::new(),
            recent: VecDeque::new(),
        }
    }

    pub(super) fn get(
        &mut self,
        sql: &str,
        conn: &Connection,
    ) -> Option<(Arc<PreparedProgram>, QueryMode)> {
        if let Some(index) = self.entries.iter().position(|e| &*e.sql == sql) {
            let entry = self.entries.remove(index).unwrap();
            if entry.program.is_compatible_with(conn) {
                let result = (entry.program.clone(), entry.mode);
                self.entries.push_front(entry);
                self.budget.hits.fetch_add(1, Relaxed);
                return Some(result);
            }
            self.bytes -= entry.bytes;
            self.budget.used.fetch_sub(entry.bytes, Relaxed);
            self.budget.evictions.fetch_add(1, Relaxed);
        }
        self.budget.misses.fetch_add(1, Relaxed);
        None
    }

    pub(super) fn record(&mut self, sql: &str, statement: &Statement, nanos: u64) {
        self.budget.compile_nanos.fetch_add(nanos, Relaxed);
        if self.budget.limit == 0 {
            return;
        }

        // Admit on the second successful prepare. A fingerprint collision
        // can only admit early. Lookup always compares the entire SQL text.
        let mut hasher = DefaultHasher::new();
        sql.hash(&mut hasher);
        let key = hasher.finish();
        let Some(index) = self.recent.iter().position(|&k| k == key) else {
            if self.recent.len() == HISTORY {
                self.recent.pop_back();
            }
            self.recent.push_front(key);
            return;
        };
        self.recent.remove(index);
        // Another caller may have installed this program during compilation.
        if self.entries.iter().any(|e| &*e.sql == sql) {
            return;
        }
        let program = statement.get_program().prepared();
        let bytes = charge(sql, program);
        if bytes > CONNECTION_BYTES || bytes > self.budget.limit {
            return;
        }

        let mut freed = 0;
        let mut keep = self.entries.len();
        loop {
            if keep < MAX_ENTRIES
                && self.bytes - freed + bytes <= CONNECTION_BYTES
                && self.budget.replace(freed, bytes)
            {
                break;
            }
            if keep == 0 {
                return;
            }
            keep -= 1;
            freed += self.entries[keep].bytes;
        }
        if freed > 0 {
            self.budget
                .evictions
                .fetch_add((self.entries.len() - keep) as u64, Relaxed);
            self.entries.truncate(keep);
        }
        self.bytes = self.bytes - freed + bytes;
        self.entries.push_front(Entry {
            sql: sql.into(),
            program: program.clone(),
            mode: statement.get_query_mode(),
            bytes,
        });
    }
}

impl Drop for StatementCache {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Relaxed);
    }
}

// Charge vector capacity, not just SQL length. SELECT * can expand a short
// string into a large program. Allow headroom for nested allocations such as
// expressions and names without traversing shared schema objects.
fn charge(sql: &str, p: &PreparedProgram) -> usize {
    fn allocated<T>(v: &Vec<T>) -> usize {
        v.capacity() * size_of::<T>()
    }
    let arrays = allocated(&p.insns)
        + allocated(&p.cursor_ref)
        + allocated(&p.parameters.list)
        + allocated(&p.result_columns)
        + allocated(&p.result_column_types)
        + allocated(&p.result_array_decode)
        + allocated(&p.custom_collations)
        + allocated(&p.explain.comments)
        + size_of_val(p.table_references.joined_tables());
    size_of::<Entry>() + sql.len() + size_of::<PreparedProgram>() + p.sql.capacity() + arrays * 2
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        rsapi::{TursoConnection, TursoDatabase, TursoDatabaseConfig, TursoStatusCode},
        IoBackend,
    };
    use turso_core::OpenFlags;
    fn connection(budget: &Arc<Budget>) -> Arc<TursoConnection> {
        let db = TursoDatabase::new(TursoDatabaseConfig {
            path: ":memory:".to_string(),
            experimental_features: None,
            async_io: false,
            encryption: None,
            vfs: IoBackend::Default,
            io: None,
            db_file: None,
            page_codec: None,
            open_flags: OpenFlags::default(),
        });
        assert!(!db.open().unwrap().is_io());

        let conn = db.connect().unwrap();
        *conn.shared.cached_statements.lock().unwrap() = StatementCache::new(budget.clone());
        conn
    }

    fn warm(conn: &TursoConnection, sql: &str) {
        conn.prepare_cached(sql).unwrap();
        conn.prepare_cached(sql).unwrap();
    }

    #[test]
    fn cached_programs_are_bounded_and_live_statements_survive_eviction() {
        let budget = Arc::new(Budget::new(DEFAULT_MAX_BYTES));
        let conn = connection(&budget);
        conn.prepare_cached("SELECT -1").unwrap();
        let mut live = conn.prepare_cached("SELECT -1").unwrap();
        for i in 0..MAX_ENTRIES {
            warm(&conn, &format!("SELECT {i}"));
        }
        assert_eq!(
            conn.shared.cached_statements.lock().unwrap().entries.len(),
            MAX_ENTRIES
        );
        assert_eq!(budget.stats().evictions, 1);
        assert_eq!(live.step(None).unwrap(), TursoStatusCode::Row);

        // Refresh the oldest entry, then force one eviction.
        conn.prepare_cached("SELECT 0").unwrap();
        warm(&conn, "SELECT -2");
        conn.prepare_cached("SELECT 0").unwrap();
        conn.prepare_cached("SELECT 1").unwrap();
        assert_eq!(budget.stats().hits, 2);
        assert_eq!(budget.stats().evictions, 2);
    }

    #[test]
    fn one_offs_do_not_displace_recurring_programs() {
        let budget = Arc::new(Budget::new(DEFAULT_MAX_BYTES));
        let conn = connection(&budget);
        for ddl in ["CREATE TABLE orders(id INTEGER PRIMARY KEY, customer INTEGER NOT NULL, cents INTEGER NOT NULL)", "CREATE INDEX orders_by_customer ON orders(customer, id DESC)"] {
            assert_eq!(conn.prepare_single(ddl).unwrap().step(None).unwrap(), TursoStatusCode::Done);
        }
        let sql = |i| {
            format!("SELECT id AS order_{i},customer,cents FROM orders WHERE customer=? ORDER BY id DESC LIMIT ?")
        };
        for _ in 0..2 {
            for i in 0..32 {
                conn.prepare_cached(sql(i)).unwrap();
            }
        }
        let used = budget.stats().retained_bytes;
        assert!(used > 0);
        for i in 0..2 * HISTORY {
            conn.prepare_cached(format!("SELECT {i} + 1")).unwrap();
        }
        for i in 0..32 {
            conn.prepare_cached(sql(i)).unwrap();
        }
        assert_eq!(budget.stats().retained_bytes, used);
        assert_eq!(budget.stats().hits, 32);
        assert_eq!(budget.stats().misses, 64 + 2 * HISTORY as u64);
        assert_eq!(budget.stats().evictions, 0);
    }

    #[test]
    fn wide_programs_reach_the_byte_limit_before_the_entry_limit() {
        let budget = Arc::new(Budget::new(DEFAULT_MAX_BYTES));
        let conn = connection(&budget);
        let columns = (0..64)
            .map(|i| format!("1 AS col_{i}"))
            .collect::<Vec<_>>()
            .join(",");
        for i in 0..MAX_ENTRIES {
            warm(&conn, &format!("SELECT {columns}, {i}"));
            assert!(budget.stats().retained_bytes <= CONNECTION_BYTES);
        }
        assert!(budget.stats().evictions > 0);
        assert!(budget.stats().retained_bytes > 0);
    }

    #[test]
    fn budget_is_shared_and_released_on_close_or_drop() {
        let sql = "SELECT 1";
        let probe = Arc::new(Budget::new(DEFAULT_MAX_BYTES));
        let conn = connection(&probe);
        warm(&conn, sql);
        let bytes = probe.stats().retained_bytes;
        assert!(bytes > 0);
        let budget = Arc::new(Budget::new(bytes));
        let a = connection(&budget);
        let b = connection(&budget);
        warm(&a, sql);
        warm(&b, sql);
        assert_eq!(budget.stats().retained_bytes, bytes);
        assert!(b
            .shared
            .cached_statements
            .lock()
            .unwrap()
            .entries
            .is_empty());
        warm(&a, "SELECT 2");
        assert_eq!(budget.stats().evictions, 1);
        a.close().unwrap();
        assert_eq!(budget.stats().retained_bytes, 0);
        warm(&b, sql);
        assert_eq!(budget.stats().retained_bytes, bytes);
        drop(b);
        assert_eq!(budget.stats().retained_bytes, 0);
    }

    #[test]
    fn oversized_and_disabled_programs_still_run() {
        for limit in [0, 100] {
            let budget = Arc::new(Budget::new(limit));
            let conn = connection(&budget);
            warm(&conn, "SELECT 1");
            assert_eq!(
                conn.prepare_cached("SELECT 1").unwrap().step(None).unwrap(),
                TursoStatusCode::Row
            );
            assert_eq!(budget.stats().hits, 0);
            assert_eq!(budget.stats().retained_bytes, 0);
        }
    }
}
