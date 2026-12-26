//! The memory pool of one query. DataFusion's `FairSpillPool` shares memory evenly among operators
//! that can spill, and gives the rest to whoever asks first. A sort that spilled asks again, to read
//! its runs back: it can do so with a few at a time, but takes all it is given, and nothing is left
//! for the other sorts and the merge above them. Here the sorts read their runs back within even
//! shares of half the pool. Where that is not enough, [`crate::session::Lens::query`] runs the
//! statement again in one partition: one sort, with nobody to compete with.

use std::collections::HashSet;
use std::fmt;
use std::sync::Mutex;

use arrow::array::{Array, ArrayData, RecordBatch};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, human_readable_size,
};

#[derive(Debug)]
pub(crate) struct QueryPool {
    limit: usize,
    /// What every sort sets aside for its merge, see [`merge_reserve`]: never refused for the sake of
    /// even shares.
    reserve: usize,
    state: Mutex<State>,
}

/// Bytes in use by, and number of, operators that ask in the same way.
#[derive(Debug, Default)]
struct State {
    /// Can spill, so may be told no.
    spill: Class,
    /// Sorts reading their runs back.
    merge: Class,
    /// First come, first served.
    other: Class,
    /// A sort was told no.
    sort_refused: bool,
}

#[derive(Debug, Default)]
struct Class {
    consumers: usize,
    used: usize,
}

fn sorts(c: &MemoryConsumer) -> bool {
    c.name().starts_with("ExternalSorter")
}

fn merges(c: &MemoryConsumer) -> bool {
    c.name().starts_with("ExternalSorterMerge")
}

/// Whether `e` says that memory ran out, not the temporary disk.
pub(crate) fn out_of_memory(e: &DataFusionError) -> bool {
    matches!(e.find_root(), DataFusionError::ResourcesExhausted(m) if !m.contains("used disk space"))
}

/// What a set of batches holds in memory. Operators return one large batch in slices, and each slice
/// reports the whole: a buffer counts once.
#[derive(Default)]
pub(crate) struct Held(HashSet<usize>);

impl Held {
    /// The bytes `batch` adds.
    pub(crate) fn add(&mut self, batch: &RecordBatch) -> usize {
        batch
            .columns()
            .iter()
            .map(|c| self.array(&c.to_data()))
            .sum()
    }

    fn array(&mut self, d: &ArrayData) -> usize {
        let own: usize = d
            .buffers()
            .iter()
            .chain(d.nulls().map(|n| n.buffer()))
            .filter(|b| self.0.insert(b.data_ptr().as_ptr() as usize))
            .map(|b| b.capacity())
            .sum();
        own + d.child_data().iter().map(|c| self.array(c)).sum::<usize>()
    }
}

impl State {
    fn class(&mut self, c: &MemoryConsumer) -> &mut Class {
        if c.can_spill() {
            &mut self.spill
        } else if merges(c) {
            &mut self.merge
        } else {
            &mut self.other
        }
    }

    fn used(&self) -> usize {
        self.spill.used + self.merge.used + self.other.used
    }
}

/// What a sort sets aside for its merge before it starts. DataFusion's fixed 10 MB for each core is
/// more than a small budget has.
pub(crate) fn merge_reserve(limit: usize, partitions: usize) -> usize {
    (limit / 8 / partitions.max(1)).min(10 * 1024 * 1024)
}

impl QueryPool {
    pub(crate) fn new(limit: usize, reserve: usize) -> Self {
        Self {
            limit,
            reserve,
            state: Default::default(),
        }
    }

    /// Whether a sort had less memory than it asked for.
    pub(crate) fn sort_refused(&self) -> bool {
        self.state().sort_refused
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl MemoryPool for QueryPool {
    fn name(&self) -> &str {
        "query"
    }

    fn register(&self, c: &MemoryConsumer) {
        let mut s = self.state();
        s.class(c).consumers += 1;
    }

    fn unregister(&self, c: &MemoryConsumer) {
        self.state().class(c).consumers -= 1;
    }

    fn grow(&self, r: &MemoryReservation, additional: usize) {
        self.state().class(r.consumer()).used += additional;
    }

    fn shrink(&self, r: &MemoryReservation, by: usize) {
        self.state().class(r.consumer()).used -= by;
    }

    fn try_grow(&self, r: &MemoryReservation, additional: usize) -> Result<()> {
        let mut s = self.state();
        let c = r.consumer();
        let mut left = self.limit.saturating_sub(s.used());
        let share = if c.can_spill() {
            Some(self.limit.saturating_sub(s.other.used + s.merge.used) / s.spill.consumers.max(1))
        } else if merges(c) {
            Some((self.limit / 2 / s.merge.consumers.max(1)).max(self.reserve))
        } else {
            None
        };
        if let Some(share) = share {
            left = left.min(share.saturating_sub(r.size()));
        }
        if additional > left {
            s.sort_refused |= sorts(c);
            return Err(DataFusionError::ResourcesExhausted(format!(
                "{} holds {} and asked for {} more; {} left for it of {}",
                c.name(),
                human_readable_size(r.size()),
                human_readable_size(additional),
                human_readable_size(left),
                human_readable_size(self.limit),
            )));
        }
        s.class(c).used += additional;
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.state().used()
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit)
    }
}

impl fmt::Display for QueryPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "query({})", human_readable_size(self.limit))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array, StringArray};

    use super::*;

    #[test]
    fn many_sorts_get_what_each_sets_aside() {
        let limit = 512 << 20;
        let reserve = merge_reserve(limit, 14);
        let pool: Arc<dyn MemoryPool> = Arc::new(QueryPool::new(limit, reserve));
        // Five window orders on 14 cores.
        let merges: Vec<_> = (0..5 * 14)
            .map(|i| MemoryConsumer::new(format!("ExternalSorterMerge[{i}]")).register(&pool))
            .collect();
        for m in &merges {
            m.try_grow(reserve).unwrap();
        }
    }

    #[test]
    fn only_a_refused_sort_is_worth_another_run() {
        let pool = Arc::new(QueryPool::new(1000, 10));
        let dynamic: Arc<dyn MemoryPool> = pool.clone();
        let sort = MemoryConsumer::new("ExternalSorter[0]")
            .with_can_spill(true)
            .register(&dynamic);
        sort.try_grow(100).unwrap();
        let result = MemoryConsumer::new("result").register(&dynamic);
        assert!(out_of_memory(&result.try_grow(5000).unwrap_err()));
        assert!(!pool.sort_refused());
        sort.try_grow(5000).unwrap_err();
        assert!(pool.sort_refused());
        let disk = "The used disk space during the spilling process has exceeded the limit";
        assert!(!out_of_memory(&DataFusionError::ResourcesExhausted(
            disk.into()
        )));
    }

    #[test]
    fn slices_of_one_batch_count_once() {
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("a", Arc::new(Int64Array::from_iter_values(0..100_000))),
            (
                "b",
                Arc::new(StringArray::from_iter_values(
                    (0..100_000).map(|i| i.to_string()),
                )),
            ),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let mut held = Held::default();
        let sum: usize = (0..10)
            .map(|i| held.add(&batch.slice(i * 10_000, 10_000)))
            .sum();
        let whole = batch.get_array_memory_size();
        assert!(sum > whole / 2 && sum <= whole, "{sum} of {whole}");
    }
}
