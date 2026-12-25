//! The zone maps of a store file's columns ([`ZoneMaps`]): one per table
//! ([`StoreTable`]) and `(s, p, o, g)` code slot, and one per other column
//! of the quad table (a string layout's terms, the typed object's kind),
//! each read on first use and kept with the file. Located runs check their
//! rows against the code maps, as a reference index's run checks its graph
//! against its child's; a keep's pass tests only the rows of the zones its
//! column's map leaves undecided (the quad table's, or a served view's
//! index child's); and a filter of equalities takes the quad table's zones
//! where every row holds every value from them ([`ZoneMaps::quad_check`]).

use std::sync::Arc;

use vortex_array::dtype::FieldName;
use vortex_array::scalar::Scalar;
use vortex_layout::LayoutRef;
use vortex_layout::segments::SegmentSource;

use crate::error::Result;
use crate::observe::observe;
use crate::store::array::unsigned_value;
use crate::store::indexes::StoreTable;
use crate::store::schema::primary_slot;
use crate::zone_stats::quad_zones::read_column_map;
use crate::zone_stats::zone_map::ColumnZones;
use crate::zone_stats::zone_set::{ColumnMap, ZoneCheck};

/// Every table, in the order [`ZoneMaps`] keeps them: [`StoreTable`]'s own,
/// which [`ZoneMaps::get`] indexes by.
pub(crate) const TABLES: [StoreTable; 5] = [
    StoreTable::Quads,
    StoreTable::Posg,
    StoreTable::Ospg,
    StoreTable::RefP,
    StoreTable::RefO,
];

/// The layouts of every table's `(s, p, o, g)` code columns, in [`TABLES`]
/// order; `None` for a column a table lacks (a reference child holds `g`
/// alone).
pub(crate) type TableColumns = [[Option<LayoutRef>; 4]; 5];

/// The zone maps of a store file's code columns, per table ([`StoreTable`])
/// and `(s, p, o, g)` slot, each read from its zone table on first use
/// ([`ColumnZones::read`]): `None` for a column the table lacks or one
/// without exact zone bounds. Beside them, the maps of the quad table's
/// other columns, by name ([`read_column_map`]). A shared handle, as split
/// tasks hold it past a borrow of the file. A map is read once however many
/// readers ask for it at once, and a read that fails is not kept, for the
/// next reader to retry. Each code map holds two `u64` per zone, and a graph
/// column's recorded values; a string column's, two bounds of at most 64
/// bytes and a null count per zone.
#[derive(Clone)]
pub(crate) struct ZoneMaps(Arc<ZoneMapsInner>);

/// What a [`ZoneMaps`] handle shares.
struct ZoneMapsInner {
    cells: [[tokio::sync::OnceCell<Option<Arc<ColumnZones>>>; 4]; 5],
    columns: TableColumns,
    /// The quad table's other columns, by name, and their maps' cells, one
    /// per column.
    quad_columns: Vec<(FieldName, LayoutRef)>,
    quad_cells: Box<[tokio::sync::OnceCell<Option<ColumnMap>>]>,
    source: Arc<dyn SegmentSource>,
}

impl ZoneMaps {
    /// The maps of `columns` (every table's code columns) and of
    /// `quad_columns` (the quad table's other columns, by name), read
    /// through `source` on first use.
    pub(crate) fn new(
        columns: TableColumns,
        quad_columns: Vec<(FieldName, LayoutRef)>,
        source: Arc<dyn SegmentSource>,
    ) -> Self {
        let quad_cells = quad_columns.iter().map(|_| Default::default()).collect();
        Self(Arc::new(ZoneMapsInner {
            cells: Default::default(),
            columns,
            quad_columns,
            quad_cells,
            source,
        }))
    }

    /// The check of `column = value` over the quad table, named by `bit`:
    /// against the map of one of its other columns, read on first use, or
    /// else a code column's ([`get`](Self::get)). `None` for a column without
    /// a map, or a value of the other kind than its map's.
    pub(crate) async fn quad_check(
        &self,
        bit: u32,
        column: &str,
        value: &Scalar,
    ) -> Result<Option<ZoneCheck>> {
        let inner = &*self.0;
        let other = inner
            .quad_columns
            .iter()
            .position(|(name, _)| name.as_ref() == column);
        if let Some(at) = other {
            let map = inner.quad_cells[at]
                .get_or_try_init(|| async {
                    observe!(ZoneMapRead);
                    read_column_map(&inner.quad_columns[at].1, &inner.source).await
                })
                .await?;
            return Ok(map.as_ref().and_then(|map| map.eq_check(bit, value)));
        }
        let (Some(slot), Some(code)) = (primary_slot(column), unsigned_value(value)) else {
            return Ok(None);
        };
        let zones = self.get(StoreTable::Quads, slot).await?;
        Ok(zones.map(|zones| ZoneCheck::eq(bit, code, zones)))
    }

    /// The zone map of `table`'s column at `slot`, read on first use.
    pub(crate) async fn get(
        &self,
        table: StoreTable,
        slot: usize,
    ) -> Result<Option<Arc<ColumnZones>>> {
        let inner = &*self.0;
        let at = table as usize;
        inner.cells[at][slot]
            .get_or_try_init(|| async {
                observe!(ZoneMapRead);
                Ok(match &inner.columns[at][slot] {
                    Some(column) => ColumnZones::read(column, &inner.source)
                        .await?
                        .map(Arc::new),
                    None => None,
                })
            })
            .await
            .cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::IndexType;
    use crate::observe::{Event, Recorder};
    use vortex_layout::segments::{SegmentFuture, SegmentId};

    /// A segment source over another whose every read is pending on its
    /// first poll (and wakes its task), then completes as the inner read:
    /// readers joined on one task interleave at each read.
    struct WaitingSource(Arc<dyn SegmentSource>);

    impl SegmentSource for WaitingSource {
        fn request(&self, id: SegmentId) -> SegmentFuture {
            use futures::FutureExt as _;

            let read = self.0.request(id);
            let mut waited = false;
            let wait = futures::future::poll_fn(move |cx| {
                if waited {
                    std::task::Poll::Ready(())
                } else {
                    waited = true;
                    cx.waker().wake_by_ref();
                    std::task::Poll::Pending
                }
            });
            async move {
                wait.await;
                read.await
            }
            .boxed()
        }
    }

    /// A segment source over another whose first read fails, every later one
    /// the inner source's.
    struct FailingOnce {
        inner: Arc<dyn SegmentSource>,
        failed: std::sync::atomic::AtomicBool,
    }

    impl SegmentSource for FailingOnce {
        fn request(&self, id: SegmentId) -> SegmentFuture {
            use futures::FutureExt as _;

            if !self.failed.swap(true, std::sync::atomic::Ordering::Relaxed) {
                let failed = Err(vortex_error::vortex_err!("a failing segment read"));
                return futures::future::ready(failed).boxed();
            }
            self.inner.request(id)
        }
    }

    /// A zone map is read once however many readers ask for it at once: two
    /// readers of `index:ref-p`'s `g` map, joined on one task over a source
    /// whose every read waits, get the one map, read once.
    #[tokio::test]
    async fn joined_readers_read_a_zone_map_once() {
        let (_dir, native) =
            crate::tests::mapped_file(50, vec![IndexType::SecondaryByReference]).await;
        let source = Arc::new(WaitingSource(native.segment_source()));
        let maps = ZoneMaps::new(native.zone_map_layouts(), Vec::new(), source);
        let rec = Recorder::start();
        let (first, second) =
            futures::join!(maps.get(StoreTable::RefP, 3), maps.get(StoreTable::RefP, 3));
        let first = first.unwrap().expect("index:ref-p's g map");
        let second = second.unwrap().expect("index:ref-p's g map");
        assert!(Arc::ptr_eq(&first, &second), "the one map");
        assert_eq!(rec.count(&Event::ZoneMapRead), 1, "read once");
    }

    /// A zone map whose read fails is not kept: the next reader reads it
    /// again and gets it.
    #[tokio::test]
    async fn a_failed_zone_map_read_is_read_again() {
        let (_dir, native) =
            crate::tests::mapped_file(50, vec![IndexType::SecondaryByReference]).await;
        let source = Arc::new(FailingOnce {
            inner: native.segment_source(),
            failed: std::sync::atomic::AtomicBool::new(false),
        });
        let maps = ZoneMaps::new(native.zone_map_layouts(), Vec::new(), source);
        let rec = Recorder::start();
        assert!(
            maps.get(StoreTable::RefP, 3).await.is_err(),
            "the failing read"
        );
        assert!(
            maps.get(StoreTable::RefP, 3).await.unwrap().is_some(),
            "read again"
        );
        assert_eq!(rec.count(&Event::ZoneMapRead), 2, "two reads");
    }
}
