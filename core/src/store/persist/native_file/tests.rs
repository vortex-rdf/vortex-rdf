use super::*;
use crate::store::persist::memo::BIND_MEMO_MAX;
use vortex_expr::{eq, get_item, lit, root};
/// Chunk-probe handles are memoized, one per quad column and one per
/// (index component, column): every call hands out the same handle, so
/// the leaves it fetched stay probed between calls, and a column that
/// declines stays declined. Bounded by the file's layout (one handle per
/// column, and per fetched leaf a probe over mapped bytes), not by the
/// workload.
#[tokio::test]
async fn column_chunks_are_memoized_per_column() {
    use crate::IndexType;

    let (_dir, native) = crate::tests::mapped_file(50, vec![IndexType::SecondaryByReference]).await;

    // One handle per quad column and per (component, column).
    let a = native
        .column_chunks("s")
        .expect("the subject column resolves");
    let b = native
        .column_chunks("s")
        .expect("the subject column resolves");
    let c = native
        .component_column_chunks("index:ref-p", "val")
        .expect("the reference index's value column resolves");
    let d = native
        .component_column_chunks("index:ref-p", "val")
        .expect("the reference index's value column resolves");
    let (quad_shared, component_shared) = (Arc::ptr_eq(&a, &b), Arc::ptr_eq(&c, &d));
    assert!(
        quad_shared && component_shared,
        "one handle per call site: quad column shared {quad_shared}, \
             component column shared {component_shared}"
    );

    // Distinct keys get distinct handles: another quad column, another
    // column of the component, another component's same-named column.
    let p = native
        .column_chunks("p")
        .expect("the predicate column resolves");
    let rid = native
        .component_column_chunks("index:ref-p", "rid")
        .expect("the reference index's row-id column resolves");
    let other = native
        .component_column_chunks("index:ref-o", "val")
        .expect("the other reference child's value column resolves");
    for (x, y) in [(&a, &p), (&c, &rid), (&c, &other), (&a, &c)] {
        assert!(!Arc::ptr_eq(x, y));
    }

    // The leaf a handle fetched stays probed with it: the next call
    // hands out the handle that already holds it.
    let source = native.segment_source();
    assert!(
        a.value_at(0, &source, native.session())
            .await
            .unwrap()
            .is_some()
    );
    let again = native
        .column_chunks("s")
        .expect("the subject column resolves");
    assert_eq!(again.fetched_chunks(), 1);

    // A decline is memoized as well, for both kinds of key.
    assert!(native.column_chunks("no-such-column").is_none());
    assert!(
        native
            .component_column_chunks("no-such-component", "val")
            .is_none()
    );
    assert!(matches!(
        native
            .quad_chunks
            .handles()
            .get(&())
            .and_then(|columns| columns.get("no-such-column")),
        Some(None)
    ));
    assert!(matches!(
        native
            .component_chunks
            .handles()
            .get("no-such-component")
            .and_then(|columns| columns.get("val")),
        Some(None)
    ));
}

/// A handle is built with the memo's lock released, and a hit builds
/// nothing.
#[tokio::test]
async fn chunk_handles_are_built_outside_the_lock() {
    let (_dir, native) = crate::tests::mapped_file(50, vec![]).await;

    let built = native.quad_chunks.get_or_build(&(), "probe", || {
        assert!(
            native.quad_chunks.0.try_lock().is_ok(),
            "the handle was built under the memo's lock"
        );
        None
    });
    assert!(built.is_none());
    let hit = native
        .quad_chunks
        .get_or_build(&(), "probe", || panic!("a hit does not rebuild"));
    assert!(hit.is_none());

    native.component_chunks.get_or_build("index:x", "val", || {
        assert!(
            native.component_chunks.0.try_lock().is_ok(),
            "the component handle was built under the memo's lock"
        );
        None
    });
    native
        .component_chunks
        .get_or_build("index:x", "val", || panic!("a hit does not rebuild"));
}

/// A panic while a memo's lock is held leaves the memo usable: its
/// entries are whole, so the next lookup takes the poisoned lock over,
/// and a column it remembers is not built again. The code columns'
/// handles, in their own slots, take no lock at all.
#[tokio::test]
async fn a_poisoned_chunk_handle_lock_is_recovered() {
    let (_dir, native) = crate::tests::mapped_file(50, vec![]).await;
    let native = Arc::new(native);
    let before = native
        .column_chunks("s")
        .expect("the subject column resolves");
    // A column outside the code columns' slots: the memo remembers its
    // decline.
    assert!(native.column_chunks("no-such-column").is_none());

    let poisoner = Arc::clone(&native);
    let result = std::thread::spawn(move || {
        let _quads = poisoner.quad_chunks.0.lock().unwrap();
        let _components = poisoner.component_chunks.0.lock().unwrap();
        panic!("poison the memos");
    })
    .join();
    assert!(result.is_err());
    assert!(native.quad_chunks.0.is_poisoned() && native.component_chunks.0.is_poisoned());

    assert!(
        native
            .quad_chunks
            .get_or_build(&(), "no-such-column", || panic!("a hit does not rebuild"))
            .is_none()
    );
    assert!(native.column_chunks("no-such-column").is_none());
    let after = native
        .column_chunks("s")
        .expect("the subject column still resolves");
    assert!(Arc::ptr_eq(&before, &after));
    assert!(native.column_chunks("p").is_some());
    assert!(native.component_column_chunks("nothing", "val").is_none());
}

/// The bound tree memo clearing retires the reader tree: up to the cap the
/// same readers come back; the bind that clears the memo makes the next
/// root and component readers new ones. A reader a view still holds keeps
/// working, and keeps its caches alive until it is dropped.
#[tokio::test]
async fn the_reader_tree_is_retired_when_the_bind_memo_clears() {
    use crate::IndexType;

    let (_dir, native) = crate::tests::mapped_file(50, vec![IndexType::SecondaryByReference]).await;
    let dtype = native.dtype().clone();
    let bind = |i: u64| {
        native
            .bound_exprs()
            .bind("quads", &eq(get_item("o", root()), lit(i)), &dtype)
            .unwrap()
    };
    let component = || native.component_reader("index:ref-p").unwrap().unwrap();

    let root_reader = native.layout_reader().unwrap();
    let root_weak = Arc::downgrade(&root_reader);
    let index_reader = component();
    let index_weak = Arc::downgrade(&index_reader);

    for i in 0..BIND_MEMO_MAX as u64 {
        bind(i);
    }
    assert_eq!(native.debug_bound_exprs(), BIND_MEMO_MAX);
    assert!(Arc::ptr_eq(&root_reader, &native.layout_reader().unwrap()));
    assert!(Arc::ptr_eq(&index_reader, &component()));
    assert_eq!(native.debug_reader_generation(), 0);

    bind(BIND_MEMO_MAX as u64);
    assert_eq!(native.debug_bound_exprs(), 1);
    let next_root = native.layout_reader().unwrap();
    assert!(!Arc::ptr_eq(&root_reader, &next_root));
    assert!(!Arc::ptr_eq(&index_reader, &component()));
    assert!(Arc::ptr_eq(&next_root, &native.layout_reader().unwrap()));
    assert_eq!(native.debug_reader_generation(), 1);

    assert!(root_weak.upgrade().is_some() && index_weak.upgrade().is_some());
    assert_eq!(root_reader.row_count(), next_root.row_count());
    drop((root_reader, index_reader));
    assert!(
        root_weak.upgrade().is_none(),
        "the old root reader lives on"
    );
    assert!(
        index_weak.upgrade().is_none(),
        "the old component reader lives on"
    );
}
