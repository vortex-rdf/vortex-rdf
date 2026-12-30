use super::super::fixtures::{windowed_handle, windowed_native};
use super::*;
use crate::store::array::StrColReader;
use crate::store::layouts::dictionary::TermDictionary;
use crate::store::schema::TermCode;
use std::sync::atomic::Ordering;
use vortex_array::arrays::VarBinViewArray;

/// Windows that are each sorted but out of term order across the child
/// are an invalid dictionary: the open fails with a `Deserialization`
/// error, whether it reads the bounds the store holds beside the child or
/// the windows' own.
#[tokio::test]
async fn windows_out_of_term_order_fail_the_open() {
    let terms: Vec<String> = (0..600)
        .map(|i| format!("<http://example.org/term/{i:04}>"))
        .collect();
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let d = TermDictionary::compress_windowed(plain, 100).unwrap();
    for stored_bounds in [true, false] {
        // The second and third windows swapped, as no build writes them.
        let order = [0, 2, 1, 3, 4, 5];
        let bytes = crate::tests::write_dict_only_store_reordered(&d, &order, stored_bounds).await;
        let native = crate::tests::open_native_bytes(bytes);

        let error = FileBackedDict::open(&native)
            .await
            .err()
            .expect("windows out of term order must not open");

        assert!(
            matches!(&error, VortexRdfError::Deserialization(message) if message.contains("term order")),
            "stored bounds {stored_bounds}: {error}"
        );
    }
}

/// A written child opens by the bounds the store holds beside it: the open
/// reads them, in one read, and no window.
#[tokio::test]
async fn an_open_reads_the_stored_bounds_and_no_window() {
    let (native, _, terms) = windowed_native(600, 100).await;

    let (fbd, reads) = FileBackedDict::open_counting_reads(&native).await.unwrap();

    let fbd = fbd.expect("the written dictionary child must be window-searchable");
    assert_eq!(reads.load(Ordering::Relaxed), 1, "the bounds component");
    assert_eq!(fbd.debug_window_count(), 6);
    for (w, window) in fbd.0.windows.iter().enumerate() {
        assert_eq!((window.start, window.rows), (w * 100, 100), "window {w}");
        let (first, last) = (
            std::str::from_utf8(&window.first),
            std::str::from_utf8(&window.last),
        );
        assert_eq!(first.unwrap(), terms[w * 100], "window {w}'s first");
        assert_eq!(last.unwrap(), terms[w * 100 + 99], "window {w}'s last");
    }
    // Nothing of the open is cached, and no window was asked for.
    assert!(fbd.debug_cached_windows().is_empty());
    assert_eq!(fbd.debug_windows_requested(), 0);
}

/// Bounds the store holds for another number of windows, in other columns,
/// or under a version this reader does not know, are not this child's: the
/// open passes them over unread and reads each window's own, and every term
/// still finds its code.
#[tokio::test]
async fn stored_bounds_that_are_not_the_childs_are_passed_over() {
    use crate::store::layouts::dictionary::bounds;

    let terms: Vec<String> = (0..600)
        .map(|i| format!("<http://example.org/term/{i:04}>"))
        .collect();
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let d = TermDictionary::compress_windowed(plain, 100).unwrap();
    let rows = |windows: usize| {
        (0..windows).map(|w| (terms[w * 100].as_str(), terms[w * 100 + 99].as_str()))
    };
    let newer = {
        let mut write = d.to_bounds_write().unwrap();
        write.descriptor.version += 1;
        write
    };
    let other_columns = {
        let firsts = VarBinViewArray::from_iter_str(rows(6).map(|(first, _)| first));
        crate::tests::utf8_component(d.to_bounds_write().unwrap().descriptor, "first", firsts)
    };
    let cases = [
        ("a window short", bounds::to_write(rows(5)).unwrap()),
        ("no rows", bounds::to_write(rows(0)).unwrap()),
        ("a newer version", newer),
        ("other columns", other_columns),
    ];
    for (case, stored) in cases {
        let bytes = crate::tests::write_dict_only_store_with_bounds(&d, stored).await;
        let native = crate::tests::open_native_bytes(bytes);

        let (fbd, reads) = FileBackedDict::open_counting_reads(&native).await.unwrap();

        let fbd = fbd.expect("the written dictionary child must be window-searchable");
        assert_eq!(reads.load(Ordering::Relaxed), 6, "{case}: each window");
        for (w, window) in fbd.0.windows.iter().enumerate() {
            let first = std::str::from_utf8(&window.first).unwrap();
            let last = std::str::from_utf8(&window.last).unwrap();
            assert_eq!((first, last), rows(6).nth(w).unwrap(), "{case}: window {w}");
        }
        for (i, term) in terms.iter().enumerate().step_by(37) {
            assert_eq!(
                fbd.encode_exact(term).await.unwrap(),
                Some(i as TermCode),
                "{case}: {term}"
            );
        }
    }
}

/// The compression windows survive as the child's leaves — one per window,
/// none merged or re-cut — and every term resolves both ways.
#[tokio::test]
async fn windowed_dict_child_chunk_leaves() {
    let (fbd, terms) = windowed_handle(600, 100).await;
    assert_eq!(fbd.debug_window_count(), 6);
    assert_eq!(fbd.len(), 600);
    for (i, term) in terms.iter().enumerate() {
        assert_eq!(
            fbd.encode_exact(term).await.unwrap(),
            Some(i as TermCode),
            "{term}"
        );
    }
    let codes: Vec<TermCode> = (0..600).collect();
    let decoded = fbd.decode_many(&codes).await.unwrap();
    assert!(
        decoded
            .iter()
            .zip(&terms)
            .all(|(got, want)| &**got == want.as_str())
    );
    assert_eq!(fbd.encode_exact("<http://zzz>").await.unwrap(), None);
}

/// Terms far past any string-bound truncation length still resolve through
/// the window bounds: each window's first and last term are held whole, so
/// every term — a window's first and last included — finds its own code,
/// and those edge terms are answered from the bounds alone.
#[tokio::test]
async fn window_bounds_of_long_terms_are_exact() {
    // 326-byte terms sharing a 321-byte prefix: they differ only in the
    // last five bytes.
    let terms: Vec<String> = (0..400)
        .map(|i| format!("<http://example.org/{}/{i:04}>", "x".repeat(300)))
        .collect();
    assert!(terms.iter().all(|term| term.len() > 256));
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let d = TermDictionary::compress_windowed(plain, 100).unwrap();
    let native = crate::tests::open_native_bytes(crate::tests::write_dict_only_store(&d).await);

    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    assert_eq!(fbd.debug_window_count(), 4);
    for (w, window) in fbd.0.windows.iter().enumerate() {
        let (first, last) = (
            std::str::from_utf8(&window.first),
            std::str::from_utf8(&window.last),
        );
        assert_eq!(first.unwrap(), terms[w * 100], "window {w}'s first");
        assert_eq!(last.unwrap(), terms[w * 100 + 99], "window {w}'s last");
    }
    // Eight edge terms (a window's first and last) read no leaf.
    for i in (0..4).flat_map(|w| [w * 100, w * 100 + 99]) {
        assert_eq!(
            fbd.encode_exact(&terms[i]).await.unwrap(),
            Some(i as TermCode)
        );
    }
    assert_eq!(fbd.debug_windows_rebuilt(), 0);
    // Every term finds its own code; each window is rebuilt once.
    for (i, term) in terms.iter().enumerate() {
        assert_eq!(
            fbd.encode_exact(term).await.unwrap(),
            Some(i as TermCode),
            "{i}"
        );
    }
    assert_eq!(fbd.debug_windows_rebuilt(), 4);
    // A near miss — the last byte changed — is absent, not a neighbour.
    let near = format!("{}?", &terms[150][..terms[150].len() - 1]);
    assert_eq!(fbd.encode_exact(&near).await.unwrap(), None);
    assert_eq!(fbd.lower_bound(&near).await.unwrap(), 151);
}

/// A child with no bounds component beside it, of many windows, opens
/// mapped with every window's bounds read from its own leaf, a read a
/// window, and answers like the plain column in both directions.
#[tokio::test]
async fn a_child_without_stored_bounds_reads_every_bound_from_its_leaves() {
    let terms: Vec<String> = (0..600)
        .map(|i| format!("<http://example.org/term/{i:04}>"))
        .collect();
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let d = TermDictionary::compress_windowed(plain.clone(), 100).unwrap();
    let bytes = crate::tests::write_dict_only_store_without_bounds(&d).await;
    let (_dir, path) = crate::tests::temp_store_file(&bytes);
    let native = crate::tests::open_mapped(&path).await;
    let (_, components) = crate::io::container::store_metadata_of_bytes(&bytes);
    let names: Vec<&str> = components.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, [DICT_COMPONENT_NAME]);

    let (fbd, reads) = FileBackedDict::open_counting_reads(&native).await.unwrap();

    let fbd = fbd.expect("a chunked child is window-searchable");
    assert_eq!(reads.load(Ordering::Relaxed), 6, "each window");
    assert_eq!(fbd.debug_window_count(), 6);
    assert_eq!(fbd.len(), 600);
    // Reading the bounds from the leaves asks for no cached window.
    assert!(fbd.debug_cached_windows().is_empty());
    assert_eq!(fbd.debug_cached_bytes(), 0);
    assert_eq!(fbd.debug_windows_requested(), 0);
    // Every window's bounds are its first and last term, read from the leaf.
    for (w, window) in fbd.0.windows.iter().enumerate() {
        assert_eq!((window.start, window.rows), (w * 100, 100), "window {w}");
        let (first, last) = (
            std::str::from_utf8(&window.first),
            std::str::from_utf8(&window.last),
        );
        assert_eq!(first.unwrap(), terms[w * 100], "window {w}'s first");
        assert_eq!(last.unwrap(), terms[w * 100 + 99], "window {w}'s last");
    }

    // Encode and decode parity with the plain column, term by term.
    let column = StrColReader::new(&plain);
    // The edge terms are answered from the bounds read at open.
    for code in (0..6).flat_map(|w| [w * 100, w * 100 + 99]) {
        let term = column.str_at(code);
        assert_eq!(
            fbd.encode_exact(term).await.unwrap(),
            Some(code as TermCode)
        );
    }
    assert_eq!(fbd.debug_windows_rebuilt(), 0);
    for code in 0..600 {
        let term = column.str_at(code);
        assert_eq!(
            fbd.encode_exact(term).await.unwrap(),
            Some(code as TermCode),
            "{term}"
        );
    }
    // Each window is rebuilt once.
    assert_eq!(fbd.debug_windows_rebuilt(), 6);
    let codes: Vec<TermCode> = (0..600).collect();
    let decoded = fbd.decode_many(&codes).await.unwrap();
    for (code, term) in decoded.iter().enumerate() {
        assert_eq!(&**term, column.str_at(code), "code {code}");
    }
    assert_eq!(fbd.encode_exact("<http://zzz>").await.unwrap(), None);
    assert_eq!(
        fbd.encode_exact("<http://example.org/term/0100>~")
            .await
            .unwrap(),
        None
    );
}
