use super::super::tests::WIDE;
use super::*;

/// The nested-loop oracle every join strategy must reproduce.
fn nested_loop(left: &[TermCode], right: &[TermCode]) -> (Vec<u64>, Vec<u64>) {
    let mut l = Vec::new();
    let mut r = Vec::new();
    for (i, a) in left.iter().enumerate() {
        for (j, b) in right.iter().enumerate() {
            if a == b {
                l.push(i as u64);
                r.push(j as u64);
            }
        }
    }
    (l, r)
}

/// A join's pair columns, `(left_idx, right_idx)`.
type Pairs = (Vec<u64>, Vec<u64>);

/// `left` joined against each right index `right` can take: the hashed
/// one, which any column can, and the dense one when `right`'s span fits
/// a table. [`CodeGroups::build`] picks one of them; both must agree with
/// the nested loop.
fn index_joins(left: &[TermCode], right: &[TermCode]) -> Vec<(&'static str, Pairs)> {
    let mut joins = vec![(
        "hashed",
        RightIndex::hashed(right).join(left, None).unwrap(),
    )];
    if let Some(span) = Span::of(right) {
        joins.push((
            "dense",
            RightIndex::dense(right, span).join(left, None).unwrap(),
        ));
    }
    joins
}

/// Column pairs that exercise every join strategy: the hashed and the
/// dense right index, the merge path, sparse and wide codes, a dense span
/// probed outside it and in its gaps, and an empty side.
fn join_cases() -> Vec<(Vec<TermCode>, Vec<TermCode>)> {
    vec![
        (vec![1, 2, 2, 3, 7], vec![2, 2, 7, 1, 9]), // hashed, dense
        (vec![1, 2, 2, 3, 7], vec![1, 2, 2, 2, 7, 7]), // merge path (both ascending)
        (
            vec![3, 1, TermCode::MAX],
            vec![TermCode::MAX, 1, TermCode::MAX],
        ), // sparse right
        (vec![7, WIDE, 7], vec![WIDE, 7, WIDE]),    // wide codes, hashed
        (vec![7, WIDE], vec![7, 7, WIDE]),          // wide codes, merged
        // A dense span starting past 0, probed below it, inside it, in
        // its gaps (11, 13, 14) and above it.
        (
            vec![0, 9, 10, 11, 12, 13, 14, 15, 16, WIDE, TermCode::MAX, 10],
            vec![12, 10, 15, 10],
        ),
        // One wide code: dense, with a one-slot span. The narrow code it
        // would truncate to (7) and its neighbours miss.
        (vec![7, WIDE, WIDE - 1, WIDE + 1, 0, WIDE], vec![WIDE]),
        // Wide codes close together: dense over their span.
        (
            vec![WIDE + 2, 7, WIDE, WIDE + 9, 2],
            vec![WIDE + 2, WIDE, WIDE + 9, WIDE + 2],
        ),
        (vec![], vec![1]),
        (vec![1, 1, 1], vec![1, 1]),
        (vec![4, 5], vec![6]),
    ]
}

#[test]
fn join_matches_the_nested_loop_in_every_strategy() {
    for (l, r) in join_cases() {
        let (li, ri) = equi_join_indices(&l, &r, None).unwrap();
        let (ol, or) = nested_loop(&l, &r);
        assert_eq!(
            li.as_slice(),
            ol.as_slice(),
            "left indices for {l:?} ⋈ {r:?}"
        );
        assert_eq!(
            ri.as_slice(),
            or.as_slice(),
            "right indices for {l:?} ⋈ {r:?}"
        );
        for (kind, (jl, jr)) in index_joins(&l, &r) {
            assert_eq!(jl, ol, "{kind} left indices for {l:?} ⋈ {r:?}");
            assert_eq!(jr, or, "{kind} right indices for {l:?} ⋈ {r:?}");
        }
    }
}

/// Column pairs that exercise the sizing of both join paths: empty
/// inputs, all-equal codes, disjoint codes, and repeats on one or both
/// sides, ascending and not.
fn sizing_cases() -> Vec<(Vec<TermCode>, Vec<TermCode>)> {
    vec![
        (vec![], vec![]),
        (vec![], vec![1, 2]),
        (vec![1, 2], vec![]),
        (vec![5; 7], vec![5; 3]),
        (vec![1, 2, 3], vec![4, 5, 6]),
        (vec![4, 5, 6], vec![1, 2, 3]),
        (vec![9, 8, 7], vec![1, 2, 3]),
        (vec![1, 1, 2, 2, 2, 9], vec![1, 2, 2, 3, 9, 9]),
        (vec![9, 2, 2, 1, 2, 9, 1], vec![2, 9, 1, 2, 9, 9]),
        (vec![WIDE, 7, WIDE], vec![7, WIDE, WIDE]),
        (vec![7, 7, WIDE], vec![7, WIDE, WIDE, WIDE]),
        (vec![9, 12, 0, 12, 16], vec![12, 10, 12]),
        (vec![WIDE, 7, WIDE], vec![WIDE]),
    ]
}

/// The counting pass of each path, and [`join_count`], equal the number
/// of pairs the join produces.
#[test]
fn join_counts_equal_the_produced_lengths() {
    for (l, r) in sizing_cases() {
        let produced = nested_loop(&l, &r).0.len();
        assert_eq!(join_count(&l, &r), produced, "join_count for {l:?} ⋈ {r:?}");
        assert_eq!(
            RightIndex::hashed(&r).match_count(&l),
            produced,
            "hashed count for {l:?} ⋈ {r:?}"
        );
        if let Some(span) = Span::of(&r) {
            assert_eq!(
                RightIndex::dense(&r, span).match_count(&l),
                produced,
                "dense count for {l:?} ⋈ {r:?}"
            );
        }
        if l.is_sorted() && r.is_sorted() {
            assert_eq!(
                merge_join_len(&l, &r),
                produced,
                "merge count for {l:?} ⋈ {r:?}"
            );
        }
    }
}

/// A cap admits a join of at most its pairs, whole, and refuses one past
/// it with the count; an empty join passes a cap of zero. The build side
/// applies the same cap.
#[test]
fn join_cap_refuses_only_past_the_count() {
    for (l, r) in sizing_cases() {
        let produced = nested_loop(&l, &r).0.len();
        let uncapped = equi_join_indices(&l, &r, None).unwrap();
        let groups = CodeGroups::build(&r);
        assert_eq!(
            equi_join_indices(&l, &r, Some(produced)),
            Ok(uncapped.clone()),
            "a cap at the count admits {l:?} ⋈ {r:?}"
        );
        assert_eq!(
            equi_join_indices(&l, &r, Some(produced + 1)),
            Ok(uncapped.clone()),
            "a cap above the count admits {l:?} ⋈ {r:?}"
        );
        assert_eq!(
            groups.join(&l, Some(produced)),
            Ok(uncapped),
            "the build side's cap at the count admits {l:?} ⋈ {r:?}"
        );
        if produced > 0 {
            assert_eq!(
                equi_join_indices(&l, &r, Some(produced.saturating_sub(1))),
                Err(produced),
                "a cap below the count refuses {l:?} ⋈ {r:?}"
            );
            assert_eq!(
                groups.join(&l, Some(produced.saturating_sub(1))),
                Err(produced),
                "the build side's cap below the count refuses {l:?} ⋈ {r:?}"
            );
        }
    }
    let empty = (Buffer::empty(), Buffer::empty());
    assert_eq!(
        equi_join_indices(&[], &[1], Some(0)),
        Ok(empty.clone()),
        "an empty left side under a cap of zero"
    );
    assert_eq!(
        CodeGroups::build(&[1]).join(&[], Some(0)),
        Ok(empty),
        "an empty left side against the build side under a cap of zero"
    );
}

/// A left column joined against a right column's [`CodeGroups`] slice by
/// slice, each slice's left indices offset by its start, is the one-shot
/// join, for every strategy that join picks and every slice width; each
/// slice's count is its pairs, and the groups hold every right row.
#[test]
fn groups_join_slices_concatenate_to_the_one_shot_result() {
    for (l, r) in join_cases() {
        let groups = CodeGroups::build(&r);
        assert_eq!(groups.len(), r.len(), "right rows of {r:?}");
        assert_eq!(groups.is_empty(), r.is_empty(), "right rows of {r:?}");
        let (want_l, want_r) = equi_join_indices(&l, &r, None).unwrap();
        for width in [1, 2, 3, l.len().max(1)] {
            let (mut got_l, mut got_r) = (Vec::new(), Vec::new());
            for (k, slice) in l.chunks(width).enumerate() {
                let start = row(k * width);
                let (slice_l, slice_r) = groups.join(slice, None).unwrap();
                assert_eq!(
                    groups.count(slice),
                    slice_l.len(),
                    "count of slice {k} at width {width} for {l:?} ⋈ {r:?}"
                );
                got_l.extend(slice_l.iter().map(|&i| i + start));
                got_r.extend_from_slice(slice_r.as_slice());
                // Gathering the row numbers gives the pair indices back,
                // and the keys gathered from either side agree.
                let rows_l: Vec<u64> = (0..slice.len()).map(|i| row(i) + start).collect();
                let rows_r: Vec<u64> = (0..r.len()).map(row).collect();
                let gathered = groups
                    .gather(slice, &[slice, &rows_l], &[&r, &rows_r], None)
                    .unwrap();
                assert_eq!(
                    gathered[1].iter().map(|&i| i - start).collect::<Vec<_>>(),
                    slice_l.as_slice(),
                    "gathered left rows of slice {k} at width {width} for {l:?} ⋈ {r:?}"
                );
                assert_eq!(
                    gathered[3], slice_r,
                    "gathered right rows of slice {k} at width {width} for {l:?} ⋈ {r:?}"
                );
                assert_eq!(
                    gathered[0], gathered[2],
                    "gathered keys of slice {k} at width {width} for {l:?} ⋈ {r:?}"
                );
                if !slice_l.is_empty() {
                    assert_eq!(
                        groups.gather(slice, &[], &[], Some(slice_l.len() - 1)),
                        Err(slice_l.len()),
                        "a gather past its cap at width {width} for {l:?} ⋈ {r:?}"
                    );
                }
            }
            assert_eq!(
                got_l,
                want_l.as_slice(),
                "left indices at width {width} for {l:?} ⋈ {r:?}"
            );
            assert_eq!(
                got_r,
                want_r.as_slice(),
                "right indices at width {width} for {l:?} ⋈ {r:?}"
            );
        }
    }
    let empty = CodeGroups::build(&[]);
    assert!(empty.is_empty(), "an empty right column groups no row");
    assert_eq!(
        empty.count(&[1, 2]),
        0,
        "an empty right column matches nothing"
    );
}

/// The build side picks the right index the one-shot join picks: a table
/// over a narrow span, a hashed map for codes too far apart for one.
#[test]
fn groups_pick_the_dense_arm_when_the_span_fits() {
    assert!(
        CodeGroups::build(&[12, 10, 15, 10]).is_dense(),
        "a narrow span is a table"
    );
    assert!(
        !CodeGroups::build(&[7, WIDE]).is_dense(),
        "codes far apart are hashed"
    );
}

/// Every path fills vectors whose capacity is their length, so none
/// grows its output by reallocation.
#[test]
fn join_outputs_are_allocated_at_their_final_length() {
    for (l, r) in sizing_cases() {
        let (want_l, want_r) = nested_loop(&l, &r);
        let mut paths = vec![("hash", CodeGroups::build(&r).pairs(&l, None).unwrap())];
        paths.extend(index_joins(&l, &r));
        if l.is_sorted() && r.is_sorted() {
            paths.push(("merge", merge_join(&l, &r, None).unwrap()));
        }
        for (path, (out_l, out_r)) in paths {
            assert_eq!(out_l, want_l, "{path} left for {l:?} ⋈ {r:?}");
            assert_eq!(out_r, want_r, "{path} right for {l:?} ⋈ {r:?}");
            assert_eq!(out_l.capacity(), out_l.len(), "{path} left capacity");
            assert_eq!(out_r.capacity(), out_r.len(), "{path} right capacity");
        }
    }
}

/// A dense right index spans its column's codes: a code below the
/// smallest, above the largest or in a gap between them finds no rows,
/// as does a code past what a `usize` holds.
#[test]
fn dense_index_misses_codes_outside_its_column() {
    let right = [12, 10, 15, 10];
    let span = Span::of(&right).expect("a narrow span fits a table");
    assert_eq!((span.min, span.width), (10, 6));
    let index = RightIndex::dense(&right, span);
    assert_eq!(index.rows_for(10), &[1, 3]);
    assert_eq!(index.rows_for(12), &[0]);
    assert_eq!(index.rows_for(15), &[2]);
    for code in [0, 9, 11, 13, 14, 16, WIDE, TermCode::MAX] {
        assert!(index.rows_for(code).is_empty(), "code {code}");
    }
    assert!(dense_table_fits(65_535, 1));
    assert!(!dense_table_fits(WIDE, 1));
}

/// A span sends every code outside it to its empty slot, including a
/// code below its start (which wraps) at either end of the code range.
#[test]
fn span_clamps_every_miss_to_the_empty_slot() {
    let span = Span { min: 10, width: 6 };
    assert_eq!(span.slot(10), 0);
    assert_eq!(span.slot(15), 5);
    for code in [0, 9, 16, WIDE, TermCode::MAX] {
        assert_eq!(span.slot(code), 6, "code {code}");
    }
    let top = Span {
        min: TermCode::MAX,
        width: 1,
    };
    assert_eq!(top.slot(TermCode::MAX), 0);
    assert_eq!(top.slot(0), 1);
    assert_eq!(top.slot(TermCode::MAX - 1), 1);
    let bottom = Span { min: 0, width: 1 };
    assert_eq!(bottom.slot(0), 0);
    assert_eq!(bottom.slot(TermCode::MAX), 1);
}

/// Wide codes close together are dense over their span, so a single
/// wide code gets a one-slot table; codes far apart are hashed.
#[test]
fn wide_codes_close_together_are_dense() {
    let close = Span::of(&[WIDE + 9, WIDE, WIDE + 2]).expect("close codes fit a table");
    assert_eq!((close.min, close.width), (WIDE, 10));
    assert!(Span::of(&[7, WIDE]).is_none());
    assert!(Span::of(&[]).is_none());
    let one = Span::of(&[WIDE]).expect("one code fits a table");
    assert_eq!((one.min, one.width), (WIDE, 1));
    let index = RightIndex::dense(&[WIDE], one);
    assert_eq!(index.rows_for(WIDE), &[0]);
    // The narrow code `WIDE` would truncate to, and its neighbours.
    for code in [7, WIDE - 1, WIDE + 1] {
        assert!(index.rows_for(code).is_empty(), "code {code}");
    }
}

/// A hashed right index finds each distinct code's rows, in the right
/// column's order, and no rows for a code the column lacks.
#[test]
fn hashed_index_groups_rows_by_code() {
    let right = [TermCode::MAX, 1, WIDE, TermCode::MAX, 1];
    assert!(Span::of(&right).is_none());
    let index = RightIndex::hashed(&right);
    assert_eq!(index.rows_for(TermCode::MAX), &[0, 3]);
    assert_eq!(index.rows_for(1), &[1, 4]);
    assert_eq!(index.rows_for(WIDE), &[2]);
    for code in [0, 7, 2, TermCode::MAX - 1] {
        assert!(index.rows_for(code).is_empty(), "code {code}");
    }
}
