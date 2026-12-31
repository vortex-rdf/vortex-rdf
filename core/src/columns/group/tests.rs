use std::collections::HashMap;

use super::super::tests::WIDE;
use super::*;

/// Groups are numbered in first-seen order, under a table and under a map.
#[test]
fn group_ids_number_the_groups_as_first_seen() {
    let g = group_ids(&[&[5, 3, 5, 9, 3, 5]]).unwrap();
    assert_eq!(g.ids.as_slice(), &[0, 1, 0, 2, 1, 0]);
    assert_eq!(g.first_rows.as_slice(), &[0, 1, 3]);
    // Past u32, and too sparse for a table.
    let g = group_ids(&[&[WIDE, 7, WIDE, TermCode::MAX]]).unwrap();
    assert_eq!(g.ids.as_slice(), &[0, 1, 0, 2]);
    assert_eq!(g.first_rows.as_slice(), &[0, 1, 3]);
}

/// Rows share a group only where every key column agrees.
#[test]
fn group_ids_of_several_columns_number_the_whole_key() {
    let g = group_ids(&[&[5, 3, 5, 9, 3, 5], &[1, 1, 2, 1, 1, 1]]).unwrap();
    assert_eq!(g.ids.as_slice(), &[0, 1, 2, 3, 1, 0]);
    assert_eq!(g.first_rows.as_slice(), &[0, 1, 2, 3]);
    // A later column spanning every code, whose width is past `u64`.
    let g = group_ids(&[&[1, 1, 1], &[0, TermCode::MAX, 0]]).unwrap();
    assert_eq!(g.ids.as_slice(), &[0, 1, 0]);
    assert_eq!(g.first_rows.as_slice(), &[0, 1]);
}

/// No column and no row give no group; columns of different lengths give no
/// answer.
#[test]
fn group_ids_of_no_row_and_of_uneven_columns() {
    assert!(group_ids(&[]).unwrap().ids.is_empty());
    assert!(group_ids(&[&[], &[]]).unwrap().first_rows.is_empty());
    assert!(group_ids(&[&[1, 2], &[1]]).is_none());
}

/// The ids and first rows equal those of a map keyed by whole rows, over
/// keys that take a table, a map, and both in turn.
#[test]
fn group_ids_agree_with_a_map_of_whole_rows() {
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let mut next = move || {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        state >> 33
    };
    let rows = 2000;
    for (modulus, offset) in [(7, 0), (300, 0), (50, WIDE)] {
        for width in 1..=3 {
            let columns: Vec<Vec<TermCode>> = (0..width)
                .map(|_| (0..rows).map(|_| offset + next() % modulus).collect())
                .collect();
            let slices: Vec<&[TermCode]> = columns.iter().map(Vec::as_slice).collect();

            let mut seen: HashMap<Vec<TermCode>, u64> = HashMap::new();
            let mut ids = Vec::new();
            let mut first_rows = Vec::new();
            for row in 0..rows {
                let key = columns.iter().map(|c| c[row]).collect();
                let next_id = seen.len() as u64;
                let id = *seen.entry(key).or_insert(next_id);
                if id == next_id {
                    first_rows.push(row as u64);
                }
                ids.push(id);
            }

            let g = group_ids(&slices).unwrap();
            assert_eq!(g.ids.as_slice(), ids, "modulus {modulus}, {width} columns");
            assert_eq!(
                g.first_rows.as_slice(),
                first_rows,
                "modulus {modulus}, {width} columns"
            );
        }
    }
}
