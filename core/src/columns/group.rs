//! The group ids of one or more [`TermCode`] key columns ([`group_ids`]): a
//! number a row, equal for the rows that agree in every column, wherever they
//! lie. The first column's codes are numbered, then each further column
//! splits the groups so far by its own codes, one pass a column.

use std::hash::Hash;

use rustc_hash::FxHashMap;
use vortex_buffer::Buffer;

use super::{dense_table_fits, max_code};
use crate::store::schema::TermCode;

/// The groups of the rows of some key columns, numbered from 0 in the order
/// the rows first show them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupIds {
    /// The group of each row.
    pub ids: Buffer<u64>,
    /// The first row of each group, in group order, so ascending. The key
    /// columns gathered at it hold each group's key.
    pub first_rows: Buffer<u64>,
}

/// Numbers the rows of equally long key columns by group: two rows share a
/// group where their codes are equal in every column, adjacent or not. `None`
/// when the columns differ in length; no column, no rows.
pub fn group_ids(columns: &[&[TermCode]]) -> Option<GroupIds> {
    let len = columns.first().map_or(0, |c| c.len());
    if columns.iter().any(|c| c.len() != len) {
        return None;
    }
    let (mut ids, mut first_rows) = (Vec::new(), Vec::new());
    if let Some((first, rest)) = columns.split_first() {
        (ids, first_rows) = number_codes(first);
        for column in rest {
            (ids, first_rows) = split_groups(&ids, first_rows.len(), column);
        }
    }
    Some(GroupIds {
        ids: Buffer::from(ids),
        first_rows: Buffer::from(first_rows),
    })
}

/// The group ids and first rows of one key column.
fn number_codes(codes: &[TermCode]) -> (Vec<u64>, Vec<u64>) {
    match max_code(codes) {
        // Every code is at most `max`, which fits a `usize` here.
        Some(max) if dense_table_fits(max, codes.len()) => {
            number_in_table(codes.iter().map(|&c| c as usize), max as usize + 1)
        }
        _ => number_in_map(codes.iter().copied()),
    }
}

/// The group ids and first rows once `column` splits the `groups` groups of
/// `ids`, a row's key being its group so far and its code.
fn split_groups(ids: &[u64], groups: usize, column: &[TermCode]) -> (Vec<u64>, Vec<u64>) {
    let lo = column.iter().copied().min().unwrap_or(0);
    let hi = max_code(column).unwrap_or(0);
    let keys = ids.iter().copied().zip(column.iter().copied());
    // A slot for every pair of a group and a code of the column's span, when
    // the count of them fits a `u64` and a table over their span, one less than
    // the count, fits the column. No slot means no row, and no group either way.
    let table = (hi - lo).checked_add(1).and_then(|width| {
        let slots = (groups as u64).checked_mul(width)?;
        dense_table_fits(slots.saturating_sub(1), column.len()).then_some((width, slots))
    });
    match table {
        // Every slot is below `slots`, which fits a `usize` here.
        Some((width, slots)) => number_in_table(
            keys.map(|(id, code)| (id * width + (code - lo)) as usize),
            slots as usize,
        ),
        None => number_in_map(keys),
    }
}

/// Numbers keys below `slots` as first seen: the id of each row's key, and
/// the row each id is first seen at.
fn number_in_table(
    keys: impl ExactSizeIterator<Item = usize>,
    slots: usize,
) -> (Vec<u64>, Vec<u64>) {
    // `table[key]` is the key's id plus 1, 0 for unseen.
    let mut table = vec![0u64; slots];
    let mut ids = Vec::with_capacity(keys.len());
    let mut first_rows = Vec::new();
    for (row, key) in keys.enumerate() {
        let slot = &mut table[key];
        if *slot == 0 {
            first_rows.push(row as u64);
            *slot = first_rows.len() as u64;
        }
        ids.push(*slot - 1);
    }
    (ids, first_rows)
}

/// [`number_in_table`] over keys of any range, found through a hash map.
fn number_in_map<K: Eq + Hash>(keys: impl ExactSizeIterator<Item = K>) -> (Vec<u64>, Vec<u64>) {
    let mut map: FxHashMap<K, u64> =
        FxHashMap::with_capacity_and_hasher(keys.len().min(1 << 20), Default::default());
    let mut ids = Vec::with_capacity(keys.len());
    let mut first_rows = Vec::new();
    for (row, key) in keys.enumerate() {
        let id = *map.entry(key).or_insert_with(|| {
            first_rows.push(row as u64);
            first_rows.len() as u64 - 1
        });
        ids.push(id);
    }
    (ids, first_rows)
}

#[cfg(test)]
mod tests;
