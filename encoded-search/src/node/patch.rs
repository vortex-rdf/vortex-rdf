//! The patched values of a bit-packed or sparse array, resolved as probe
//! nodes ([`PatchProbe`]), and, in tests, the count of the searches of
//! their positions that reads make (`patch_searches_by`).

use super::Node;

#[cfg(test)]
thread_local! {
    /// The searches of patch indices this thread's reads made: what the
    /// patch range check saves, for its tests.
    static PATCH_SEARCHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Counts a search of patch indices in tests; nothing otherwise.
#[inline(always)]
fn patch_searched() {
    #[cfg(test)]
    PATCH_SEARCHES.with(|searches| searches.set(searches.get() + 1));
}

/// The searches of patch indices this thread's reads made while `f` ran.
#[cfg(test)]
pub(crate) fn patch_searches_by(f: impl FnOnce()) -> usize {
    let before = PATCH_SEARCHES.with(std::cell::Cell::get);
    f();
    PATCH_SEARCHES.with(std::cell::Cell::get) - before
}

/// Exception values of a bit-packed array, resolved as probe nodes: `indices`
/// holds strictly increasing patched positions (searchable), `values` the
/// replacement values (point access only, so its sort order never matters).
///
/// A read searches `indices` only for positions between the first and last
/// patched ones, read once at resolution: no patch lies outside them, which
/// a compare finds, as Vortex's own patch take checks before it searches.
/// Vortex 0.99 bit-packs run ends whole, and a full leaf's last end, its row
/// count, is one bit wider than the others: the only patch, which every run
/// search would otherwise search for at each probe of the ends.
pub(crate) struct PatchProbe<'a> {
    pub(crate) indices: Box<Node<'a>>,
    pub(crate) values: Box<Node<'a>>,
    pub(crate) offset: usize,
    /// The first and last patched positions as stored, `(u64::MAX, 0)` when
    /// none is: a range no position falls in.
    first: u64,
    last: u64,
}

impl<'a> PatchProbe<'a> {
    /// The probe of the replacement `values` at the strictly increasing
    /// stored positions `indices`, logical index `i` stored at `i + offset`.
    pub(crate) fn new(indices: Node<'a>, values: Node<'a>, offset: usize) -> Self {
        let (first, last) = match indices.len() {
            0 => (u64::MAX, 0),
            len => (indices.value_at(0), indices.value_at(len - 1)),
        };
        Self {
            indices: Box::new(indices),
            values: Box::new(values),
            offset,
            first,
            last,
        }
    }
}

impl PatchProbe<'_> {
    /// Replacement value for logical index `i`, if that position is patched.
    #[inline]
    pub(crate) fn lookup(&self, i: usize) -> Option<u64> {
        let key = (i + self.offset) as u64;
        if key < self.first || key > self.last {
            return None;
        }
        self.search(key)
    }

    /// Replacement value at stored position `key`, searched for: out of
    /// line, so a read the range check answers stays small.
    #[inline(never)]
    fn search(&self, key: u64) -> Option<u64> {
        patch_searched();
        let at = self.indices.lower_bound(key);
        (at < self.indices.len() && self.indices.value_at(at) == key)
            .then(|| self.values.value_at(at))
    }

    /// Write the replacement value of every patched position among the
    /// logical indices `start..start + out.len()` into its place in `out`:
    /// the first patch in range found by one search, the rest walked.
    pub(crate) fn overwrite(&self, start: usize, out: &mut [u64]) {
        let first = (start + self.offset) as u64;
        let end = first + out.len() as u64;
        if end <= self.first || first > self.last {
            return;
        }
        patch_searched();
        let mut at = self.indices.lower_bound(first);
        while at < self.indices.len() {
            let key = self.indices.value_at(at);
            if key >= end {
                break;
            }
            out[(key - first) as usize] = self.values.value_at(at);
            at += 1;
        }
    }

    /// Write the replacement value of every patched position among ascending
    /// logical `indices` (each shifted by `base_offset`) into its slot in
    /// `out`: one search for the first patch in range, then a sorted merge
    /// that reads each patched position in range once, the indices before
    /// it passed over by compares alone.
    pub(crate) fn overwrite_indices(&self, indices: &[usize], base_offset: usize, out: &mut [u64]) {
        if indices.is_empty() {
            return;
        }
        let shift = base_offset + self.offset;
        let first = (shift + indices[0]) as u64;
        let last = (shift + *indices.last().expect("non-empty")) as u64;
        if last < self.first || first > self.last {
            return;
        }
        patch_searched();
        let position = |j: usize| (shift + indices[j]) as u64;
        let mut j = 0;
        for at in self.indices.lower_bound(first)..self.indices.len() {
            let patched = self.indices.value_at(at);
            if patched > last {
                break;
            }
            // No index passes `last`, the last one's position, so the
            // indices before the patch end at the last index at most.
            while position(j) < patched {
                j += 1;
            }
            if position(j) == patched {
                let value = self.values.value_at(at);
                while j < indices.len() && position(j) == patched {
                    out[j] = value;
                    j += 1;
                }
                if j == indices.len() {
                    break;
                }
            }
        }
    }
}
