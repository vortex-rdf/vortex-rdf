//! A batch's positions grouped by the part of the file each one's code is in.

use std::ops::Range;

/// The positions of a list of codes, grouped by the part of the file (a
/// term window, a value leaf) each one's code is in, in the list's order
/// within a part. One counting pass, not a sort.
pub(super) struct Grouped {
    /// The first part a position may be in.
    first: usize,
    /// Part `first + k`'s positions are `order[bounds[k]..bounds[k + 1]]`.
    bounds: Vec<usize>,
    order: Vec<usize>,
}

impl Grouped {
    /// `located` as `(part, position)` in the list's order, every part
    /// inside `parts`.
    pub(super) fn by_part(located: &[(usize, usize)], parts: Range<usize>) -> Self {
        let first = parts.start;
        // A counting sort by part, which keeps input order within one.
        let mut bounds = vec![0usize; parts.len() + 1];
        for &(part, _) in located {
            bounds[part - first + 1] += 1;
        }
        for k in 1..bounds.len() {
            bounds[k] += bounds[k - 1];
        }
        let mut next = bounds.clone();
        let mut order = vec![0usize; located.len()];
        for &(part, at) in located {
            order[next[part - first]] = at;
            next[part - first] += 1;
        }
        Self {
            first,
            bounds,
            order,
        }
    }

    /// The parts that hold a position, ascending.
    pub(super) fn parts(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.bounds.len() - 1)
            .filter(|&k| self.bounds[k] < self.bounds[k + 1])
            .map(|k| self.first + k)
    }

    /// The positions in `part`, in the list's order. `part` is inside the
    /// parts grouped over.
    pub(super) fn positions(&self, part: usize) -> &[usize] {
        let k = part - self.first;
        &self.order[self.bounds[k]..self.bounds[k + 1]]
    }
}

#[cfg(test)]
mod tests;
