//! A window's walk over matches found part by part ([`WindowCursor`]).

/// The window `offset..offset + limit` (`None`: to the last) of matches a
/// walk finds part by part, in order: a part whose matches all lie before
/// the window is skipped by its count ([`skips`](Self::skips)), any other
/// part's matches are taken ([`take`](Self::take)), and the walk stops once
/// the window is full ([`is_full`](Self::is_full)). A window of no rows is
/// full from the start, so its walk reads nothing.
pub(crate) struct WindowCursor<T> {
    offset: usize,
    limit: Option<usize>,
    /// Matches counted so far, skipped or taken.
    seen: usize,
    rows: Vec<T>,
}

impl<T: Copy> WindowCursor<T> {
    pub(crate) fn new(offset: usize, limit: Option<usize>) -> Self {
        Self {
            offset,
            limit,
            seen: 0,
            rows: Vec::new(),
        }
    }

    /// Whether a part of `count` matches ends before the window's first
    /// match, so the walk skips it unread; its matches are then counted. A
    /// part of no matches ends there too while that match is still to come.
    /// False for any other part, whose matches are taken instead.
    pub(crate) fn skips(&mut self, count: usize) -> bool {
        if self.seen.saturating_add(count) <= self.offset {
            self.seen += count;
            true
        } else {
            false
        }
    }

    /// Whether matches before the window's first are left to skip: fewer
    /// than its offset counted so far. False once the offset's matches are
    /// all counted, though the window's first match may still be to come.
    pub(crate) fn skipping(&self) -> bool {
        self.seen < self.offset
    }

    /// A part's matches, in order: those in the window kept, all counted.
    pub(crate) fn take(&mut self, matches: &[T]) {
        let from = self.offset.saturating_sub(self.seen).min(matches.len());
        let room = self
            .limit
            .map_or(usize::MAX, |limit| limit - self.rows.len());
        let to = from.saturating_add(room).min(matches.len());
        self.rows.extend_from_slice(&matches[from..to]);
        self.seen += matches.len();
    }

    /// Whether the window holds its limit's rows, so the walk stops.
    pub(crate) fn is_full(&self) -> bool {
        self.limit.is_some_and(|limit| self.rows.len() >= limit)
    }

    /// The window's rows, in order.
    pub(crate) fn into_rows(self) -> Vec<T> {
        self.rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Window `3..5` over parts of 2, 2 and 4 matches: the first part lies
    /// before the window and is skipped by its count, the second gives its
    /// last match and the third its first.
    #[test]
    fn cursor_skips_and_takes() {
        let mut cursor = WindowCursor::new(3, Some(2));
        assert!(!cursor.is_full());
        assert!(cursor.skips(2), "two matches before the window");
        assert!(!cursor.skips(2), "the window starts in the second part");
        cursor.take(&[10u64, 11]);
        assert!(!cursor.is_full());
        cursor.take(&[20, 21, 22, 23]);
        assert!(cursor.is_full());
        assert_eq!(cursor.into_rows(), vec![11, 20]);
    }

    /// Window `2..4`: skipping while fewer than two matches are counted;
    /// once both are, no longer skipping, though a part of no matches is
    /// still skipped by its count and an empty part changes nothing; no
    /// part is skipped once a match of the window is taken.
    #[test]
    fn cursor_skips_empty_parts_until_it_takes_a_match_of_its_window() {
        let mut cursor = WindowCursor::<u64>::new(2, Some(2));
        assert!(cursor.skipping());
        assert!(cursor.skips(1));
        assert!(cursor.skipping());
        assert!(cursor.skips(1));
        assert!(!cursor.skipping(), "the offset's matches are counted");
        assert!(cursor.skips(0), "a part of no matches is skipped");
        cursor.take(&[]);
        assert!(cursor.skips(0), "an empty part takes nothing");
        cursor.take(&[7]);
        assert!(!cursor.skips(0), "the window's first match is taken");
        assert_eq!(cursor.into_rows(), vec![7]);
    }

    /// A window of no rows is full from the start: a walk reads nothing.
    #[test]
    fn cursor_limit_zero_reads_nothing() {
        let cursor = WindowCursor::<u64>::new(5, Some(0));
        assert!(cursor.is_full());
        assert_eq!(cursor.into_rows(), Vec::<u64>::new());
    }

    /// A window with no limit takes every match from its offset on, and is
    /// never full.
    #[test]
    fn cursor_without_limit_takes_to_the_end() {
        let mut cursor = WindowCursor::new(1, None);
        cursor.take(&[1u64, 2, 3]);
        assert!(!cursor.is_full());
        assert!(
            !cursor.skips(5),
            "a window with no limit reads every part past its offset"
        );
        cursor.take(&[4, 5]);
        assert_eq!(cursor.into_rows(), vec![2, 3, 4, 5]);
    }
}
