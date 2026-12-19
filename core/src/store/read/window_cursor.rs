//! A window's walk over matches found part by part ([`WindowCursor`]), and
//! the total it hands back ([`Total`]).

/// The matches a window's walk counted: every one when the walk reached the
/// last ([`Exact`](Total::Exact)), else at least so many
/// ([`AtLeast`](Total::AtLeast)): a window that filled before the matches
/// ended counted no further, so its total is at least `offset + limit` when
/// its limit is not zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Total {
    Exact(usize),
    AtLeast(usize),
}

impl Total {
    /// The matches the total counts at least: all of them when exact.
    pub(crate) fn at_least(self) -> usize {
        match self {
            Total::Exact(n) | Total::AtLeast(n) => n,
        }
    }

    /// Every match, when the walk counted them all.
    #[cfg(test)]
    pub(crate) fn exact(self) -> Option<usize> {
        match self {
            Total::Exact(n) => Some(n),
            Total::AtLeast(_) => None,
        }
    }
}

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
    /// part of no matches ends there too while that match is still to come
    /// ([`before_window`](Self::before_window)). False for any other part,
    /// whose matches are taken instead.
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
    /// all counted, though the window's first match may still be to come
    /// ([`before_window`](Self::before_window)).
    pub(crate) fn skipping(&self) -> bool {
        self.seen < self.offset
    }

    /// Whether the window's first match is still to come: no more than its
    /// offset counted so far, so a part may yet be skipped by its count (one
    /// of no matches, once the offset's matches are all counted and the
    /// cursor is no longer [`skipping`](Self::skipping)).
    pub(crate) fn before_window(&self) -> bool {
        self.seen <= self.offset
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

    /// The window's rows, for a walk that needs no total.
    pub(crate) fn into_rows(self) -> Vec<T> {
        self.rows
    }

    /// The window's rows, beside the total: exact when the walk `ended` at
    /// the last match, else at least what it counted.
    pub(crate) fn finish(self, ended: bool) -> (Vec<T>, Total) {
        let total = match ended {
            true => Total::Exact(self.seen),
            false => Total::AtLeast(self.seen),
        };
        (self.rows, total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Window `3..5` over parts of 2, 2 and 4 matches: the first part lies
    /// before the window and is skipped by its count, the second gives its
    /// last match and the third its first; the total is exact when the walk
    /// ended and at least so many when it stopped short.
    #[test]
    fn cursor_skips_takes_and_finishes() {
        let walk = |ended: bool| {
            let mut cursor = WindowCursor::new(3, Some(2));
            assert!(!cursor.is_full());
            assert!(cursor.skips(2), "two matches before the window");
            assert!(!cursor.skips(2), "the window starts in the second part");
            cursor.take(&[10u64, 11]);
            assert!(!cursor.is_full());
            cursor.take(&[20, 21, 22, 23]);
            assert!(cursor.is_full());
            cursor.finish(ended)
        };
        assert_eq!(walk(true), (vec![11, 20], Total::Exact(8)));
        assert_eq!(walk(false), (vec![11, 20], Total::AtLeast(8)));
        assert_eq!(Total::Exact(8).at_least(), 8);
        assert_eq!(Total::AtLeast(8).exact(), None);
        assert_eq!(Total::Exact(8).exact(), Some(8));
    }

    /// Window `2..4`: skipping and before the window while fewer than two
    /// matches are counted; once both are, no longer skipping but still
    /// before the window, so a part of no matches is skipped by its count
    /// and an empty part changes nothing; neither once a match of the
    /// window is taken.
    #[test]
    fn cursor_is_before_its_window_until_it_takes_a_match_of_it() {
        let mut cursor = WindowCursor::<u64>::new(2, Some(2));
        assert!(cursor.skipping() && cursor.before_window());
        assert!(cursor.skips(1));
        assert!(cursor.skipping() && cursor.before_window());
        assert!(cursor.skips(1));
        assert!(!cursor.skipping(), "the offset's matches are counted");
        assert!(
            cursor.before_window(),
            "the window's first match is to come"
        );
        assert!(cursor.skips(0), "a part of no matches is skipped");
        cursor.take(&[]);
        assert!(cursor.before_window(), "an empty part takes nothing");
        cursor.take(&[7]);
        assert!(!cursor.before_window(), "the window's first match is taken");
        assert!(!cursor.skips(0));
        assert_eq!(cursor.into_rows(), vec![7]);
    }

    /// A window of no rows is full from the start: a walk reads nothing and
    /// knows nothing of the total.
    #[test]
    fn cursor_limit_zero_reads_nothing() {
        let cursor = WindowCursor::<u64>::new(5, Some(0));
        assert!(cursor.is_full());
        assert_eq!(cursor.finish(false), (vec![], Total::AtLeast(0)));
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
        assert_eq!(cursor.finish(true), (vec![2, 3, 4, 5], Total::Exact(5)));
    }
}
