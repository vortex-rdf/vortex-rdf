//! A chunk decode's hold on a [`FileBackedDict`]'s windows: the terms of a
//! chunk's codes read in place, as a resident dictionary's cursors read its
//! chunks, each window taken once and held until the decode ends.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use crate::error::{Result, VortexRdfError};
use crate::observe::observe;
use crate::store::array::trusted_str;
use crate::store::schema::TermCode;

use super::super::storage::{TermChunk, chunk_of};
use super::super::term_dict::check_code;
use super::cache::WindowCache;
use super::{FileBackedDict, Windows};

/// The windows one chunk decode reads in place: each window a code falls in
/// is taken once, without waiting ([`Windows::window_chunk_now`]), and held
/// until the hold drops, charged as the window cache charges it and within
/// the cache's budget. The hold gives up ([`gave_up`](Self::gave_up)) when a
/// window's read would wait, or would take the held windows past the budget:
/// a chunk whose codes scatter over more windows than the cache holds is then
/// read another way, one window at a time.
pub(in crate::store::layouts::dictionary) struct HeldWindows<'a> {
    dict: &'a Windows,
    /// The windows taken so far, by window index.
    held: Vec<Option<Arc<TermChunk>>>,
    /// What the held windows are charged, and the most they may be.
    charged: usize,
    budget: usize,
    gave_up: bool,
}

/// One role's reads through a [`HeldWindows`], as a resident dictionary
/// cursor reads its chunks: the window its last read fell in, whose ranks
/// find a read inside it with no search of the start table, and the scratch
/// an FSST read decompresses into.
pub(in crate::store::layouts::dictionary) struct HeldCursor {
    window: usize,
    ranks: Range<usize>,
    scratch: Vec<u8>,
}

impl FileBackedDict {
    /// A hold on this dictionary's windows for one chunk decode; `None` once
    /// a window read has had to wait ([`Windows::reads_wait`]).
    pub(in crate::store::layouts::dictionary) fn hold_windows(&self) -> Option<HeldWindows<'_>> {
        let dict = &*self.0;
        if dict.reads_wait.load(Relaxed) {
            return None;
        }
        Some(HeldWindows {
            dict,
            held: vec![None; dict.windows.len()],
            charged: 0,
            budget: dict.cache().budget(),
            gave_up: false,
        })
    }
}

impl HeldWindows<'_> {
    /// A cursor on the first window, as a resident cursor starts on its
    /// first chunk; the window is taken at the cursor's first read in it.
    pub(in crate::store::layouts::dictionary) fn cursor(&self) -> HeldCursor {
        let ranks = self
            .dict
            .windows
            .first()
            .map_or(0..0, |window| window.start..window.start + window.rows);
        HeldCursor {
            window: 0,
            ranks,
            scratch: Vec::new(),
        }
    }

    /// The term with `code`, read through `cursor`: decompressed into its
    /// scratch from an FSST window. An error when `code` is outside the
    /// dictionary, or when the hold gives up on its window.
    #[inline]
    pub(in crate::store::layouts::dictionary) fn str_at<'s>(
        &'s mut self,
        code: TermCode,
        cursor: &'s mut HeldCursor,
    ) -> Result<&'s str> {
        let rank = check_code(code, self.dict.code_space)?;
        if !cursor.ranks.contains(&rank) {
            self.seek(rank, cursor);
        }
        if self.held[cursor.window].is_none() {
            self.take(cursor.window)?;
        }
        let chunk = self.held[cursor.window]
            .as_deref()
            .expect("window taken above");
        let local = rank - cursor.ranks.start;
        Ok(trusted_str(chunk.bytes_into(local, &mut cursor.scratch)))
    }

    /// Move `cursor` to the window holding `rank`.
    #[cold]
    fn seek(&self, rank: usize, cursor: &mut HeldCursor) {
        observe!(ChunkSought);
        let (w, _) = chunk_of(&self.dict.starts, rank);
        let window = &self.dict.windows[w];
        cursor.window = w;
        cursor.ranks = window.start..window.start + window.rows;
    }

    /// Whether the hold gave up on a window.
    pub(in crate::store::layouts::dictionary) fn gave_up(&self) -> bool {
        self.gave_up
    }

    /// Take window `w` and hold it; an error, the hold given up, when its
    /// read would wait or the held windows would outgrow the budget.
    fn take(&mut self, w: usize) -> Result<()> {
        let Some(chunk) = self.dict.window_chunk_now(w) else {
            return Err(self.give_up("a window read would wait"));
        };
        let chunk = chunk?;
        let charged = self.charged.saturating_add(WindowCache::charge(&chunk));
        if charged > self.budget {
            return Err(self.give_up("the chunk's windows outgrow the window cache"));
        }
        self.charged = charged;
        self.held[w] = Some(chunk);
        Ok(())
    }

    fn give_up(&mut self, why: &str) -> VortexRdfError {
        self.gave_up = true;
        VortexRdfError::InvalidOperation(format!("in-place decode given up: {why}"))
    }
}
