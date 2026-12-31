//! A pass over one column of a probe's rows, read as a stream of its code
//! chunks: what an aggregate of the column takes where neither a run's ends
//! nor its boundaries answer it.

use futures::TryStreamExt as _;
use rustc_hash::FxHashMap;
use vortex_buffer::Buffer;

use crate::CodeChunkStream;
use crate::error::Result;
use crate::observe::observe;
use crate::store::schema::TermCode;

/// The least and the greatest code of `chunks`' first column, the chunks
/// read one at a time; `None` where they hold no row.
pub(super) async fn bounds(mut chunks: CodeChunkStream) -> Result<Option<(TermCode, TermCode)>> {
    observe!(ColumnPassed { hashed: false });
    let mut bounds = None;
    while let Some(codes) = next_codes(&mut chunks).await? {
        let Some(&first) = codes.first() else {
            continue;
        };
        let from = bounds.unwrap_or((first, first));
        bounds = Some(codes.iter().fold(from, |(least, greatest), &code| {
            (least.min(code), greatest.max(code))
        }));
    }
    Ok(bounds)
}

/// The distinct codes of `chunks`' first column, ascending, beside the rows
/// holding each, the chunks read one at a time; both empty where they hold
/// no row. Its memory follows the distinct codes ([`Tally`]).
pub(super) async fn value_counts(
    mut chunks: CodeChunkStream,
) -> Result<(Buffer<TermCode>, Buffer<u64>)> {
    let mut tally = Tally::Ascending(Vec::new());
    while let Some(codes) = next_codes(&mut chunks).await? {
        for run in codes.chunk_by(|code, next| code == next) {
            tally.add(run[0], run.len() as u64);
        }
    }
    observe!(ColumnPassed {
        hashed: matches!(tally, Tally::Hashed(_))
    });
    let (codes, counts): (Vec<_>, Vec<_>) = tally.into_sorted().into_iter().unzip();
    Ok((codes.into(), counts.into()))
}

/// The codes of the first column of `chunks`' next chunk; `None` at their
/// end.
async fn next_codes(chunks: &mut CodeChunkStream) -> Result<Option<Buffer<TermCode>>> {
    let columns = chunks.try_next().await?;
    Ok(columns.map(|columns| columns.into_iter().next().unwrap_or_else(Buffer::empty)))
}

/// Each code of a column beside its rows, added a run of equal codes at a
/// time.
enum Tally {
    /// Every code so far, ascending: a run's either goes on with the last or
    /// follows it, so nothing is hashed.
    Ascending(Vec<(TermCode, u64)>),
    /// The rows of each code, from the first run whose code descends.
    Hashed(FxHashMap<TermCode, u64>),
}

impl Tally {
    /// Counts `rows` more rows of `code`.
    fn add(&mut self, code: TermCode, rows: u64) {
        match self {
            Tally::Hashed(counts) => *counts.entry(code).or_default() += rows,
            Tally::Ascending(counts) => match counts.last_mut() {
                Some((last, held)) if *last == code => *held += rows,
                Some((last, _)) if *last > code => {
                    let mut counts: FxHashMap<_, _> = counts.drain(..).collect();
                    *counts.entry(code).or_default() += rows;
                    *self = Tally::Hashed(counts);
                }
                _ => counts.push((code, rows)),
            },
        }
    }

    /// Each code beside its rows, ascending by code.
    fn into_sorted(self) -> Vec<(TermCode, u64)> {
        match self {
            Tally::Ascending(counts) => counts,
            Tally::Hashed(counts) => {
                let mut counts: Vec<_> = counts.into_iter().collect();
                counts.sort_unstable_by_key(|&(code, _)| code);
                counts
            }
        }
    }
}

#[cfg(test)]
mod tests;
