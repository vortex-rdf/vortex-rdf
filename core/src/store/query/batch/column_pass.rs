//! A pass over one column of a probe's rows, read as a stream of its code
//! chunks: what an aggregate of the column takes where no run's ends answer
//! it.

use futures::TryStreamExt as _;

use crate::CodeChunkStream;
use crate::error::Result;
use crate::observe::observe;
use crate::store::schema::TermCode;

/// The least and the greatest code of `chunks`' first column, the chunks
/// read one at a time; `None` where they hold no row.
pub(super) async fn bounds(mut chunks: CodeChunkStream) -> Result<Option<(TermCode, TermCode)>> {
    observe!(ColumnPassed { hashed: false });
    let mut bounds = None;
    while let Some(columns) = chunks.try_next().await? {
        let codes = columns.first().map_or(&[][..], |codes| codes.as_slice());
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

#[cfg(test)]
mod tests;
