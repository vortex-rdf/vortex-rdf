use futures::{StreamExt as _, stream};
use vortex_buffer::Buffer;

use super::*;

/// The stream of one column's `chunks`.
fn chunks_of(chunks: &[&[TermCode]]) -> CodeChunkStream {
    let chunks: Vec<_> = (chunks.iter())
        .map(|codes| Ok(vec![Buffer::copy_from(*codes)]))
        .collect();
    stream::iter(chunks).boxed()
}

/// The bounds of a pass are the least and the greatest code of every chunk,
/// an empty chunk changing nothing and codes past 32 bits compared whole;
/// no row, in no chunk or in empty ones, has none.
#[tokio::test]
async fn a_pass_bounds_the_codes_of_every_chunk() {
    let wide = 1 << 32;
    let cases: [(&[&[TermCode]], _); 5] = [
        (&[], None),
        (&[&[], &[]], None),
        (&[&[7]], Some((7, 7))),
        (&[&[], &[9, 4, 6], &[], &[5, 12]], Some((4, 12))),
        // The low 32 bits alone order these the other way round.
        (&[&[wide + 1, 3], &[2 * wide]], Some((3, 2 * wide))),
    ];
    for (chunks, want) in cases {
        let got = bounds(chunks_of(chunks)).await.unwrap();
        assert_eq!(got, want, "{chunks:?}");
    }
}

/// A chunk that fails to read fails the pass.
#[tokio::test]
async fn a_pass_ends_at_a_failed_chunk() {
    let failed = || crate::VortexRdfError::InvalidInput("a failed chunk".to_string());
    let read = chunks_of(&[&[1, 2]]).chain(stream::iter([Err(failed())]));
    let error = bounds(read.boxed()).await.unwrap_err();
    assert_eq!(error.to_string(), failed().to_string());
}
