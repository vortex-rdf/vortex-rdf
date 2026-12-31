use futures::{StreamExt as _, stream};
use vortex_buffer::Buffer;

use super::*;
use crate::columns;
use crate::observe::{Event, Recorder};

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

/// A code past 32 bits, whose low bits alone are 1.
const WIDE: TermCode = (1 << 32) + 1;

/// The codes a pass over `chunks` counts, the rows of each, and whether it
/// hashed them, as the one event it records says.
async fn counted(chunks: &[&[TermCode]]) -> (Vec<TermCode>, Vec<u64>, bool) {
    let rec = Recorder::start();
    let (codes, counts) = value_counts(chunks_of(chunks)).await.unwrap();
    let [Event::ColumnPassed { hashed }] = rec.events()[..] else {
        panic!("not one pass: {:?}", rec.events());
    };
    (codes.to_vec(), counts.to_vec(), hashed)
}

/// A pass counts each code's rows, ascending by code: a run of equal codes
/// at a time, across the ends of its chunks, while the codes ascend, and
/// through a map from the first that descends, whose rows add to those
/// counted before it. No chunk has no code. Seeded codes, in their own order
/// and sorted, count as the kernel counts them whole, however they are cut.
#[tokio::test]
async fn codes_are_counted_by_run_and_hashed_from_the_first_descent() {
    let ascending: [&[TermCode]; 4] = [&[1, 1, 2], &[2, 5], &[], &[5]];
    assert_eq!(
        counted(&ascending).await,
        (vec![1, 2, 5], vec![2, 2, 2], false)
    );
    let descending = [&ascending[..], &[&[2], &[WIDE, 1]]].concat();
    assert_eq!(
        counted(&descending).await,
        (vec![1, 2, 5, WIDE], vec![3, 3, 2, 1], true)
    );
    assert_eq!(counted(&[]).await, (vec![], vec![], false));

    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let seeded: Vec<TermCode> = std::iter::repeat_with(|| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % 700
    })
    .take(5_000)
    .collect();
    let mut sorted = seeded.clone();
    sorted.sort_unstable();
    for (codes, hashed) in [(seeded, true), (sorted, false)] {
        let (distinct, counts) = columns::value_counts(&codes);
        let mut want: Vec<_> = distinct.iter().zip(counts.iter()).collect();
        want.sort_unstable();
        let (distinct, counts): (Vec<_>, Vec<_>) = want.into_iter().unzip();
        for rows in [1, 7, 5_000] {
            let chunks: Vec<_> = codes.chunks(rows).collect();
            assert_eq!(
                counted(&chunks).await,
                (distinct.clone(), counts.clone(), hashed),
                "{rows} rows a chunk, hashed: {hashed}"
            );
        }
    }
}
