//! A code column's selected rows a piece at a time: what the in-memory keep
//! pass tests (`keep_by_pieces`), and what an in-memory read of an id list
//! past the point cap reads ([`listed_codes`]). A piece is at most
//! [`PIECE_ROWS`] rows of one of the column's chunks; one whose selected
//! rows are dense ([`Piece::decodes`]) has the rows from its first selected
//! row to its last decoded at once, any other has its selected rows read
//! through the column's probe.

use std::ops::Range;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::Buffer;
use vortex_rdf_encoded_search::SortedProbe;

use crate::error::Result;
use crate::observe::observe;
use crate::store::query::planner::rates::{KEEP_DECODE_ROWS_PER_ID, RUN_END_DECODE_ROWS_PER_ID};
use crate::store::schema::{RowId, TermCode};
use crate::store::view::selection::SelectedRows;

/// Rows of one chunk of a column decoded at once: a longer chunk is cut
/// into pieces of this many rows, so the codes decoded at once stay
/// bounded whatever the chunk's length.
pub(crate) const PIECE_ROWS: usize = 1 << 16;

/// Selected rows a piece holds at most for them to be read through the
/// column's probe whatever their density: reading so few costs less than a
/// decode's fixed part (a slice, an execution, a buffer).
const POINT_IDS_PER_PIECE: usize = 16;

/// One piece's selected rows: every row of a stretch, or a run of an
/// ascending id list, each id once.
pub(crate) enum PieceRows<'a> {
    Stretch(Range<usize>),
    Ids(&'a [RowId]),
}

impl<'a> From<SelectedRows<'a>> for PieceRows<'a> {
    /// Every selected row, as one piece's.
    fn from(rows: SelectedRows<'a>) -> Self {
        match rows {
            SelectedRows::Run(run) => PieceRows::Stretch(run),
            SelectedRows::Ids(ids) => PieceRows::Ids(ids.as_slice()),
        }
    }
}

impl PieceRows<'_> {
    /// How many rows are selected.
    pub(crate) fn selected(&self) -> usize {
        match self {
            PieceRows::Stretch(rows) => rows.len(),
            PieceRows::Ids(ids) => ids.len(),
        }
    }

    /// The rows from the first selected to the last, which a decode reads;
    /// empty when none is selected.
    pub(crate) fn span(&self) -> Range<usize> {
        match self {
            PieceRows::Stretch(rows) => rows.clone(),
            PieceRows::Ids(ids) => match (ids.first(), ids.last()) {
                (Some(&first), Some(&last)) => first as usize..last as usize + 1,
                _ => 0..0,
            },
        }
    }

    /// Push the selected rows onto `rows`, in order: the rows a batched
    /// probe read reads ([`SortedProbe::read_at`]).
    pub(crate) fn push_rows(&self, rows: &mut Vec<usize>) {
        match self {
            PieceRows::Stretch(stretch) => rows.extend(stretch.clone()),
            PieceRows::Ids(ids) => rows.extend(ids.iter().map(|&id| id as usize)),
        }
    }

    /// Append the selected rows' codes to `out`, one a selected row, out of
    /// `decoded`, the decoded codes of the rows from `first` on. Ids that
    /// leave no gap, as a window's rows do, are copied as a stretch is.
    fn extend_decoded(&self, out: &mut Vec<TermCode>, decoded: &[TermCode], first: usize) {
        let span = self.span();
        if let PieceRows::Ids(ids) = self
            && ids.len() != span.len()
        {
            out.extend(ids.iter().map(|&id| decoded[id as usize - first]));
            return;
        }
        // Every row of a stretch, or ids as many as their span's rows:
        // ascending and each once, they leave no gap.
        debug_assert!(
            match self {
                PieceRows::Ids(ids) => ids.is_sorted_by(|a, b| a < b),
                PieceRows::Stretch(_) => true,
            },
            "ids ascend, each once"
        );
        out.extend_from_slice(&decoded[span.start - first..span.end - first]);
    }
}

/// A piece of a column's selected rows ([`for_each_piece`]): its rows, and
/// the chunk they lie in.
pub(crate) struct Piece<'c, 'a> {
    rows: PieceRows<'a>,
    chunk: &'c ArrayRef,
    /// The base row the chunk starts at.
    chunk_start: usize,
    /// Rows of span per selected row up to which the piece is decoded
    /// ([`decode_rows_per_id`]).
    rows_per_id: usize,
}

impl<'a> Piece<'_, 'a> {
    /// The piece's selected rows.
    pub(crate) fn rows(&self) -> &PieceRows<'a> {
        &self.rows
    }

    /// The rows from the piece's first selected row to its last.
    pub(crate) fn span(&self) -> Range<usize> {
        self.rows.span()
    }

    /// Whether the piece's span is decoded rather than its selected rows
    /// read through the column's probe ([`decodes_piece`]).
    pub(crate) fn decodes(&self) -> bool {
        decodes_piece(self.rows.selected(), self.span().len(), self.rows_per_id)
    }

    /// The codes of the rows of the piece's [`span`](Self::span), decoded
    /// at once.
    pub(crate) fn decode(&self, ctx: &mut ExecutionCtx) -> Result<PrimitiveArray> {
        let span = self.span();
        let rows = span.start - self.chunk_start..span.end - self.chunk_start;
        Ok(self.chunk.slice(rows)?.execute::<PrimitiveArray>(ctx)?)
    }
}

/// Call `on_piece` for each piece of `column` holding a selected row, in
/// row order: a piece is at most `piece_rows` rows of one of the column's
/// chunks ([`code_chunks`]), the chunk cut into pieces from its start. A
/// chunk wholly before the next selected row is passed over unread, and a
/// chunk's walk starts at the piece holding that row. `rows` are ascending.
///
/// Always inlined, with its caller's `on_piece`: the walk and the tests a
/// keep pass runs at each piece compile as one loop. Left out of line, as
/// the optimizer may leave a generic walk in another codegen unit's
/// company, an in-memory keep pass costs about 4% more.
#[inline(always)]
pub(crate) fn for_each_piece<'a>(
    column: &ArrayRef,
    rows: SelectedRows<'a>,
    piece_rows: usize,
    mut on_piece: impl FnMut(Piece<'_, 'a>) -> Result<()>,
) -> Result<()> {
    // The selected rows: every row of one stretch, or an ascending id list.
    let (stretch, listed) = match rows {
        SelectedRows::Run(run) => (run, None),
        SelectedRows::Ids(ids) => (0..usize::MAX, Some(ids.as_slice())),
    };
    // The first id of `listed` no piece has taken yet.
    let mut next = 0;
    for (chunk_start, chunk) in code_chunks(column) {
        let chunk_end = chunk_start + chunk.len();
        // The first selected row no piece has taken.
        let first = match listed {
            None => stretch.start,
            Some(ids) => match ids.get(next) {
                Some(&id) => id as usize,
                None => break,
            },
        };
        if first >= stretch.end {
            break;
        }
        if first >= chunk_end {
            continue;
        }
        let rows_per_id = decode_rows_per_id(&chunk);
        let from = chunk_start + first.saturating_sub(chunk_start) / piece_rows * piece_rows;
        for start in (from..chunk_end).step_by(piece_rows) {
            if start >= stretch.end || listed.is_some_and(|ids| next == ids.len()) {
                break;
            }
            let end = chunk_end.min(start.saturating_add(piece_rows));
            let rows = match listed {
                None => PieceRows::Stretch(stretch.start.max(start)..stretch.end.min(end)),
                Some(ids) => {
                    let taken = ids[next..].partition_point(|&id| id < end as RowId);
                    next += taken;
                    PieceRows::Ids(&ids[next - taken..next])
                }
            };
            if rows.selected() == 0 {
                continue;
            }
            on_piece(Piece {
                rows,
                chunk: &chunk,
                chunk_start,
                rows_per_id,
            })?;
        }
    }
    Ok(())
}

/// The codes of `column` at `ids` (ascending), a piece of at most
/// `piece_rows` rows at a time ([`for_each_piece`]): a dense piece's rows
/// copied out of its decoded span, every other piece's read through
/// `probe` in one batched read once the walk ends
/// ([`SortedProbe::read_at`]), which does once the work rows near one
/// another share. What an in-memory read of an id list past the point cap
/// reads, where one take would decode the column's chunks whole. `None` for
/// a column not of non-nullable 64-bit codes, which its caller reads its
/// own way, and for ids past the column's rows, which its caller's take
/// reports.
///
/// Never inlined: inlined into [`listed_codes_at`], as a change to the
/// crate's other modules once had the compiler do, its gather ran 13,600
/// more instructions a call (`narrow_keep_range`, resident).
///
/// [`listed_codes_at`]: crate::store::scan::gather::listed_codes_at
#[inline(never)]
pub(crate) fn listed_codes(
    column: &ArrayRef,
    probe: &SortedProbe<'_>,
    ids: &Buffer<RowId>,
    piece_rows: usize,
) -> Result<Option<Buffer<TermCode>>> {
    use vortex_array::VortexSessionExecute as _;

    if !holds_codes(column) {
        return Ok(None);
    }
    let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
    // The codes, a piece's appended as the walk reaches it: a dense piece's
    // copied out of its span, a sparse piece's places zeroed until the
    // probe reads them, so no code is written twice but those.
    let mut codes: Vec<TermCode> = Vec::with_capacity(ids.len());
    // The rows of the pieces read through the probe, at most every id's,
    // and the places their codes take in `codes`, adjacent places joined.
    let mut probed: Vec<usize> = Vec::with_capacity(ids.len());
    let mut places: Vec<Range<usize>> = Vec::new();
    let mut decoded = 0;
    for_each_piece(column, SelectedRows::Ids(ids), piece_rows, |piece| {
        let rows = piece.rows();
        let n = rows.selected();
        let at = codes.len();
        if piece.decodes() {
            let span = piece.decode(&mut ctx)?;
            let first = piece.span().start;
            rows.extend_decoded(&mut codes, span.as_slice::<TermCode>(), first);
            decoded += n;
        } else {
            rows.push_rows(&mut probed);
            codes.resize(at + n, 0);
            match places.last_mut() {
                Some(place) if place.end == at => place.end += n,
                _ => places.push(at..at + n),
            }
        }
        Ok(())
    })?;
    if codes.len() != ids.len() {
        // An id past the column's rows, which no piece holds: the caller's
        // take reports it, where these codes would come back short.
        return Ok(None);
    }
    if probed.len() == codes.len() {
        probe.read_at(&probed, &mut codes);
    } else if !probed.is_empty() {
        let mut reads = vec![0; probed.len()];
        probe.read_at(&probed, &mut reads);
        let mut from = 0;
        for place in places {
            let to = from + place.len();
            codes[place].copy_from_slice(&reads[from..to]);
            from = to;
        }
    }
    observe!(ListedColumnRead {
        rows: ids.len(),
        decoded
    });
    Ok(Some(Buffer::from(codes)))
}

/// Whether `column` holds non-nullable 64-bit codes, the values a listed
/// read writes as they are ([`listed_codes`]).
pub(crate) fn holds_codes(column: &ArrayRef) -> bool {
    matches!(
        column.dtype(),
        DType::Primitive(PType::U64, Nullability::NonNullable)
    )
}

/// Whether a piece with `selected` selected rows among the `span` rows from
/// its first selected row to its last is decoded rather than have its
/// selected rows read through the probe: more than
/// [`POINT_IDS_PER_PIECE`] selected rows, at least one per `rows_per_id`
/// rows of the span ([`decode_rows_per_id`]).
fn decodes_piece(selected: usize, span: usize, rows_per_id: usize) -> bool {
    selected > POINT_IDS_PER_PIECE && selected.saturating_mul(rows_per_id) >= span
}

/// The rows of span per selected row up to which a piece of `chunk` is
/// decoded ([`decodes_piece`]): [`RUN_END_DECODE_ROWS_PER_ID`] for a
/// run-end chunk or a window of one, however deep, as a file's run-end
/// column loads; [`KEEP_DECODE_ROWS_PER_ID`] for any other.
pub(crate) fn decode_rows_per_id(chunk: &ArrayRef) -> usize {
    use vortex::encodings::runend::RunEnd;
    use vortex_array::arrays::Slice;
    use vortex_array::arrays::slice::SliceSlots;

    // Through every window, as the probe resolves one.
    let mut leaf = chunk;
    while let Some(child) = leaf
        .as_opt::<Slice>()
        .and_then(|window| window.slots().get(SliceSlots::CHILD)?.as_ref())
    {
        leaf = child;
    }
    if leaf.is::<RunEnd>() {
        RUN_END_DECODE_ROWS_PER_ID
    } else {
        KEEP_DECODE_ROWS_PER_ID
    }
}

/// A code column's chunks, each beside the base row it starts at: a chunked
/// array's own chunks, any other array as one chunk. A `vortex.shared`
/// wrapper is looked through to the array it holds, so a piece decoded from
/// it never fills the wrapper's cache, which would keep the whole column
/// decoded for the base's lifetime.
pub(crate) fn code_chunks(column: &ArrayRef) -> Vec<(usize, ArrayRef)> {
    use vortex_array::arrays::Chunked;
    use vortex_array::arrays::chunked::ChunkedArrayExt as _;
    use vortex_layout::arrays::shared::{Shared, SharedArrayExt as _};

    let source = match column.as_opt::<Shared>() {
        Some(shared) => shared.current_array_ref().clone(),
        None => column.clone(),
    };
    if !source.is::<Chunked>() {
        return vec![(0, source)];
    }
    let chunked = source.as_::<Chunked>();
    let offsets = chunked.chunk_offset_values();
    (0..chunked.nchunks())
        .map(|i| (offsets[i], chunked.chunk(i).clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    use vortex::encodings::runend::RunEnd;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::{IntoArray as _, VortexSessionExecute as _};
    use vortex_buffer::Buffer;

    use crate::observe::{Event, Recorder};
    use crate::store::array::chunked_or_single;
    use crate::store::schema::TermCode;

    const ROWS: usize = 6_000;
    const CHUNK_ROWS: usize = 2_000;

    /// A 6,000-row code column in 2,000-row chunks, its second chunk
    /// run-end encoded: the codes ascend in runs of three rows.
    fn column() -> ArrayRef {
        let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
        let chunks = (0..ROWS / CHUNK_ROWS)
            .map(|k| {
                let codes = (k * CHUNK_ROWS..(k + 1) * CHUNK_ROWS).map(|i| (i / 3) as TermCode);
                let chunk = PrimitiveArray::from_iter(codes).into_array();
                if k == 1 {
                    RunEnd::encode(chunk, &mut ctx).unwrap().into_array()
                } else {
                    chunk
                }
            })
            .collect();
        chunked_or_single(
            chunks,
            DType::Primitive(PType::U64, Nullability::NonNullable),
        )
        .unwrap()
    }

    /// The pieces the walk cuts `rows` of `column` into, each as its
    /// selected rows beside its span.
    fn pieces(
        column: &ArrayRef,
        rows: SelectedRows<'_>,
        piece_rows: usize,
    ) -> Vec<(Vec<usize>, Range<usize>)> {
        let mut pieces = Vec::new();
        for_each_piece(column, rows, piece_rows, |piece| {
            let mut rows = Vec::new();
            piece.rows().push_rows(&mut rows);
            pieces.push((rows, piece.span()));
            Ok(())
        })
        .unwrap();
        pieces
    }

    /// A piece is decoded past sixteen selected rows, at one or more per
    /// sixteen rows of its span, or per eight of a run-end piece's.
    #[test]
    fn dense_pieces_are_decoded() {
        let other = KEEP_DECODE_ROWS_PER_ID;
        assert!(!decodes_piece(16, 16, other));
        assert!(decodes_piece(17, 17, other));
        assert!(decodes_piece(17, 272, other));
        assert!(!decodes_piece(17, 273, other));
        assert!(decodes_piece(4_096, PIECE_ROWS, other));
        assert!(!decodes_piece(4_095, PIECE_ROWS, other));
        let run_end = RUN_END_DECODE_ROWS_PER_ID;
        assert!(!decodes_piece(16, 16, run_end));
        assert!(decodes_piece(17, 136, run_end));
        assert!(!decodes_piece(17, 137, run_end));
        assert!(decodes_piece(8_192, PIECE_ROWS, run_end));
        assert!(!decodes_piece(8_191, PIECE_ROWS, run_end));
    }

    /// The pieces hold the selected rows in order, each at least one, each
    /// spanning from its first row to its last inside one chunk and one
    /// window of `piece_rows` rows cut from the chunk's start: for a run
    /// across chunks, ids spread over every chunk, and ids in the last
    /// chunk alone, the chunks before it skipped.
    #[test]
    fn pieces_cover_the_selected_rows_in_order() {
        let column = column();
        let spread: Buffer<RowId> = (0..ROWS as RowId).step_by(23).collect();
        let last: Buffer<RowId> = (4_700..4_900).chain(5_990..6_000).collect();
        let listed = |ids: &Buffer<RowId>| ids.iter().map(|&id| id as usize).collect();
        let cases: [(&str, SelectedRows<'_>, Vec<usize>); 3] = [
            (
                "run",
                SelectedRows::Run(1_900..4_100),
                (1_900..4_100).collect(),
            ),
            ("spread", SelectedRows::Ids(&spread), listed(&spread)),
            ("last chunk", SelectedRows::Ids(&last), listed(&last)),
        ];
        for (name, rows, want) in cases {
            let pieces = pieces(&column, rows, 500);
            let got: Vec<usize> = pieces.iter().flat_map(|(rows, _)| rows.clone()).collect();
            assert_eq!(got, want, "{name}");
            for (rows, span) in &pieces {
                let (first, last) = (rows[0], rows[rows.len() - 1]);
                assert_eq!(*span, first..last + 1, "{name}");
                let chunk_start = first / CHUNK_ROWS * CHUNK_ROWS;
                let window = chunk_start + (first - chunk_start) / 500 * 500;
                assert!(span.end <= window + 500, "{name}: {span:?} crosses a piece");
            }
        }
        assert_eq!(pieces(&column, SelectedRows::Ids(&last), 500).len(), 2);
    }

    /// A piece the walk decodes reads the codes of its span, in a plain
    /// chunk and in a run-end one.
    #[test]
    fn a_piece_decodes_its_span() {
        let column = column();
        let ids: Buffer<RowId> = (1_000..1_400).chain(2_100..2_600).collect();
        let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
        let mut decoded = 0;
        for_each_piece(&column, SelectedRows::Ids(&ids), 500, |piece| {
            assert!(piece.decodes(), "{:?}", piece.span());
            let codes = piece.decode(&mut ctx)?;
            let want: Vec<TermCode> = piece.span().map(|i| (i / 3) as TermCode).collect();
            assert_eq!(codes.as_slice::<TermCode>(), want.as_slice());
            decoded += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(decoded, 3);
    }

    /// A decoded piece's selected rows take their codes out of its span,
    /// whose first row need not be the column's: every row of a stretch,
    /// ids that leave no gap (copied whole), and ids with gaps.
    #[test]
    fn a_decoded_piece_appends_its_rows_codes() {
        // The span 100..110, decoded.
        let decoded: Vec<TermCode> = (100..110).map(|row| 10 * row).collect();
        let gapless: [RowId; 4] = [103, 104, 105, 106];
        let gapped: [RowId; 4] = [100, 102, 103, 109];
        let cases: [(&str, PieceRows<'_>, Vec<TermCode>); 3] = [
            (
                "stretch",
                PieceRows::Stretch(101..104),
                vec![1_010, 1_020, 1_030],
            ),
            (
                "gapless",
                PieceRows::Ids(&gapless),
                vec![1_030, 1_040, 1_050, 1_060],
            ),
            (
                "gapped",
                PieceRows::Ids(&gapped),
                vec![1_000, 1_020, 1_030, 1_090],
            ),
        ];
        for (name, rows, want) in cases {
            let mut out = vec![7];
            rows.extend_decoded(&mut out, &decoded, 100);
            assert_eq!(out[0], 7, "{name}");
            assert_eq!(out[1..], want[..], "{name}");
        }
    }

    /// The codes `column()` holds at `ids`.
    fn codes_at(ids: &[RowId]) -> Vec<TermCode> {
        ids.iter().map(|&id| id / 3).collect()
    }

    /// [`listed_codes`] at `ids` of `column()`, through its probe, in
    /// 500-row pieces, beside the column reads it records, each as its rows
    /// and the rows of them decoded.
    fn listed(ids: &Buffer<RowId>) -> (Vec<TermCode>, Vec<(usize, usize)>) {
        let column = column();
        let probe = SortedProbe::resolve(&column).expect("the column has a probe");
        let rec = Recorder::start();
        let codes = listed_codes(&column, &probe, ids, 500)
            .unwrap()
            .expect("a code column is read");
        let reads = rec.picked(|event| match event {
            Event::ListedColumnRead { rows, decoded } => Some((*rows, *decoded)),
            _ => None,
        });
        (codes.to_vec(), reads)
    }

    /// A listed read gives each id's code, in order: a dense piece's out of
    /// its decoded span, every other piece's through the probe. Dense ids,
    /// sparse ids, and sparse pieces on either side of a dense run-end
    /// piece, whose rows land in their own places.
    #[test]
    fn listed_codes_match_the_column() {
        let dense: Buffer<RowId> = (0..1_000).filter(|i| i % 8 != 7).collect();
        let sparse: Buffer<RowId> = (0..ROWS as RowId).step_by(101).collect();
        let mixed: Buffer<RowId> = (0..2_000)
            .step_by(101)
            .chain(2_100..2_400)
            .chain((4_000..6_000).step_by(101))
            .collect();
        let cases = [
            ("dense", &dense, dense.len()),
            ("sparse", &sparse, 0),
            ("mixed", &mixed, 300),
        ];
        for (name, ids, decoded) in cases {
            let (codes, reads) = listed(ids);
            assert_eq!(codes, codes_at(ids), "{name}");
            assert_eq!(reads, vec![(ids.len(), decoded)], "{name}");
        }
    }

    /// Ids past the column's rows, which no piece holds, are not read: the
    /// caller's take reports them, where a listed read would come back
    /// short. A sparse list and a dense one, each ending past the column.
    #[test]
    fn listed_codes_decline_ids_past_the_column() {
        let column = column();
        let probe = SortedProbe::resolve(&column).expect("the column has a probe");
        let sparse: Buffer<RowId> = (0..ROWS as RowId)
            .step_by(101)
            .chain([ROWS as RowId])
            .collect();
        let dense: Buffer<RowId> = (5_500..ROWS as RowId + 3).collect();
        for (name, ids) in [("sparse", &sparse), ("dense", &dense)] {
            let rec = Recorder::start();
            let codes = listed_codes(&column, &probe, ids, 500).unwrap();
            assert!(
                codes.is_none(),
                "{name}: {:?} codes",
                codes.map(|c| c.len())
            );
            let read = |event: &Event| matches!(event, Event::ListedColumnRead { .. });
            assert_eq!(rec.count_where(read), 0, "{name}");
        }
    }

    /// A column narrower than a code's 64 bits is not read: its caller
    /// takes it instead.
    #[test]
    fn listed_codes_decline_a_narrow_column() {
        let column = PrimitiveArray::from_iter((0..1_000u32).map(|i| i / 3)).into_array();
        let probe = SortedProbe::resolve(&column).expect("the column has a probe");
        let ids: Buffer<RowId> = (0..1_000).step_by(3).collect();
        let rec = Recorder::start();
        assert!(listed_codes(&column, &probe, &ids, 500).unwrap().is_none());
        let read = |event: &Event| matches!(event, Event::ListedColumnRead { .. });
        assert_eq!(rec.count_where(read), 0);
    }
}
