//! Dictionary nodes ([`DictNode`]): a column stored as codes into a list of
//! values. A read takes the codes, then resolves them through the values
//! ([`resolve_values`]); an equality search maps the needle to its code
//! once where the values are few ([`DictNode::eq_by_code`]).

use crate::bitpacked;
use crate::node::{Chunk, FL_CHUNK, Node};
use crate::runend::RunEndNode;
use crate::search::{EqSink, partition};
use std::ops::Range;

/// The widest range of values a dictionary read decodes onto the stack in
/// one block, whatever the order of its codes ([`resolve_compressed_values`]).
const DICT_BLOCK: usize = 256;

/// The fewest rows ascending codes average for each value their range
/// spans for a dictionary read to read one value a run of equal codes and
/// fill the run with it ([`resolve_runs`]), as a read of a sorted index
/// column across a set's or a range's runs meets them: fewer, and the codes
/// are resolved as before. Measured with reads of 1,024, 8,192 and 65,536
/// rows over values bit-packed in 7 bits, in runs of 8 to 1,024 rows over
/// every value or every fourth: the fill cost less than decoding the
/// codes' range or walking them from runs of about 48 rows on, at every
/// read size, and about half as much over runs of 1,024 rows; over runs of
/// 16 rows it cost up to twice as much.
const DICT_RUN_ROWS: usize = 64;

/// The fewest codes the ascending pieces of a dictionary read's codes
/// average for the read to be walked a piece at a time
/// ([`resolve_compressed_values`]): below it, codes are taken to be in no
/// order.
const DICT_PIECE_MIN: usize = 64;

/// What walking the ascending pieces of a dictionary read's codes costs
/// per row, in the values a decode of their range takes as long to read
/// ([`Codes::ascending_pieces`]), beside the values the pieces span and
/// [`DICT_WALK_STRETCH`] for each stretch of them read at once. Measured
/// with 8,192-row reads over 65,536 values bit-packed in 18 bits: pieces of
/// 64 to 2,048 codes, each spread over a quarter of, as many as, or four
/// times as many values as it has codes, their range from 1,024 values to
/// the whole dictionary.
const DICT_WALK_ROW: usize = 1;

/// The most values a walk over ascending codes decodes per code
/// ([`Codes::ascending_pieces`]): each part of a walk reads at most its
/// FastLanes chunk of values, and reads the values at its codes up to
/// [`bitpacked::PART_MAX`] of them.
const DICT_WALK_SPREAD: usize = FL_CHUNK / bitpacked::PART_MAX;

/// What walking each stretch of a dictionary read's codes read at once
/// costs, beside its rows and the values it spans ([`DICT_WALK_ROW`]).
const DICT_WALK_STRETCH: usize = 256;

/// How many times its rows the range of a dictionary read's codes may span
/// for that range of values to be decoded into one buffer, where the codes
/// are not walked ([`resolve_compressed_values`]): wider, the read groups
/// its codes by the chunk of values they fall in instead.
const DICT_TABLE_ROWS: usize = 8;

/// The most values a dictionary read decodes into one buffer
/// ([`resolve_compressed_values`]): 512 KiB of `u64`s.
const DICT_TABLE_MAX: usize = 65_536;

/// `value_at(i) = values.value_at(codes.value_at(i))`. Dictionary values
/// are not order-preserving, so bounds searches probe the composed logical
/// values rather than the values child.
pub(crate) struct DictNode<'a> {
    codes: Box<Node<'a>>,
    values: Box<Node<'a>>,
}

impl<'a> DictNode<'a> {
    pub(crate) fn new(codes: Node<'a>, values: Node<'a>) -> Self {
        Self {
            codes: Box::new(codes),
            values: Box::new(values),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.codes.len()
    }

    /// Exact value at `i`; requires `i < self.len()` but no sortedness.
    pub(crate) fn value_at(&self, i: usize) -> u64 {
        // A writer leaves every code below the values' length, so it fits a
        // `usize`. A load checks no code against the values: one past them
        // reads a wrong value or panics, never past their buffers.
        self.values.value_at(self.codes.value_at(i) as usize)
    }

    /// The values at `start..start + out.len()`: the codes' range read whole,
    /// then resolved.
    pub(crate) fn read_into(&self, start: usize, out: &mut [u64]) {
        self.codes.read_into(start, out);
        resolve_values(&self.values, out);
    }

    /// The values at `start..start + len`, appended to `out`: the codes'
    /// range appended whole ([`Node::extend_into`]), then resolved where
    /// they lie.
    pub(crate) fn extend_into(&self, start: usize, len: usize, out: &mut Vec<u64>) {
        let at = out.len();
        self.codes.extend_into(start, len, out);
        resolve_values(&self.values, &mut out[at..]);
    }

    /// Whether [`Self::extend_into`] appends as it reads, none zeroed
    /// first: where the codes do.
    pub(crate) fn extends_unzeroed(&self) -> bool {
        self.codes.extends_unzeroed()
    }

    /// The values at ascending `indices`, each shifted by `base_offset`, into
    /// `out`: the codes read in one batch, then resolved.
    pub(crate) fn read_indices_into(&self, indices: &[usize], base_offset: usize, out: &mut [u64]) {
        self.codes.read_indices_into(indices, base_offset, out);
        resolve_values(&self.values, out);
    }

    /// The values at `start..start + len` equal to `needle`, into `sink` as
    /// [`Node::eq_into`] finds them, by searching the codes for the needle's
    /// code: found once by the same search over the values, when they number
    /// no more than the window. `false` when the window must be read
    /// instead: a larger dictionary would search more values than the window
    /// holds, and a needle under several codes would interleave its codes'
    /// offsets.
    pub(crate) fn eq_by_code<S: EqSink>(
        &self,
        start: usize,
        len: usize,
        needle: u64,
        base: usize,
        sink: &mut S,
    ) -> bool {
        if self.values.len() > len {
            return false;
        }
        let mut code = CodeOf::None;
        self.values
            .eq_into(0, self.values.len(), needle, 0, &mut code);
        match code {
            CodeOf::None => true,
            CodeOf::One(code) => {
                self.codes.eq_into(start, len, code as u64, base, sink);
                true
            }
            CodeOf::Several => false,
        }
    }

    /// The codes as runs, with the dictionary value each code names: a
    /// column whose codes are stored as runs is searched run by run, each
    /// run's value read through the dictionary ([`RunEndNode::bounds`]).
    /// `None` for codes of any other shape.
    pub(crate) fn runs(&self) -> Option<(&RunEndNode<'a>, impl Fn(u64) -> u64 + '_)> {
        let Node::RunEnd(runs) = &*self.codes else {
            return None;
        };
        // A code fits a `usize`, as in `value_at`.
        Some((runs, |code: u64| self.values.value_at(code as usize)))
    }

    /// The codes' chunks, as a column read into memory from a file of
    /// several chunks holds them, with the dictionary value each code names:
    /// a column whose codes are chunked is searched chunk by chunk, each
    /// value read through the dictionary ([`Node::bounds_in`]). `None` for
    /// codes held whole.
    pub(crate) fn chunked_codes(&self) -> Option<(&[Chunk<'a>], impl Fn(u64) -> u64 + '_)> {
        let Node::Chunked { chunks, .. } = &*self.codes else {
            return None;
        };
        Some((chunks.as_slice(), |code: u64| {
            self.values.value_at(code as usize)
        }))
    }

    /// First index whose value is `>= needle`; requires ascending order.
    /// Codes stored as runs are searched by their runs, each run's value
    /// read through the dictionary ([`RunEndNode::lower_bound_by`]): a
    /// bisection of the composed values, as codes of any other shape take,
    /// would find each probed position's run in the codes' run ends again.
    pub(crate) fn lower_bound(&self, needle: u64) -> usize {
        if let Some((runs, value_of)) = self.runs() {
            return runs.lower_bound_by(needle, value_of);
        }
        let (codes, values) = (&*self.codes, &*self.values);
        partition(codes.len(), |i| {
            values.value_at(codes.value_at(i) as usize) < needle
        })
    }

    pub(crate) fn collect_kinds(&self, out: &mut Vec<crate::NodeKind>) {
        out.push(crate::NodeKind::Dict);
        self.codes.collect_kinds(out);
        self.values.collect_kinds(out);
    }
}

/// The codes a dictionary holds a needle under, as an equality search over
/// its values finds them: none, one, or several.
enum CodeOf {
    None,
    One(usize),
    Several,
}

impl CodeOf {
    fn add(&mut self, code: usize) {
        *self = match self {
            CodeOf::None => CodeOf::One(code),
            _ => CodeOf::Several,
        };
    }
}

impl EqSink for CodeOf {
    fn run(&mut self, codes: Range<usize>) {
        // Two codes settle it.
        for code in codes.take(2) {
            self.add(code);
        }
    }

    fn matching<T: Copy + PartialEq>(&mut self, at: usize, values: &[T], needle: T) {
        for (k, _) in values.iter().enumerate().filter(|&(_, &v)| v == needle) {
            self.add(at + k);
        }
    }
}

/// Resolve dictionary codes stored in place in `out` through `values`:
/// primitive values are read where they are, without the node's dispatch on
/// every code, a frame of reference adds its reference to its child's
/// values, and compressed values are decoded over the range of codes `out`
/// holds ([`resolve_compressed_values`]).
fn resolve_values(values: &Node<'_>, out: &mut [u64]) {
    match values {
        Node::Primitive(w) => {
            for o in out.iter_mut() {
                *o = w.get(*o as usize);
            }
        }
        Node::Constant { value, .. } => out.fill(*value),
        Node::FoR { reference, child } => {
            resolve_values(child, out);
            for o in out.iter_mut() {
                *o = reference.saturating_add(*o);
            }
        }
        _ => resolve_compressed_values(values, out),
    }
}

/// [`resolve_values`] over compressed values, decoding only the values the
/// codes `out` holds need:
///
/// - codes that ascend in runs averaging at least [`DICT_RUN_ROWS`] rows
///   for each value their range spans read each run's value once
///   ([`resolve_runs`]);
/// - codes in any order over at most [`DICT_BLOCK`] values have that range
///   decoded once onto the stack;
/// - codes that ascend, as a sorted index column's do, are walked a
///   FastLanes chunk of values at a time ([`resolve_ascending`]);
/// - codes that ascend in pieces, as a read across a few runs of a sorted
///   index meets them, are walked a piece at a time ([`resolve_pieces`])
///   where that costs less than decoding their range
///   ([`Codes::ascending_pieces`]);
/// - other codes, over at most [`DICT_TABLE_ROWS`] times as many values as
///   `out` has rows and at most [`DICT_TABLE_MAX`], have that range decoded
///   once into one buffer;
/// - codes wider still are grouped by the chunk of values they fall in
///   ([`resolve_by_chunk`]), unless their range spans more chunks than `out`
///   has rows, when each code's value is read on its own.
fn resolve_compressed_values(values: &Node<'_>, out: &mut [u64]) {
    let Some(codes) = Codes::of(out) else {
        return;
    };
    let rows = out.len();
    let range = codes.high - codes.low + 1;
    if matches!(codes.order, Order::Ascending) && range.saturating_mul(DICT_RUN_ROWS) <= rows {
        resolve_runs(values, out);
    } else if range <= DICT_BLOCK {
        resolve_block(values, out, codes.low, range);
    } else if matches!(codes.order, Order::Ascending) {
        resolve_ascending(values, out, &mut Walk::new());
    } else if matches!(codes.order, Order::Pieces { walk_cost } if walk_cost < range) {
        resolve_pieces(values, out);
    } else if range <= rows.saturating_mul(DICT_TABLE_ROWS) && range <= DICT_TABLE_MAX {
        let mut table = vec![0u64; range];
        values.read_into(codes.low, &mut table);
        for o in out.iter_mut() {
            *o = table[*o as usize - codes.low];
        }
    } else {
        let first = codes.low / FL_CHUNK;
        let chunks = codes.high / FL_CHUNK - first + 1;
        if chunks <= rows && u32::try_from(rows).is_ok() {
            resolve_by_chunk(values, out, first, chunks);
        } else {
            for o in out.iter_mut() {
                *o = values.value_at(*o as usize);
            }
        }
    }
}

/// [`resolve_values`] over ascending codes `out`: each run of equal codes
/// filled with its code's value, read once.
fn resolve_runs(values: &Node<'_>, out: &mut [u64]) {
    let mut at = 0;
    while at < out.len() {
        let code = out[at];
        let end = at + run_len(&out[at..], code);
        out[at..end].fill(values.value_at(code as usize));
        at = end;
    }
}

/// How many rows the run of `code` that ascending `codes` start with
/// holds, found by galloping: strides doubled until one lands past the
/// run, then the last one bisected. The search takes as many steps as the
/// run is long in bits, however long the read.
fn run_len(codes: &[u64], code: u64) -> usize {
    let mut past = 1;
    while past < codes.len() && codes[past] == code {
        past *= 2;
    }
    let within = past / 2;
    within + codes[within..past.min(codes.len())].partition_point(|&c| c == code)
}

/// How a dictionary read's codes run ([`resolve_compressed_values`]): their
/// lowest and highest, and in what order.
struct Codes {
    low: usize,
    high: usize,
    order: Order,
}

/// The order of a dictionary read's codes ([`Codes`]).
enum Order {
    /// They ascend.
    Ascending,
    /// They ascend in pieces averaging at least [`DICT_PIECE_MIN`] codes,
    /// and walking them costs `walk_cost`, in the values a decode of their
    /// range takes as long to read ([`Codes::ascending_pieces`]).
    Pieces { walk_cost: usize },
    /// They follow no order a read walks.
    Unordered,
}

impl Codes {
    /// How `codes` run; `None` when there are none. A code fits a `usize`,
    /// as in [`DictNode::value_at`]. The sortedness check stops at the first
    /// descent and the pieces' pass at the descent too many, ahead of the
    /// pass over every code, whose 64-bit minimum and maximum do not
    /// vectorize.
    fn of(codes: &[u64]) -> Option<Self> {
        let (&first, &last) = (codes.first()?, codes.last()?);
        let (first, last) = (first as usize, last as usize);
        if codes.is_sorted() {
            return Some(Self {
                low: first,
                high: last,
                order: Order::Ascending,
            });
        }
        if let Some(pieces) = Self::ascending_pieces(codes, first, last) {
            return Some(pieces);
        }
        let (mut low, mut high) = (first, first);
        for &code in codes {
            low = low.min(code as usize);
            high = high.max(code as usize);
        }
        Some(Self {
            low,
            high,
            order: Order::Unordered,
        })
    }

    /// How `codes`, from `first` to `last`, ascend in pieces: `None` past
    /// one piece per [`DICT_PIECE_MIN`] codes. Each piece ascends, so its
    /// first and last codes bound it, and the pass looks at those alone.
    ///
    /// The walk's cost counts the stretches a walk reads each at once: the
    /// pieces, split where two codes in a row lie a FastLanes chunk of
    /// values or more apart, which a walk passes over without reading. It is
    /// about one value per row ([`DICT_WALK_ROW`]), the values each stretch
    /// spans up to [`DICT_WALK_SPREAD`] per code, and [`DICT_WALK_STRETCH`]
    /// per stretch. One subtraction finds both a descent and a gap.
    fn ascending_pieces(codes: &[u64], first: usize, last: usize) -> Option<Self> {
        let most = codes.len() / DICT_PIECE_MIN;
        let (mut low, mut high, mut pieces) = (first, last, 1);
        let stretch = |from: usize, to: usize, codes: usize| {
            (to - from + 1)
                .min(codes.saturating_mul(DICT_WALK_SPREAD))
                .saturating_add(DICT_WALK_STRETCH)
        };
        let mut walk_cost = codes.len().saturating_mul(DICT_WALK_ROW);
        let (mut stretch_first, mut stretch_start) = (first, 0);
        for (i, pair) in codes.windows(2).enumerate() {
            if pair[1].wrapping_sub(pair[0]) >= FL_CHUNK as u64 {
                let (end, start) = (pair[0] as usize, pair[1] as usize);
                if start < end {
                    if pieces >= most {
                        return None;
                    }
                    pieces += 1;
                    high = high.max(end);
                    low = low.min(start);
                }
                walk_cost =
                    walk_cost.saturating_add(stretch(stretch_first, end, i + 1 - stretch_start));
                (stretch_first, stretch_start) = (start, i + 1);
            }
        }
        walk_cost =
            walk_cost.saturating_add(stretch(stretch_first, last, codes.len() - stretch_start));
        Some(Self {
            low,
            high,
            order: Order::Pieces { walk_cost },
        })
    }
}

/// [`resolve_values`] over compressed values for codes within `low..low +
/// range`, at most [`DICT_BLOCK`] values: the range decoded once onto the
/// stack.
fn resolve_block(values: &Node<'_>, out: &mut [u64], low: usize, range: usize) {
    let mut block = [0u64; DICT_BLOCK];
    let block = &mut block[..range];
    values.read_into(low, block);
    for o in out.iter_mut() {
        *o = block[*o as usize - low];
    }
}

/// The buffers a walk over ascending codes ([`resolve_ascending`]) reuses
/// from one part of them to the next, and from one piece to the next: the
/// positions of a part's codes, and the values a part's codes span, made
/// when a part first reads its span.
struct Walk {
    positions: [usize; bitpacked::PART_MAX],
    span: Option<[u64; FL_CHUNK]>,
}

impl Walk {
    fn new() -> Self {
        Self {
            positions: [0; bitpacked::PART_MAX],
            span: None,
        }
    }
}

/// [`resolve_values`] over compressed values for ascending codes, with no
/// allocation. The codes that fall in one FastLanes chunk of the values, which
/// follow one another, form a part, and a part is read at once: the values
/// its codes span, where they number no more than its codes (codes that
/// repeat) or more than the bit-packed read rule unpacks at their positions
/// ([`bitpacked::PART_MAX`]), and otherwise the values at its codes. Either
/// read follows the values' own read rule (for bit-packed values, one by
/// one, at their positions, or the whole chunk), so no part decodes more
/// than its chunk.
fn resolve_ascending(values: &Node<'_>, out: &mut [u64], walk: &mut Walk) {
    let mut i = 0;
    while i < out.len() {
        let chunk_end = (out[i] as usize / FL_CHUNK + 1) * FL_CHUNK;
        let part = i..i + out[i..].partition_point(|&code| (code as usize) < chunk_end);
        i = part.end;
        let part = &mut out[part];
        let (low, high) = (part[0] as usize, part[part.len() - 1] as usize);
        let span = high - low + 1;
        if span <= part.len() || part.len() > bitpacked::PART_MAX {
            // Zeroed only for the first part that reads its span.
            let block = match &mut walk.span {
                Some(block) => block,
                none => none.insert([0; FL_CHUNK]),
            };
            let block = &mut block[..span];
            values.read_into(low, block);
            for o in part.iter_mut() {
                *o = block[*o as usize - low];
            }
        } else {
            let positions = &mut walk.positions[..part.len()];
            for (position, &code) in positions.iter_mut().zip(part.iter()) {
                *position = code as usize;
            }
            values.read_indices_into(positions, 0, part);
        }
    }
}

/// [`resolve_values`] over compressed values for codes that ascend in
/// pieces, as a read across a few runs of a sorted index meets them: each
/// piece walked as [`resolve_ascending`] walks ascending codes, the walk's
/// buffers shared.
fn resolve_pieces(values: &Node<'_>, out: &mut [u64]) {
    let mut walk = Walk::new();
    let mut rest = out;
    while !rest.is_empty() {
        let len = rest
            .windows(2)
            .position(|pair| pair[1] < pair[0])
            .map_or(rest.len(), |at| at + 1);
        let (piece, tail) = std::mem::take(&mut rest).split_at_mut(len);
        resolve_ascending(values, piece, &mut walk);
        rest = tail;
    }
}

/// [`resolve_values`] over compressed values for codes in no order that
/// span `chunks` FastLanes chunks of the values from chunk `first`: the rows
/// grouped by the chunk their code falls in (a counting sort, the read's one
/// allocation), then each chunk read once, its codes resolved one by one up
/// to the bit-packed read rule's one-by-one limit
/// ([`bitpacked::UNPACK_ONE_BY_ONE`]) and from the whole chunk unpacked past
/// it. Requires at most `u32::MAX` rows.
fn resolve_by_chunk(values: &Node<'_>, out: &mut [u64], first: usize, chunks: usize) {
    let rows = out.len();
    let chunk_of = |code: u64| code as usize / FL_CHUNK - first;
    // `bounds[c]` counts chunk `c`'s rows, then (summed) ends them in
    // `by_chunk`; filling `by_chunk` backwards leaves it at their start.
    let mut scratch = vec![0u32; chunks + rows];
    let (bounds, by_chunk) = scratch.split_at_mut(chunks);
    for &code in out.iter() {
        bounds[chunk_of(code)] += 1;
    }
    let mut end = 0;
    for bound in bounds.iter_mut() {
        end += *bound;
        *bound = end;
    }
    for (row, &code) in out.iter().enumerate().rev() {
        let bound = &mut bounds[chunk_of(code)];
        *bound -= 1;
        // At most `u32::MAX` rows, as required.
        by_chunk[*bound as usize] = row as u32;
    }
    let mut chunk = [0u64; FL_CHUNK];
    for c in 0..chunks {
        let end = bounds.get(c + 1).map_or(rows, |&end| end as usize);
        let in_chunk = &by_chunk[bounds[c] as usize..end];
        if in_chunk.len() <= bitpacked::UNPACK_ONE_BY_ONE {
            for &row in in_chunk {
                let o = &mut out[row as usize];
                *o = values.value_at(*o as usize);
            }
            continue;
        }
        let start = (first + c) * FL_CHUNK;
        let len = (start + FL_CHUNK).min(values.len()) - start;
        values.read_into(start, &mut chunk[..len]);
        for &row in in_chunk {
            let o = &mut out[row as usize];
            *o = chunk[*o as usize % FL_CHUNK];
        }
    }
}

#[cfg(test)]
mod tests;
