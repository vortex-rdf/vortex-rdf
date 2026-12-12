//! A match's rows spelled as N-Triples strings for Python, in two phases,
//! because Python objects cannot be built while detached from the
//! interpreter: [`spell`] runs GIL-released and decodes code columns, each
//! distinct term once into one buffer ([`PackedTerms`]) with each position's
//! index into them; with the GIL retaken, [`Spelled`] builds one Python
//! string per distinct term and shares it with every position holding it.
//! Rows the store already decoded to shared terms are spelled with the GIL
//! held, one string per shared term.

use std::ops::Range;
use std::sync::Arc;

use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use pyo3::prelude::*;
use pyo3::types::PyString;
use rustc_hash::FxHashMap;
use vortex_buffer::Buffer;
use vortex_rdf_core::{
    DictReader, QuadColumn, QuadRows, QuadRowsStream, SharedQuad, TermCode,
    VortexRdfError as CoreError, distinct_codes,
};

/// Bytes of text a [`PackedTerms`] reserves per term up front: a short IRI
/// or literal is longer, so the buffer grows only a few times.
const PACKED_TEXT_PER_TERM: usize = 32;

/// The most a [`PackedTerms`] reserves up front however many terms it is
/// sized for. The buffer grows from there as terms are written, so a batch
/// of mostly out-of-range codes does not reserve text it never fills.
const PACKED_TEXT_RESERVE_MAX: usize = 1 << 20;

/// Terms packed into one buffer, indexed: a term is a range of `text`, and
/// an index holding none (an out-of-range code) has no range. Indices are
/// filled in any order ([`Self::set`]).
pub(crate) struct PackedTerms {
    text: String,
    ranges: Vec<Option<Range<usize>>>,
}

impl PackedTerms {
    /// `len` indices, none holding a term yet.
    pub(crate) fn new(len: usize) -> Self {
        let reserve = len
            .saturating_mul(PACKED_TEXT_PER_TERM)
            .min(PACKED_TEXT_RESERVE_MAX);
        Self {
            text: String::with_capacity(reserve),
            ranges: vec![None; len],
        }
    }

    /// Store index `i`'s term, copying its bytes into `text`.
    pub(crate) fn set(&mut self, i: usize, term: Option<&str>) {
        self.ranges[i] = term.map(|term| {
            let start = self.text.len();
            self.text.push_str(term);
            start..self.text.len()
        });
    }

    pub(crate) fn len(&self) -> usize {
        self.ranges.len()
    }

    pub(crate) fn get(&self, i: usize) -> Option<&str> {
        self.ranges[i].clone().map(|range| &self.text[range])
    }
}

/// One row of `VortexRdfStore.get_quads`: subject, predicate, object, graph.
/// Held as `Py<PyString>` so a term repeated down a column is one Python
/// object shared by every row that uses it.
pub(crate) type PyQuad = (Py<PyString>, Py<PyString>, Py<PyString>, Py<PyString>);

/// A match's rows read ([`spell`]), ready to become Python strings.
pub(crate) enum Spelled {
    /// Code columns decoded GIL-released: each distinct term once, and for
    /// each column read each row's index into them. Every index holds a
    /// term: [`spell`] refuses a code outside the dictionary.
    Codes {
        terms: PackedTerms,
        columns: Vec<Vec<usize>>,
        /// For each term, the positions holding it.
        uses: Vec<usize>,
    },
    /// Rows decoded to shared terms, and the columns read from them.
    Terms {
        quads: Vec<SharedQuad>,
        columns: Vec<QuadColumn>,
    },
}

impl Spelled {
    fn codes(terms: PackedTerms, columns: Vec<Vec<usize>>) -> Self {
        let mut uses = vec![0; terms.len()];
        for &i in columns.iter().flatten() {
            uses[i] += 1;
        }
        Spelled::Codes {
            terms,
            columns,
            uses,
        }
    }

    /// The columns as Python strings, in the order read: one string per
    /// distinct term, shared by every position holding it.
    pub(crate) fn into_columns(self, py: Python<'_>) -> Vec<Vec<Py<PyString>>> {
        match self {
            Spelled::Codes {
                terms,
                columns,
                uses,
            } => {
                let mut strings = Strings::new(py, &terms, uses);
                columns
                    .iter()
                    .map(|column| column.iter().map(|&i| strings.take(i)).collect())
                    .collect()
            }
            Spelled::Terms { quads, columns } => shared_columns(py, &quads, &columns),
        }
    }

    /// The rows as `(s, p, o, g)` tuples, from the four columns of
    /// `(s, p, o, g)`, which the caller read; any other count is a bug.
    pub(crate) fn into_quads(self, py: Python<'_>) -> Vec<PyQuad> {
        let [s, p, o, g] = four_columns(self.into_columns(py));
        s.into_iter()
            .zip(p)
            .zip(o)
            .zip(g)
            .map(|(((s, p), o), g)| (s, p, o, g))
            .collect()
    }
}

/// A [`Spelled`]'s terms as Python strings, handed out a position at a
/// time: each built at its first position, cloned for each position after
/// it but the last, and moved to the last, so a term held once is never
/// cloned.
struct Strings<'a, 'py> {
    py: Python<'py>,
    terms: &'a PackedTerms,
    /// For each term, the positions still to take it.
    uses: Vec<usize>,
    /// For each term, its string while positions still to take it remain.
    strings: Vec<Option<Py<PyString>>>,
}

impl<'a, 'py> Strings<'a, 'py> {
    fn new(py: Python<'py>, terms: &'a PackedTerms, uses: Vec<usize>) -> Self {
        let strings = std::iter::repeat_with(|| None).take(terms.len()).collect();
        Strings {
            py,
            terms,
            uses,
            strings,
        }
    }

    /// Term `i`'s string, for one of its positions.
    fn take(&mut self, i: usize) -> Py<PyString> {
        let string = self.strings[i].take().unwrap_or_else(|| {
            PyString::new(self.py, self.terms.get(i).unwrap_or_default()).unbind()
        });
        self.uses[i] -= 1;
        if self.uses[i] > 0 {
            self.strings[i] = Some(string.clone_ref(self.py));
        }
        string
    }
}

/// `columns` as the four columns of `(s, p, o, g)`, which the caller asked
/// for; any other count is a bug.
pub(crate) fn four_columns<T>(columns: Vec<T>) -> [T; 4] {
    columns
        .try_into()
        .unwrap_or_else(|columns: Vec<T>| panic!("{} columns, not four", columns.len()))
}

/// `rows`, the match's rows from its `first_row`, read GIL-released: code
/// columns (the `columns` read, in order) decoded through `dict`, the
/// store's dictionary, in one read of their distinct codes; rows decoded to
/// shared terms kept as they are, `columns` to be picked from them.
/// A code outside the dictionary, or code columns of unequal length, is an
/// inconsistent store and raises, naming the matched row.
pub(crate) async fn spell(
    rows: QuadRows,
    dict: Option<&DictReader>,
    columns: &[QuadColumn],
    first_row: usize,
) -> Result<Spelled, CoreError> {
    match (rows, dict) {
        (QuadRows::Codes(codes), Some(dict)) => spell_codes(&codes, dict, first_row).await,
        (QuadRows::Terms(quads), _) => Ok(Spelled::Terms {
            quads,
            columns: columns.to_vec(),
        }),
        (QuadRows::Codes(_), None) => Err(CoreError::InvalidOperation(
            "code rows read without the store's term dictionary".into(),
        )),
    }
}

/// Code columns decoded through `dict`. The distinct codes of each column
/// are found as every binding finds them ([`distinct_codes`]: a
/// direct-mapped cache of recent codes, so an occurrence whose bucket holds
/// its own code shares its slot), and all of them read in one call.
async fn spell_codes(
    codes: &[Buffer<TermCode>],
    dict: &DictReader,
    first_row: usize,
) -> Result<Spelled, CoreError> {
    let rows = codes.first().map_or(0, Buffer::len);
    if codes.iter().any(|column| column.len() != rows) {
        return Err(CoreError::Deserialization(format!(
            "matched code columns have unequal lengths: {:?}",
            codes.iter().map(Buffer::len).collect::<Vec<_>>()
        )));
    }
    // Each column's distinct codes, after the columns before it, so a slot
    // indexes them all.
    let mut distinct = Vec::new();
    let columns: Vec<Vec<usize>> = codes
        .iter()
        .map(|column| {
            let (column_distinct, mut slots) = distinct_codes::<1>(column.iter().copied());
            let base = distinct.len();
            distinct.extend(column_distinct);
            if base > 0 {
                slots.iter_mut().for_each(|slot| *slot += base);
            }
            slots
        })
        .collect();
    let mut terms = PackedTerms::new(distinct.len());
    let mut missed = false;
    dict.decode_many_with(&distinct, |i, term| {
        missed |= term.is_none();
        terms.set(i, term);
    })
    .await?;
    if missed {
        let row = columns
            .iter()
            .filter_map(|column| column.iter().position(|&i| terms.get(i).is_none()))
            .min()
            .unwrap_or_default();
        return Err(CoreError::Deserialization(format!(
            "matched row {} has a term code outside the store dictionary",
            first_row + row
        )));
    }
    Ok(Spelled::codes(terms, columns))
}

/// `columns` of `quads`, rows decoded to shared terms, as Python strings.
/// Interned by `Arc` address: `quads` holds every `Arc` for the whole loop,
/// so an address identifies one term, and a term no other position holds (a
/// strong count of one) skips the map.
fn shared_columns(
    py: Python<'_>,
    quads: &[SharedQuad],
    columns: &[QuadColumn],
) -> Vec<Vec<Py<PyString>>> {
    let mut interned: FxHashMap<usize, Py<PyString>> = FxHashMap::default();
    let mut string = |term: &Arc<str>| {
        if Arc::strong_count(term) == 1 {
            return PyString::new(py, term).unbind();
        }
        let key = Arc::as_ptr(term) as *const u8 as usize;
        interned
            .entry(key)
            .or_insert_with(|| PyString::new(py, term).unbind())
            .clone_ref(py)
    };
    columns
        .iter()
        .map(|column| {
            quads
                .iter()
                .map(|quad| match column {
                    QuadColumn::S => string(&quad.s),
                    QuadColumn::P => string(&quad.p),
                    QuadColumn::O => string(&quad.o),
                    QuadColumn::G => string(&quad.g),
                })
                .collect()
        })
        .collect()
}

/// A match's chunks spelled as they are pulled.
pub(crate) type SpelledChunks = BoxStream<'static, Result<Spelled, CoreError>>;

/// `chunks`, a match's [`QuadRowsStream`] reading `columns`, each chunk
/// [`spell`]ed through `dict` as it is pulled, naming a row by its place in
/// the whole match.
pub(crate) fn spell_chunks(
    chunks: QuadRowsStream,
    dict: Option<DictReader>,
    columns: Vec<QuadColumn>,
) -> SpelledChunks {
    stream::try_unfold(
        (chunks, dict, columns, 0usize),
        |(mut chunks, dict, columns, first_row)| async move {
            let Some(rows) = chunks.try_next().await? else {
                return Ok(None);
            };
            let next_row = first_row + rows.len();
            let spelled = spell(rows, dict.as_ref(), &columns, first_row).await?;
            Ok(Some((spelled, (chunks, dict, columns, next_row))))
        },
    )
    .boxed()
}
