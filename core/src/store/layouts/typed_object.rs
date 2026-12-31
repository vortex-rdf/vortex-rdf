//! Column-building and decoding logic for [`LayoutStrategy::TypedObject`]:
//! the object column is decomposed into typed sub-columns
//! (`o_kind`, `o_value`, `o_datatype`, `o_lang`).
//!
//! [`LayoutStrategy::TypedObject`]: super::LayoutStrategy::TypedObject

use oxrdf::{BlankNodeRef, LiteralRef, NamedNodeRef, Quad, Term, TermRef};
use vortex_array::arrays::struct_::StructArray;
use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, PType};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_mask::Mask;

use crate::common::quad::push_spelling;
use crate::common::terms::{Trust, graph_name, named_node, subject, term};
use crate::common::vocab::XSD_STRING;
use crate::error::{Result, VortexRdfError};
use crate::session::VORTEX_SESSION;
use crate::store::RawQuad;
use crate::store::array::{StrColReader, field_as, make_string_array};
use crate::store::schema::{
    COL_G, COL_O_DATATYPE, COL_O_KIND, COL_O_LANG, COL_O_VALUE, COL_P, COL_S,
};

/// The primary columns:
/// `s`, `p`, `o_kind`, `o_value`, `o_datatype`, `o_lang`, `g`.
pub(crate) const COLUMNS: &[&str] = &[
    COL_S,
    COL_P,
    COL_O_KIND,
    COL_O_VALUE,
    COL_O_DATATYPE,
    COL_O_LANG,
    COL_G,
];

/// The primary column arrays for `quads`, each object term decomposed into
/// its typed sub-columns; an empty slice yields empty columns of the right
/// dtypes.
pub(crate) fn build_columns(quads: &[RawQuad]) -> Result<Vec<ArrayRef>> {
    let n = quads.len();
    let mut kinds = Vec::with_capacity(n);
    let mut values = Vec::with_capacity(n);
    let mut datatypes: Vec<Option<String>> = Vec::with_capacity(n);
    let mut langs: Vec<Option<String>> = Vec::with_capacity(n);

    for q in quads {
        let (kind, value, dt, lang) = decompose_object(&term(&q.o, Trust::Stored)?);
        kinds.push(kind);
        values.push(value);
        datatypes.push(dt);
        langs.push(lang);
    }

    Ok(vec![
        make_string_array(quads.iter().map(|q| q.s.as_str())),
        make_string_array(quads.iter().map(|q| q.p.as_str())),
        PrimitiveArray::from_iter(kinds).into_array(),
        make_string_array(values.iter().map(String::as_str)),
        VarBinViewArray::from_iter_nullable_str(datatypes).into_array(),
        VarBinViewArray::from_iter_nullable_str(langs).into_array(),
        make_string_array(quads.iter().map(|q| q.g.as_str())),
    ])
}

/// An RDF object term's typed sub-column values,
/// `(kind, value, datatype, language)`, where the kind is:
/// - 0=IRI, 1=BlankNode, 2=PlainLiteral (xsd:string), 3=LangLiteral, 4=TypedLiteral
pub(crate) fn decompose_object(term: &Term) -> (u8, String, Option<String>, Option<String>) {
    match term {
        Term::NamedNode(n) => (0, n.as_str().to_string(), None, None),
        Term::BlankNode(b) => (1, b.as_str().to_string(), None, None),
        Term::Literal(l) => {
            if let Some(lang) = l.language() {
                (3, l.value().to_string(), None, Some(lang.to_string()))
            } else {
                let dt = l.datatype().as_str();
                if dt == XSD_STRING {
                    (2, l.value().to_string(), None, None)
                } else {
                    (4, l.value().to_string(), Some(dt.to_string()), None)
                }
            }
        }
    }
}

/// The four object sub-columns of a chunk, executed to their canonical
/// arrays.
pub(crate) struct ObjectColumns {
    kind: PrimitiveArray,
    value: VarBinViewArray,
    datatype: VarBinViewArray,
    lang: VarBinViewArray,
    has_datatype: Mask,
    has_lang: Mask,
}

impl ObjectColumns {
    /// All four columns are required. Only the metadata cells can be null.
    pub(crate) fn load(struct_arr: &StructArray, ctx: &mut ExecutionCtx) -> Result<Self> {
        let kind = field_as::<PrimitiveArray>(struct_arr, COL_O_KIND, ctx)?;
        if kind.ptype() != PType::U8 || kind.dtype().is_nullable() {
            return Err(VortexRdfError::Deserialization("Expected u8 o_kind".into()));
        }
        let mut string = |name: &str| {
            let column = field_as::<VarBinViewArray>(struct_arr, name, ctx)?;
            if !matches!(column.dtype(), DType::Utf8(_))
                || (name == COL_O_VALUE && column.dtype().is_nullable())
            {
                return Err(VortexRdfError::Deserialization(format!(
                    "Expected UTF-8 {name}"
                )));
            }
            Ok(column)
        };
        let value = string(COL_O_VALUE)?;
        let datatype = string(COL_O_DATATYPE)?;
        let lang = string(COL_O_LANG)?;
        Ok(Self {
            kind,
            value,
            has_datatype: datatype.validity()?.execute_mask(datatype.len(), ctx)?,
            has_lang: lang.validity()?.execute_mask(lang.len(), ctx)?,
            datatype,
            lang,
        })
    }

    /// Row-level readers over the loaded columns.
    pub(crate) fn reader(&self) -> ObjectReader<'_> {
        ObjectReader {
            kinds: self.kind.as_slice::<u8>(),
            values: StrColReader::new(&self.value),
            datatypes: StrColReader::new(&self.datatype),
            langs: StrColReader::new(&self.lang),
            has_datatype: &self.has_datatype,
            has_lang: &self.has_lang,
        }
    }
}

/// Per-row access to an [`ObjectColumns`], recomposing each row's object
/// term.
pub(crate) struct ObjectReader<'a> {
    kinds: &'a [u8],
    values: StrColReader<'a>,
    datatypes: StrColReader<'a>,
    langs: StrColReader<'a>,
    has_datatype: &'a Mask,
    has_lang: &'a Mask,
}

impl<'a> ObjectReader<'a> {
    /// Borrow only the metadata needed for this kind. Stored IRIs and
    /// language tags follow the same trust contract as `Trust::Stored`.
    fn term_at(&self, i: usize) -> Result<TermRef<'a>> {
        let value = self.values.str_at(i);
        let required = |name, present: &Mask, column: &StrColReader<'a>| {
            present
                .value(i)
                .then(|| column.str_at(i))
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    VortexRdfError::Deserialization(format!("Missing {name} at row {i}"))
                })
        };
        match self.kinds[i] {
            0 => Ok(NamedNodeRef::new_unchecked(value).into()),
            1 => Ok(BlankNodeRef::new_unchecked(value).into()),
            2 => Ok(LiteralRef::new_simple_literal(value).into()),
            3 => {
                let lang = required(COL_O_LANG, self.has_lang, &self.langs)?;
                Ok(LiteralRef::new_language_tagged_literal_unchecked(value, lang).into())
            }
            4 => {
                let datatype = required(COL_O_DATATYPE, self.has_datatype, &self.datatypes)?;
                Ok(
                    LiteralRef::new_typed_literal(value, NamedNodeRef::new_unchecked(datatype))
                        .into(),
                )
            }
            kind => Err(VortexRdfError::Deserialization(format!(
                "Unknown object kind: {kind}"
            ))),
        }
    }

    /// Append row `i`'s object term to `out` in N-Triples form, the spelling
    /// a [`RawQuad`] holds, without building the term.
    pub(crate) fn push_spelling(&self, i: usize, out: &mut String) -> Result<()> {
        push_spelling(out, self.term_at(i)?);
        Ok(())
    }
}

/// The object terms of every row in N-Triples form, recomposed from
/// `o_kind`/`o_value`/`o_datatype`/`o_lang`: the inverse of
/// [`build_columns`]' decomposition, used by
/// [`ResolvedLayout::raw_quads`](super::ResolvedLayout::raw_quads) wherever
/// rows are rebuilt from their string form.
pub(crate) fn object_terms(struct_arr: &StructArray) -> Result<Vec<String>> {
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let columns = ObjectColumns::load(struct_arr, &mut ctx)?;
    let objects = columns.reader();
    // Each spelling goes into one buffer and out as one exact copy.
    let mut spelling = String::new();
    (0..struct_arr.len())
        .map(|i| {
            spelling.clear();
            objects.push_spelling(i, &mut spelling)?;
            Ok(spelling.as_str().to_owned())
        })
        .collect()
}

/// Decode a StructArray chunk with typed object sub-columns into Quads.
pub(crate) fn decode_chunk(chunk: &ArrayRef) -> Vec<Result<Quad>> {
    let mut ctx = VORTEX_SESSION.create_execution_ctx();

    let struct_arr = match chunk.clone().execute::<StructArray>(&mut ctx) {
        Ok(a) => a,
        Err(e) => return vec![Err(VortexRdfError::Vortex(e))],
    };

    let n = struct_arr.len();

    let columns = (|| {
        Ok((
            field_as::<VarBinViewArray>(&struct_arr, COL_S, &mut ctx)?,
            field_as::<VarBinViewArray>(&struct_arr, COL_P, &mut ctx)?,
            ObjectColumns::load(&struct_arr, &mut ctx)?,
            field_as::<VarBinViewArray>(&struct_arr, COL_G, &mut ctx)?,
        ))
    })();
    let (s_col, p_col, o_cols, g_col) = match columns {
        Ok(columns) => columns,
        Err(e) => return vec![Err(e)],
    };

    let subjects = StrColReader::new(&s_col);
    let predicates = StrColReader::new(&p_col);
    let objects = o_cols.reader();
    let graphs = StrColReader::new(&g_col);

    (0..n)
        .map(|i| {
            Ok(Quad::new(
                subject(subjects.str_at(i), Trust::Stored)?,
                named_node(predicates.str_at(i), Trust::Stored)?,
                objects.term_at(i)?.into_owned(),
                graph_name(graphs.str_at(i), Trust::Stored)?,
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_object_kind_or_missing_metadata() {
        use crate::store::array::named_struct;
        for (kind, message) in [
            (3u8, COL_O_LANG),
            (4, COL_O_DATATYPE),
            (5, "Unknown object kind: 5"),
        ] {
            let mut columns =
                build_columns(&[RawQuad::canonical("_:s", "<http://ex/p>", "\"x\"", "").unwrap()])
                    .unwrap();
            columns[2] = PrimitiveArray::from_iter([kind]).into_array();
            let rows = named_struct(COLUMNS, columns, 1).unwrap();
            let err = object_terms(&rows).unwrap_err();
            assert!(matches!(err, VortexRdfError::Deserialization(msg) if msg.contains(message)));
        }
    }

    #[test]
    fn rejects_wrong_kind_width_before_reading_rows() {
        let mut columns = build_columns(&[]).unwrap();
        columns[2] = PrimitiveArray::from_iter(std::iter::empty::<u32>()).into_array();
        let rows = crate::store::array::named_struct(COLUMNS, columns, 0).unwrap();
        assert!(matches!(
            object_terms(&rows),
            Err(VortexRdfError::Deserialization(_))
        ));
    }
}
