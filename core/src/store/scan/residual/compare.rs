//! The compares a residual's walk runs over a part of its selection: the
//! base's typed fast path or mask scan, spread when wide ([`compared`]), an
//! index component's on its column's encoding ([`component_compared`]), and
//! the mask of a pattern's equalities over a struct's rows ([`mask_for`]).

use vortex_array::arrays::constant::ConstantArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::{BooleanOperator, CompareMode, CompareOperator};
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use web_time::Instant;

use super::ResidualTable;
use crate::debug;
use crate::error::Result;
use crate::observe::observe;
use crate::session::VORTEX_SESSION;
use crate::store::array::{bool_array_to_mask, into_struct_array, unsigned_value};
use crate::store::scan::spread::spread_mask;
use crate::store::scan::typed_eq::typed_residual_ids_reading;
use crate::store::schema::RowId;
use crate::store::view::selection::{RowSelection, SelectedRows};

/// The rows of `selection` (of `table`'s base) where every equality of `eqs`
/// holds, compared: the typed fast path, else the mask scan. `selection` is
/// part of a residual reading `work` rows in all, which decides whether the
/// compare decodes its columns ([`typed_residual_ids_reading`]).
pub(super) fn compared(
    table: ResidualTable<'_>,
    selection: RowSelection,
    eqs: &[(&'static str, Scalar)],
    work: usize,
    t: Option<Instant>,
) -> Result<RowSelection> {
    observe!(ResidualCompared(selection.len(table.rows.len()) as u64));
    compared_unobserved(table, selection, eqs, work, t)
}

/// [`compared`], observed by its caller: a component's run checked on its
/// string graph column ([`component_compared`]) is observed as a
/// component's check, not as the base's compare.
fn compared_unobserved(
    table: ResidualTable<'_>,
    selection: RowSelection,
    eqs: &[(&'static str, Scalar)],
    work: usize,
    t: Option<Instant>,
) -> Result<RowSelection> {
    let len = table.rows.len();
    let struct_arr = into_struct_array(table.rows.clone())?;
    // Typed fast path: residual equalities over canonical code columns
    // (Dictionary layout) become slice loops yielding exact base ids,
    // with no slice/compare/mask pipeline, and a probe-bound column reads
    // through the store's own probe. Only the selection's rows are
    // tested, so the ids are already the intersection.
    Ok(
        match typed_residual_ids_reading(
            &struct_arr,
            &selection,
            len,
            eqs,
            Some((table.rows, table.probes)),
            work,
        ) {
            Some(ids) => {
                debug::step!(
                    t,
                    "[match_pattern] In-memory narrowed by typed residual scan"
                );
                RowSelection::Ids(ids)
            }
            None => {
                let narrowed = mask_scanned(table.rows, selection, eqs)?;
                debug::step!(t, "[match_pattern] In-memory narrowed by mask scan");
                narrowed
            }
        },
    )
}

/// The rows of `selection` (of an index component's `table`) holding the one
/// equality of `eqs`, ascending: found on its column's encoding through the
/// component's probe (`eq_offsets`, a dictionary's codes against the code),
/// or decoded and compared, a string graph column's compared as the base's
/// are. A run bound to a graph, contiguous inside the component, finds all of
/// its rows this way, where a window or a pass over them searches it zone by
/// zone ([`ZoneSearch`](super::ZoneSearch)); any other shape takes the base's
/// compare.
pub(super) fn component_compared(
    table: ResidualTable<'_>,
    selection: RowSelection,
    eqs: &[(&'static str, Scalar)],
) -> Result<RowSelection> {
    let len = table.rows.len();
    let (SelectedRows::Run(run), [(field, value)]) = (selection.as_rows(len), eqs) else {
        return compared(table, selection, eqs, len, None);
    };
    observe!(ComponentChecked(run.len() as u64));
    let Some(code) = unsigned_value(value) else {
        // A string graph column: the run's graphs compared, read in the
        // component as a code column's are.
        return compared_unobserved(table, selection, eqs, len, None);
    };
    let mut offsets = Vec::new();
    match table.probes.by_name(table.rows, field).flatten() {
        Some(probe) => probe
            .probe()
            .eq_offsets(run.start, run.len(), code, &mut offsets),
        None => {
            let mut ctx = VORTEX_SESSION.create_execution_ctx();
            let values = into_struct_array(table.rows.clone())?
                .unmasked_field_by_name(field)?
                .slice(run.clone())?
                .execute::<PrimitiveArray>(&mut ctx)?;
            offsets.extend(
                values
                    .as_slice::<u64>()
                    .iter()
                    .enumerate()
                    .filter(|&(_, &value)| value == code)
                    .map(|(at, _)| at),
            );
        }
    }
    Ok(RowSelection::from_ids(
        offsets
            .into_iter()
            .map(|at| (run.start + at) as RowId)
            .collect(),
    ))
}

/// A boolean mask, one bit per row of `array` in its own order, of the
/// rows that satisfy `eqs`: the per-column equalities a pattern compiled
/// to under the layout of `array`'s rows. The mask is positional, so a
/// caller holding a view maps it back to base row ids
/// with [`RowSelection::refine`]. The fallback of the typed comparison
/// paths: callers pass in the constraints they compiled to try those.
pub(crate) fn mask_for(array: &ArrayRef, eqs: &[(&'static str, Scalar)]) -> Result<ArrayRef> {
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let struct_arr = array.clone().execute::<StructArray>(&mut ctx)?;

    // One equality comparison per constrained column, ANDed.
    let mut mask: Option<ArrayRef> = None;
    for (field, value) in eqs {
        let col = struct_arr.unmasked_field_by_name(field)?;
        // Cast to the column's dtype, so a numeric column such as
        // `o_kind` compares against a scalar of its type and nullability.
        let scalar = value.cast(col.dtype())?;
        let rhs = ConstantArray::new(scalar, col.len()).into_array();
        let m = col.compare(rhs, CompareOperator::Eq, CompareMode::TOTAL_ORDER)?;
        mask = Some(match mask.take() {
            Some(prev) => prev.boolean(m, BooleanOperator::And)?,
            None => m,
        });
    }
    Ok(match mask {
        Some(mask) => mask,
        // An unconstrained pattern matches every row. Both callers gate on
        // a non-empty constraint set, so the fold always starts.
        None => ConstantArray::new(Scalar::from(true), struct_arr.len()).into_array(),
    })
}

/// The rows of `selection` (of the base `rows`) where every equality of
/// `eqs` holds, by the mask scan: [`mask_for`] over the selected rows, a
/// wide selection's morsels masked apart on several threads
/// ([`spread_mask`]) and the masks joined before the selection is refined.
fn mask_scanned(
    rows: &ArrayRef,
    selection: RowSelection,
    eqs: &[(&'static str, Scalar)],
) -> Result<RowSelection> {
    let mask = spread_mask(&selection, rows.len(), eqs.len(), |part| {
        bool_array_to_mask(mask_for(&part.apply(rows)?, eqs)?)
    })?;
    Ok(selection.refine(&mask))
}
