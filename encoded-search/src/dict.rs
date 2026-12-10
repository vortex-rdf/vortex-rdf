//! Dictionary nodes ([`DictNode`]): a column stored as codes into a list of
//! values. A read takes the codes, then resolves them through the values
//! ([`resolve_values`]); an equality search maps the needle to its code
//! once where the values are few ([`DictNode::eq_by_code`]).

use crate::node::Node;
use crate::search::{EqSink, partition};
use std::ops::Range;

/// The fewest codes a read resolves by decoding the values whole: a table of
/// fewer pays its decode for too few lookups.
const TABLE_MIN_READ: usize = 16;

/// The most values a read decodes into one table: 512 KiB of `u64`s.
const TABLE_MAX_VALUES: usize = 65_536;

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
        // A code is below the values' length (a construction invariant), so
        // it fits a `usize`.
        self.values.value_at(self.codes.value_at(i) as usize)
    }

    /// The values at `start..start + out.len()`: the codes' range read whole,
    /// then resolved.
    pub(crate) fn read_into(&self, start: usize, out: &mut [u64]) {
        self.codes.read_into(start, out);
        resolve_values(&self.values, out);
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

    /// First index whose value is `>= needle`, probing the composed values;
    /// requires ascending order.
    pub(crate) fn lower_bound(&self, needle: u64) -> usize {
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
/// values, and other values are decoded whole into one table when `out`
/// holds enough lookups to pay for it (at least [`TABLE_MIN_READ`], and at
/// least half as many as the values, of which there are at most
/// [`TABLE_MAX_VALUES`]), else read one code at a time.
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
        _ if out.len() >= TABLE_MIN_READ
            && values.len() <= out.len().saturating_mul(2)
            && values.len() <= TABLE_MAX_VALUES =>
        {
            let mut table = vec![0u64; values.len()];
            values.read_into(0, &mut table);
            for o in out.iter_mut() {
                *o = table[*o as usize];
            }
        }
        _ => {
            for o in out.iter_mut() {
                *o = values.value_at(*o as usize);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::words::Words;

    #[test]
    fn dict_bounds_through_permuted_values() {
        // codes [1, 1, 3, 3, 0, 2, 2] over values [5, 1, 7, 2]
        // -> logical [1, 1, 2, 2, 5, 7, 7] (sorted; values are not)
        let codes = Node::Primitive(Words::U8(&[1, 1, 3, 3, 0, 2, 2]));
        let values = Node::Primitive(Words::U32(&[5, 1, 7, 2]));
        let n = Node::Dict(DictNode::new(codes, values));
        assert_eq!(n.len(), 7);
        assert_eq!((n.lower_bound(0), n.upper_bound(0)), (0, 0));
        assert_eq!((n.lower_bound(1), n.upper_bound(1)), (0, 2));
        assert_eq!((n.lower_bound(2), n.upper_bound(2)), (2, 4));
        assert_eq!((n.lower_bound(3), n.upper_bound(3)), (4, 4));
        assert_eq!((n.lower_bound(5), n.upper_bound(5)), (4, 5));
        assert_eq!((n.lower_bound(7), n.upper_bound(7)), (5, 7));
        assert_eq!((n.lower_bound(8), n.upper_bound(8)), (7, 7));
        assert_eq!(n.value_at(4), 5);
        assert_eq!(n.value_at(6), 7);
    }
}
