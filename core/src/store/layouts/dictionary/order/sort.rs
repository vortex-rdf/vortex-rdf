//! A build's sort of its terms into the dictionary's order. Reading a
//! term's key off its spelling at every comparison sorts over ten times
//! slower than comparing bytes, so a build reads each key once and keeps
//! what its comparisons need beside the term ([`SortKey`]). A sort of many
//! terms groups them by section first, then sorts each section on the keys
//! alone wherever they differ ([`sort_positions`]).

use std::borrow::Cow;
use std::cmp::Ordering;

use hashbrown::HashMap;

use crate::common::terms::{Escapes, unescape};

use super::key::{Rank, TermClass, TermKey, cmp_terms};

/// The term is in its section's tail.
const TAIL: u8 = 1;
/// The text the term sorts by is spelled with an escape.
const ESCAPED: u8 = 2;
/// The spelling is past the offsets a key holds: it is compared by its
/// [`TermKey`], read again.
const UNPLACED: u8 = 4;

/// A term's place in the order, kept beside the term: its class, where its
/// section's label and its text are in the spelling, and the first sixteen
/// bytes the term sorts by inside its section. Two keys compare as their
/// terms' [`TermKey`]s do ([`cmp`](Self::cmp)), reading the spellings only
/// where the keys tie.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SortKey {
    /// A valued term's value as its order bits, or the first sixteen bytes
    /// of the decoded text it sorts by; a tail term's first sixteen bytes.
    bits: u128,
    /// The section's label is `spelling[label_start..label_end]`.
    label_start: u32,
    label_end: u32,
    /// The text, as spelled, is `spelling[1..text_end]`; 0 for a term that
    /// sorts by a value or by its spelling.
    text_end: u32,
    class: TermClass,
    flags: u8,
}

/// The first sixteen bytes of `bytes`, zeros after a shorter one, as a
/// number that orders as they do. Equal numbers decide nothing: a zero
/// byte and no byte read alike.
fn head(bytes: &[u8]) -> u128 {
    let mut head = [0u8; 16];
    let len = bytes.len().min(16);
    head[..len].copy_from_slice(&bytes[..len]);
    u128::from_be_bytes(head)
}

impl SortKey {
    /// The sort key of `spelling`.
    pub(crate) fn of(spelling: &str) -> Self {
        let key = TermKey::of(spelling);
        let class = key.class();
        let mut placed = Self {
            bits: 0,
            label_start: 0,
            label_end: 0,
            text_end: 0,
            class,
            flags: UNPLACED,
        };
        if u32::try_from(spelling.len()).is_err() {
            return placed;
        }
        placed.flags = 0;
        let label = key.label();
        if !label.is_empty() {
            // A label is a part of the spelling it was read off.
            let start = label.as_ptr() as usize - spelling.as_ptr() as usize;
            debug_assert_eq!(spelling.get(start..start + label.len()), Some(label));
            placed.label_start = start as u32;
            placed.label_end = (start + label.len()) as u32;
        }
        match key.rank() {
            Rank::Value { value, .. } => placed.bits = value.order_bits(),
            Rank::Text { raw, text } => {
                placed.bits = head(text.as_bytes());
                placed.text_end = (1 + raw.len()) as u32;
                if matches!(text, Cow::Owned(_)) {
                    placed.flags |= ESCAPED;
                }
            }
            Rank::Tail => {
                placed.bits = head(spelling.as_bytes());
                placed.flags |= TAIL;
            }
        }
        placed
    }

    /// The label of the section of the key's term, spelled `spelling`.
    pub(crate) fn label<'s>(&self, spelling: &'s str) -> &'s str {
        &spelling[self.label_start as usize..self.label_end as usize]
    }

    /// The text the key's term sorts by, decoded; `None` for a term that
    /// sorts by a value or by its spelling.
    fn text<'s>(&self, spelling: &'s str) -> Option<Cow<'s, str>> {
        if self.text_end == 0 {
            return None;
        }
        let raw = &spelling[1..self.text_end as usize];
        if self.flags & ESCAPED == 0 {
            return Some(Cow::Borrowed(raw));
        }
        // It decoded when the key was read.
        Some(unescape(raw, Escapes::Strict).unwrap_or(Cow::Borrowed(raw)))
    }

    /// This key, of `spelling`, against `other`, of `other_spelling`: as
    /// their [`TermKey`]s compare.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub(crate) fn cmp(&self, spelling: &str, other: &Self, other_spelling: &str) -> Ordering {
        if (self.flags | other.flags) & UNPLACED != 0 {
            return cmp_terms(spelling, other_spelling);
        }
        self.class
            .cmp(&other.class)
            .then_with(|| {
                self.label(spelling)
                    .as_bytes()
                    .cmp(other.label(other_spelling).as_bytes())
            })
            .then_with(|| self.cmp_in_section(spelling, other, other_spelling))
    }

    /// [`cmp`](Self::cmp) for two terms of one section: its valued terms by
    /// value or by text, then its tail, equal ones by spelling.
    fn cmp_in_section(&self, spelling: &str, other: &Self, other_spelling: &str) -> Ordering {
        (self.flags & TAIL)
            .cmp(&(other.flags & TAIL))
            .then_with(|| self.bits.cmp(&other.bits))
            .then_with(|| match (self.text(spelling), other.text(other_spelling)) {
                (Some(a), Some(b)) => a.as_bytes().cmp(b.as_bytes()),
                _ => Ordering::Equal,
            })
            .then_with(|| spelling.as_bytes().cmp(other_spelling.as_bytes()))
    }
}

/// Sort `positions` into the dictionary's order of the terms they name:
/// `keys[p]` is the key and `spelling(p)` the spelling of the term at
/// position `p`. The positions are grouped by section, the sections put in
/// order, and each section sorted on its keys, so the spellings are read
/// only to label a section and where two keys of one tie.
pub(crate) fn sort_positions<'a>(
    positions: &mut [u32],
    keys: &[SortKey],
    spelling: impl Fn(u32) -> &'a str,
) {
    if positions
        .iter()
        .any(|&at| keys[at as usize].flags & UNPLACED != 0)
    {
        positions.sort_unstable_by(|&a, &b| cmp_terms(spelling(a), spelling(b)));
        return;
    }
    // Each section's positions, in arrival order; a class of one section is
    // found without hashing its empty label.
    let mut sections: Vec<((TermClass, &str), Vec<u32>)> = Vec::new();
    let mut labelled: HashMap<(TermClass, &str), usize> = HashMap::new();
    let mut unlabelled = [usize::MAX; TermClass::ALL.len()];
    for &at in positions.iter() {
        let key = &keys[at as usize];
        let label = key.label(spelling(at));
        let slot = if label.is_empty() {
            &mut unlabelled[key.class as usize]
        } else {
            labelled.entry((key.class, label)).or_insert(usize::MAX)
        };
        if *slot == usize::MAX {
            *slot = sections.len();
            sections.push(((key.class, label), Vec::new()));
        }
        sections[*slot].1.push(at);
    }
    sections.sort_unstable_by(|(a, _), (b, _)| (a.0, a.1.as_bytes()).cmp(&(b.0, b.1.as_bytes())));
    let mut next = 0;
    for (_, mut members) in sections {
        members.sort_unstable_by(|&a, &b| {
            keys[a as usize].cmp_in_section(spelling(a), &keys[b as usize], spelling(b))
        });
        positions[next..next + members.len()].copy_from_slice(&members);
        next += members.len();
    }
}

/// The positions of `terms` in the dictionary's order: at most `u32::MAX`
/// terms, which every build's are.
pub(crate) fn sorted_order<T: AsRef<str>>(terms: &[T]) -> Vec<u32> {
    assert!(
        u32::try_from(terms.len()).is_ok(),
        "{} terms are past the positions a sort holds",
        terms.len()
    );
    let keys: Vec<SortKey> = terms
        .iter()
        .map(|term| SortKey::of(term.as_ref()))
        .collect();
    let mut positions: Vec<u32> = (0..terms.len() as u32).collect();
    sort_positions(&mut positions, &keys, |at| terms[at as usize].as_ref());
    positions
}

#[cfg(test)]
mod tests;
