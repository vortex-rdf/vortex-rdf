//! The out-of-core build's term interner: every distinct term of a build
//! held once under a provisional `u32` id, handed out in arrival order, with
//! the term behind an id at hand, so ids compare in their terms' order
//! ([`TermInterner::cmp_terms`]) and a quad kept as four ids sorts in its
//! terms' order. [`TermInterner::finish`] ranks
//! the terms in byte order, the order of dictionary codes and of
//! [`RawQuad`]'s derived `Ord`, and maps every id to its term's rank.
//!
//! Terms are interned by the exact spelling given, so the input must be
//! canonical (as a builder's is): equal ids are equal terms, and a quad's
//! four ids name it.

use std::cmp::Ordering;
use std::hash::BuildHasher;

use hashbrown::{DefaultHashBuilder, HashTable};

use crate::error::{Result, VortexRdfError};
use crate::store::RawQuad;

/// The most distinct terms a build may hold: the term dictionary's cap
/// (`TermDictionary::from_sorted_column`), so every id and rank fits a `u32`.
const TERM_CAP: usize = i32::MAX as usize;

/// [`TERM_CAP`], or the lower cap of the tests' `TermCap` hook, which lets a
/// few terms reach the refusal.
fn term_cap() -> usize {
    #[cfg(test)]
    if let Some(cap) = crate::store::test_hooks::term_cap() {
        return cap;
    }
    TERM_CAP
}

/// The bytes an id takes in the id vector: its term's box.
const SLOT_BYTES: u64 = size_of::<Box<str>>() as u64;

/// The quad spiller's sort scratch an id: two `u32`s (`QuadSpiller`).
const SORT_SCRATCH_BYTES: u64 = 2 * size_of::<u32>() as u64;

/// What the freeze takes a term ([`TermInterner::finish`]): its id in
/// `order`, its rank in `rank_of` and its box in the sorted vector.
const FREEZE_BYTES: u64 = 2 * size_of::<u32>() as u64 + SLOT_BYTES;

/// The heap block a term of `len` bytes takes: its bytes and the
/// allocator's eight-byte header, in 16-byte steps, at least 32.
fn term_block(len: usize) -> u64 {
    (len as u64 + 8).next_multiple_of(16).max(32)
}

/// The ids of `terms` in their terms' byte order.
fn byte_order(terms: &[Box<str>]) -> Vec<u32> {
    // Below the cap, so every id fits a `u32`.
    let mut order: Vec<u32> = (0..terms.len() as u32).collect();
    order.sort_unstable_by(|&a, &b| terms[a as usize].cmp(&terms[b as usize]));
    order
}

/// Every distinct term of a build (or of one batch of a build) once, by
/// provisional id: `terms[id]` is the term `id` names, and `index` finds the
/// id of a term by hashing it.
pub(crate) struct TermInterner {
    terms: Vec<Box<str>>,
    /// The ids, keyed by the hash of the term each names.
    index: HashTable<u32>,
    hasher: DefaultHashBuilder,
    /// The heap blocks of the terms held ([`term_block`]), summed as they
    /// arrive, for [`cost`](Self::cost).
    blocks: u64,
}

/// A build's terms ranked: `sorted[rank]` is the term of that rank in byte
/// order, and `rank_of[id]` the rank of the term provisional id `id` named.
pub(crate) struct FrozenTerms {
    pub(crate) sorted: Vec<Box<str>>,
    pub(crate) rank_of: Vec<u32>,
}

impl TermInterner {
    pub(crate) fn new() -> Self {
        Self {
            terms: Vec::new(),
            index: HashTable::new(),
            hasher: DefaultHashBuilder::default(),
            blocks: 0,
        }
    }

    /// The id of `term`: the one an equal term already has, else the next
    /// id, `term` moved in. A new term past the cap is a `Serialization`
    /// error and is not held.
    pub(crate) fn intern(&mut self, term: String) -> Result<u32> {
        let hash = self.hasher.hash_one(term.as_str());
        let terms = &self.terms;
        if let Some(&id) = self.index.find(hash, |&id| *terms[id as usize] == *term) {
            return Ok(id);
        }
        let count = self.terms.len() + 1;
        let cap = term_cap();
        if count > cap {
            return Err(VortexRdfError::Serialization(format!(
                "Dictionary of {count} unique terms exceeds the supported maximum ({cap})"
            )));
        }
        // Below the cap, at most `i32::MAX`: the id fits a `u32`.
        let id = self.terms.len() as u32;
        // The term goes in first, so the table's rehash, which hashes the
        // terms behind the ids it holds, can read every id, the new one too.
        self.blocks += term_block(term.len());
        self.terms.push(term.into_boxed_str());
        let (terms, hasher) = (&self.terms, &self.hasher);
        self.index
            .insert_unique(hash, id, |&id| hasher.hash_one(&*terms[id as usize]));
        Ok(id)
    }

    /// The ids of `quad`'s terms, in `[s, p, o, g]` order.
    pub(crate) fn intern_quad(&mut self, quad: RawQuad) -> Result<[u32; 4]> {
        let RawQuad { s, p, o, g } = quad;
        Ok([
            self.intern(s)?,
            self.intern(p)?,
            self.intern(o)?,
            self.intern(g)?,
        ])
    }

    /// How many distinct terms are held.
    pub(crate) fn len(&self) -> usize {
        self.terms.len()
    }

    /// Two ids in their terms' order: byte order, as [`RawQuad`]'s `Ord`
    /// compares a term. Equal ids are equal without reading the term, and
    /// distinct ids name distinct terms, so never compare `Equal`.
    pub(crate) fn cmp_terms(&self, a: u32, b: u32) -> Ordering {
        if a == b {
            return Ordering::Equal;
        }
        self.terms[a as usize].cmp(&self.terms[b as usize])
    }

    /// The terms in byte order beside each id's rank. Each term is moved
    /// into its place, never copied, and the id index is freed first.
    pub(crate) fn finish(self) -> FrozenTerms {
        let Self {
            mut terms, index, ..
        } = self;
        drop(index);
        // Below the cap, so every id and rank fits a `u32`.
        let order = byte_order(&terms);
        let mut rank_of = vec![0u32; terms.len()];
        let mut sorted = Vec::with_capacity(terms.len());
        for (rank, &id) in order.iter().enumerate() {
            rank_of[id as usize] = rank as u32;
            sorted.push(std::mem::take(&mut terms[id as usize]));
        }
        FrozenTerms { sorted, rank_of }
    }
}

/// A batch's view of the interner: what it costs, the terms it holds in
/// byte order, and the clearing that starts the next batch.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "a build's batches close at their cost")
)]
impl TermInterner {
    /// The batch's peak memory, estimated as it grows: each term's heap
    /// block, the id vector at twice its capacity (a doubling holds both
    /// buffers), the table at three times its allocation (its next rehash
    /// holds it beside one twice its size), the quad spiller's sort scratch
    /// an id, and what the freeze takes a term. Allocations count at their
    /// capacities, so a growth counts when it happens.
    pub(crate) fn cost(&self) -> u64 {
        let slots = self.terms.capacity() as u64;
        self.blocks
            + 2 * SLOT_BYTES * slots
            + 3 * self.index.allocation_size() as u64
            + SORT_SCRATCH_BYTES * slots
            + FREEZE_BYTES * self.terms.len() as u64
    }

    /// Forget every term, keeping the id vector's and the table's
    /// allocations for the next batch, whose ids start again from 0.
    pub(crate) fn clear(&mut self) {
        self.terms.clear();
        self.index.clear();
        self.blocks = 0;
    }

    /// Every id once, in its term's byte order.
    pub(crate) fn sorted_ids(&self) -> Vec<u32> {
        byte_order(&self.terms)
    }

    /// The term `id` names.
    pub(crate) fn term(&self, id: u32) -> &str {
        &self.terms[id as usize]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every term kind, a term that is a prefix of another, the empty
    /// default graph and a non-ASCII byte, so a comparison that is not plain
    /// byte order shows.
    const POOL: [&str; 9] = [
        "",
        "<a>",
        "<ab>",
        "<b>",
        "_:b0",
        "\"z\"",
        "\"é\"",
        "\"x\"@en",
        "\"1\"^^<http://www.w3.org/2001/XMLSchema#integer>",
    ];

    /// 300 quads drawn from [`POOL`] by a fixed linear congruential sequence,
    /// repeats included.
    fn pool_quads() -> Vec<RawQuad> {
        let mut state = 12_345u64;
        let mut pick = || {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            POOL[((state >> 33) % POOL.len() as u64) as usize].to_owned()
        };
        (0..300)
            .map(|_| RawQuad {
                s: pick(),
                p: pick(),
                o: pick(),
                g: pick(),
            })
            .collect()
    }

    #[test]
    fn interning_the_same_spelling_gives_the_same_id() {
        let mut terms = TermInterner::new();
        let a = terms.intern("<http://e.org/a>".into()).unwrap();
        let b = terms.intern("\"b\"@en".into()).unwrap();
        assert_eq!(terms.intern("<http://e.org/a>".into()).unwrap(), a);
        assert_ne!(a, b);
        assert_eq!(terms.len(), 2);
    }

    #[test]
    fn cmp_terms_agrees_with_raw_quad_order() {
        let quads = pool_quads();
        let mut terms = TermInterner::new();
        let ids: Vec<[u32; 4]> = quads
            .iter()
            .map(|q| terms.intern_quad(q.clone()).unwrap())
            .collect();
        let as_terms = |q: &RawQuad| [q.s.clone(), q.p.clone(), q.o.clone(), q.g.clone()];
        for (i, (a, a_ids)) in quads.iter().zip(&ids).enumerate() {
            for (j, (b, b_ids)) in quads.iter().zip(&ids).enumerate() {
                let (a_terms, b_terms) = (as_terms(a), as_terms(b));
                for (role, ((x, y), (ta, tb))) in a_ids
                    .iter()
                    .zip(b_ids)
                    .zip(a_terms.iter().zip(&b_terms))
                    .enumerate()
                {
                    assert_eq!(
                        terms.cmp_terms(*x, *y),
                        ta.cmp(tb),
                        "quad {i} against quad {j}, role {role}"
                    );
                }
            }
        }
    }

    #[test]
    fn finish_ranks_terms_in_byte_order() {
        // Interned in an order that is not byte order.
        let arrival = ["<b>", "\"é\"", "", "<ab>", "<b>", "_:b0", "<a>", ""];
        let mut terms = TermInterner::new();
        let ids: Vec<u32> = arrival
            .iter()
            .map(|t| terms.intern((*t).to_owned()).unwrap())
            .collect();
        let frozen = terms.finish();
        let sorted: Vec<&str> = frozen.sorted.iter().map(|t| &**t).collect();
        assert_eq!(sorted, ["", "\"é\"", "<a>", "<ab>", "<b>", "_:b0"]);
        for (term, id) in arrival.iter().zip(&ids) {
            let rank = frozen.rank_of[*id as usize] as usize;
            assert_eq!(&*frozen.sorted[rank], *term, "id {id}");
        }
    }

    /// The heap block a term of `len` bytes takes: its bytes and the
    /// allocator's eight-byte header, in 16-byte steps, at least 32.
    fn block(len: usize) -> u64 {
        (len + 8).next_multiple_of(16).max(32) as u64
    }

    /// A new term costs at least its heap block and the 24 bytes a term
    /// takes in the freeze (more when it grows the id vector or the table);
    /// a term already held costs nothing.
    #[test]
    fn the_cost_grows_with_each_new_term_and_not_with_a_repeat() {
        let mut terms = TermInterner::new();
        assert_eq!(terms.cost(), 0);
        let long = format!("\"{}\"", "x".repeat(100));
        for term in ["", "<a>", long.as_str(), "\"é\"@fr", "_:b0"] {
            let before = terms.cost();
            terms.intern(term.to_owned()).unwrap();
            let after = terms.cost();
            assert!(
                after >= before + block(term.len()) + 24,
                "{term:?}: {before} -> {after}"
            );
            terms.intern(term.to_owned()).unwrap();
            assert_eq!(terms.cost(), after, "{term:?} again");
        }
    }

    /// A cleared interner holds no term and hands out ids from 0 again, but
    /// keeps its vector's and table's allocations, which its cost goes on
    /// counting: refilled with the same terms, it costs what it did.
    #[test]
    fn a_cleared_interner_numbers_from_zero_and_keeps_its_capacity() {
        let words: Vec<String> = (0..100).map(|i| format!("<http://e.org/{i}>")).collect();
        let mut terms = TermInterner::new();
        for word in &words {
            terms.intern(word.clone()).unwrap();
        }
        let full = terms.cost();
        terms.clear();
        assert_eq!(terms.len(), 0);
        assert!(terms.cost() < full);
        assert!(
            terms.cost() > TermInterner::new().cost(),
            "the allocations are kept"
        );
        for (id, word) in words.iter().enumerate() {
            assert_eq!(terms.intern(word.clone()).unwrap(), id as u32, "{word}");
        }
        assert_eq!(terms.cost(), full, "refilled within its allocations");
    }

    /// `sorted_ids` lists every id once, in its term's byte order, and
    /// `term` reads the term an id names.
    #[test]
    fn sorted_ids_list_the_ids_in_their_terms_byte_order() {
        let mut terms = TermInterner::new();
        for quad in pool_quads() {
            terms.intern_quad(quad).unwrap();
        }
        let listed: Vec<&str> = terms
            .sorted_ids()
            .into_iter()
            .map(|id| terms.term(id))
            .collect();
        let mut want = POOL.to_vec();
        want.sort_unstable();
        assert_eq!(listed, want);
    }

    #[test]
    fn the_term_cap_refuses_the_term_past_it() {
        let _cap = crate::store::test_hooks::TermCap::set(3);
        let mut terms = TermInterner::new();
        for t in ["<a>", "<b>", "<c>"] {
            terms.intern(t.into()).unwrap();
        }
        assert!(
            terms.intern("<b>".into()).is_ok(),
            "a held term is not a new one"
        );
        let error = terms.intern("<d>".into()).unwrap_err();
        assert!(
            matches!(&error, VortexRdfError::Serialization(m)
                if m == "Dictionary of 4 unique terms exceeds the supported maximum (3)"),
            "{error}"
        );
        assert_eq!(terms.len(), 3, "the refused term is not held");
    }
}
