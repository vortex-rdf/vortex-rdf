//! The out-of-core build's term interner: every distinct term of a build
//! held once under a provisional `u32` id, handed out in arrival order, with
//! the term behind an id at hand, so ids compare in their terms' order
//! ([`TermInterner::cmp_terms`]) and a quad kept as four ids sorts in its
//! terms' order. [`TermInterner::finish`] ranks the terms in the build's
//! order ([`TermOrder`]) and maps every id to its term's rank.
//!
//! Terms are interned by the exact spelling given, so the input must be
//! canonical (as a builder's is): equal ids are equal terms, and a quad's
//! four ids name it.
//!
//! The interner holds one batch of a build's terms
//! ([`batches`](super::batches)): a batch closes before its ids pass a
//! `u32`, and the interner is cleared for the next, so a build holds no
//! more terms at once than its budget's term share.

use std::cmp::Ordering;
use std::hash::BuildHasher;

use hashbrown::{DefaultHashBuilder, HashTable};

use crate::store::RawQuad;
use crate::store::layouts::LayoutStrategy;
use crate::store::layouts::dictionary::order::sort::{SortKey, sort_positions};

/// The order a build ranks its terms in, which its rows sort by: the order
/// its layout's readers search.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TermOrder {
    /// The spellings' byte order, the order of [`RawQuad`]'s derived `Ord`:
    /// a string layout's rows hold the spellings.
    Bytes,
    /// The dictionary's order, by type and then by value
    /// ([`order`](crate::store::layouts::dictionary::order)): the Dictionary
    /// layout's rows hold codes, which rank the terms in it.
    Dictionary,
}

impl TermOrder {
    /// The order `layout`'s builds rank their terms in.
    pub(crate) fn of(layout: LayoutStrategy) -> Self {
        match layout {
            LayoutStrategy::Dictionary => TermOrder::Dictionary,
            LayoutStrategy::Default | LayoutStrategy::TypedObject => TermOrder::Bytes,
        }
    }

    /// What a term's comparisons take beside it in this order: its
    /// [`SortKey`] in the dictionary's order, nothing in byte order.
    pub(crate) fn key_of(self, term: &str) -> Option<SortKey> {
        match self {
            TermOrder::Bytes => None,
            TermOrder::Dictionary => Some(SortKey::of(term)),
        }
    }
}

/// `a` against `b`, each beside what [`TermOrder::key_of`] gave it in one
/// order.
pub(crate) fn cmp_keyed(a: (&str, Option<&SortKey>), b: (&str, Option<&SortKey>)) -> Ordering {
    match (a.1, b.1) {
        (Some(key), Some(other)) => key.cmp(a.0, other, b.0),
        _ => a.0.cmp(b.0),
    }
}

/// The bytes an id takes in the id vector: its term's box.
const SLOT_BYTES: u64 = size_of::<Box<str>>() as u64;

/// The bytes an id's sort key takes, in the dictionary's order.
const KEY_BYTES: u64 = size_of::<SortKey>() as u64;

/// The quad spiller's sort scratch an id: two `u32`s (`QuadSpiller`).
const SORT_SCRATCH_BYTES: u64 = 2 * size_of::<u32>() as u64;

/// What the freeze takes a term ([`TermInterner::finish`]): its id in
/// `order`, its rank in `rank_of` and its box in the sorted vector.
const FREEZE_BYTES: u64 = 2 * size_of::<u32>() as u64 + SLOT_BYTES;

/// What a sort into the dictionary's order takes a term beside
/// [`FREEZE_BYTES`]: its id in its section's group, which grows by
/// doubling ([`sort_positions`]).
const GROUP_BYTES: u64 = 2 * size_of::<u32>() as u64;

/// The heap block a term of `len` bytes takes: its bytes and the
/// allocator's eight-byte header, in 16-byte steps, at least 32.
fn term_block(len: usize) -> u64 {
    (len as u64 + 8).next_multiple_of(16).max(32)
}

/// Every distinct term of a build (or of one batch of a build) once, by
/// provisional id: `terms[id]` is the term `id` names, and `index` finds the
/// id of a term by hashing it.
pub(crate) struct TermInterner {
    terms: Vec<Box<str>>,
    /// Each id's sort key, read once as its term arrives, in the
    /// dictionary's order; `None` in byte order, which compares the terms
    /// alone.
    keys: Option<Vec<SortKey>>,
    /// The ids, keyed by the hash of the term each names.
    index: HashTable<u32>,
    hasher: DefaultHashBuilder,
    /// The heap blocks of the terms held ([`term_block`]), summed as they
    /// arrive, for [`cost`](Self::cost).
    blocks: u64,
}

/// A build's terms ranked: `sorted[rank]` is the term of that rank in the
/// build's order, and `rank_of[id]` the rank of the term provisional id `id`
/// named.
pub(crate) struct FrozenTerms {
    pub(crate) sorted: Vec<Box<str>>,
    pub(crate) rank_of: Vec<u32>,
}

impl TermInterner {
    /// An interner of no terms, which compares and ranks them in `order`.
    pub(crate) fn new(order: TermOrder) -> Self {
        Self {
            terms: Vec::new(),
            keys: match order {
                TermOrder::Bytes => None,
                TermOrder::Dictionary => Some(Vec::new()),
            },
            index: HashTable::new(),
            hasher: DefaultHashBuilder::default(),
            blocks: 0,
        }
    }

    /// The id of `term`: the one an equal term already has, else the next
    /// id, `term` moved in. Its batch closes before its ids pass a `u32`
    /// (`MAX_BATCH_TERMS`), so every id fits one.
    pub(crate) fn intern(&mut self, term: String) -> u32 {
        let hash = self.hasher.hash_one(term.as_str());
        let terms = &self.terms;
        if let Some(&id) = self.index.find(hash, |&id| *terms[id as usize] == *term) {
            return id;
        }
        debug_assert!(
            self.terms.len() < u32::MAX as usize,
            "a batch closes before its ids pass a u32"
        );
        let id = self.terms.len() as u32;
        // The term goes in first, so the table's rehash, which hashes the
        // terms behind the ids it holds, can read every id, the new one too.
        self.blocks += term_block(term.len());
        if let Some(keys) = &mut self.keys {
            keys.push(SortKey::of(&term));
        }
        self.terms.push(term.into_boxed_str());
        let (terms, hasher) = (&self.terms, &self.hasher);
        self.index
            .insert_unique(hash, id, |&id| hasher.hash_one(&*terms[id as usize]));
        id
    }

    /// The ids of `quad`'s terms, in `[s, p, o, g]` order.
    pub(crate) fn intern_quad(&mut self, quad: RawQuad) -> [u32; 4] {
        let RawQuad { s, p, o, g } = quad;
        [
            self.intern(s),
            self.intern(p),
            self.intern(o),
            self.intern(g),
        ]
    }

    /// How many distinct terms are held.
    pub(crate) fn len(&self) -> usize {
        self.terms.len()
    }

    /// Two ids in their terms' order, the build's ([`TermOrder`]). Equal
    /// ids are equal without reading the term, and distinct ids name
    /// distinct terms, so never compare `Equal`.
    pub(crate) fn cmp_terms(&self, a: u32, b: u32) -> Ordering {
        if a == b {
            return Ordering::Equal;
        }
        let (x, y) = (&*self.terms[a as usize], &*self.terms[b as usize]);
        match &self.keys {
            Some(keys) => keys[a as usize].cmp(x, &keys[b as usize], y),
            None => x.cmp(y),
        }
    }

    /// Sort `ids` into their terms' order: in the dictionary's order by
    /// section first, each section then on its keys ([`sort_positions`]).
    pub(crate) fn sort_ids(&self, ids: &mut [u32]) {
        let terms = &self.terms;
        match &self.keys {
            Some(keys) => sort_positions(ids, keys, |id| &terms[id as usize]),
            None => ids.sort_unstable_by(|&a, &b| terms[a as usize].cmp(&terms[b as usize])),
        }
    }

    /// The terms in the build's order beside each id's rank. Each term is
    /// moved into its place, never copied, and the id index is freed first.
    pub(crate) fn finish(self) -> FrozenTerms {
        // A batch's ids fit a `u32`, and so do its ranks.
        let order = self.sorted_ids();
        let Self {
            mut terms,
            keys,
            index,
            ..
        } = self;
        drop((index, keys));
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
/// the build's order, and the clearing that starts the next batch.
impl TermInterner {
    /// The batch's peak memory, estimated as it grows: each term's heap
    /// block, the id vector at twice its capacity (a doubling holds both
    /// buffers), the table at three times its allocation (its next rehash
    /// holds it beside one twice its size), the quad spiller's sort scratch
    /// an id, and what the freeze takes a term; in the dictionary's order
    /// the key vector too, at twice its capacity, and what its sort takes a
    /// term. Allocations count at their capacities, so a growth counts when
    /// it happens.
    pub(crate) fn cost(&self) -> u64 {
        let slots = self.terms.capacity() as u64;
        let terms = self.terms.len() as u64;
        let keyed = self.keys.as_ref().map_or(0, |keys| {
            2 * KEY_BYTES * keys.capacity() as u64 + GROUP_BYTES * terms
        });
        self.blocks
            + 2 * SLOT_BYTES * slots
            + 3 * self.index.allocation_size() as u64
            + SORT_SCRATCH_BYTES * slots
            + FREEZE_BYTES * terms
            + keyed
    }

    /// Forget every term, keeping allocations the size of what was held for
    /// the next batch, whose ids start again from 0. No larger ones: the
    /// growth that takes a batch past its share leaves allocations that can
    /// cost the share by themselves, and every quad after it would close a
    /// batch.
    pub(crate) fn clear(&mut self) {
        let held = self.terms.len();
        self.terms.clear();
        self.terms.shrink_to(held);
        if let Some(keys) = &mut self.keys {
            keys.clear();
            keys.shrink_to(held);
        }
        self.index.clear();
        self.index
            .shrink_to(held, |_| unreachable!("a cleared table rehashes no id"));
        self.blocks = 0;
    }

    /// Every id once, in its term's order, the build's.
    pub(crate) fn sorted_ids(&self) -> Vec<u32> {
        // A batch closes before its ids pass a `u32`.
        let mut order: Vec<u32> = (0..self.terms.len() as u32).collect();
        self.sort_ids(&mut order);
        order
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
        let mut terms = TermInterner::new(TermOrder::Bytes);
        let a = terms.intern("<http://e.org/a>".into());
        let b = terms.intern("\"b\"@en".into());
        assert_eq!(terms.intern("<http://e.org/a>".into()), a);
        assert_ne!(a, b);
        assert_eq!(terms.len(), 2);
    }

    #[test]
    fn cmp_terms_agrees_with_raw_quad_order() {
        let quads = pool_quads();
        let mut terms = TermInterner::new(TermOrder::Bytes);
        let ids: Vec<[u32; 4]> = quads.iter().map(|q| terms.intern_quad(q.clone())).collect();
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
        let mut terms = TermInterner::new(TermOrder::Bytes);
        let ids: Vec<u32> = arrival
            .iter()
            .map(|t| terms.intern((*t).to_owned()))
            .collect();
        let frozen = terms.finish();
        let sorted: Vec<&str> = frozen.sorted.iter().map(|t| &**t).collect();
        assert_eq!(sorted, ["", "\"é\"", "<a>", "<ab>", "<b>", "_:b0"]);
        for (term, id) in arrival.iter().zip(&ids) {
            let rank = frozen.rank_of[*id as usize] as usize;
            assert_eq!(&*frozen.sorted[rank], *term, "id {id}");
        }
    }

    /// In the dictionary's order two ids compare as their terms do in it,
    /// and a sort of ids puts them in it: by type, then by value, where
    /// their bytes order them otherwise.
    #[test]
    fn ids_compare_and_sort_in_the_dictionarys_order() {
        use crate::store::layouts::dictionary::order::cmp_terms;
        use crate::store::layouts::dictionary::order::testing::{in_order, mixed_terms};

        let spelled = mixed_terms();
        let mut terms = TermInterner::new(TermOrder::Dictionary);
        let ids: Vec<u32> = spelled.iter().map(|t| terms.intern(t.clone())).collect();
        for (a, x) in ids.iter().zip(&spelled) {
            for (b, y) in ids.iter().zip(&spelled) {
                assert_eq!(
                    terms.cmp_terms(*a, *b),
                    cmp_terms(x, y),
                    "{x:?} against {y:?}"
                );
            }
        }
        let want = in_order(spelled);
        assert!(
            want.windows(2).any(|pair| pair[0] > pair[1]),
            "not byte order"
        );
        let listed: Vec<&str> = terms
            .sorted_ids()
            .into_iter()
            .map(|id| terms.term(id))
            .collect();
        assert_eq!(listed, want);
        // A sort of some of the ids, as a spilled run's distinct terms.
        let mut some: Vec<u32> = ids.iter().copied().step_by(3).collect();
        terms.sort_ids(&mut some);
        let listed: Vec<&str> = some.iter().map(|&id| terms.term(id)).collect();
        let want: Vec<&str> = want
            .iter()
            .map(String::as_str)
            .filter(|term| listed.contains(term))
            .collect();
        assert_eq!(listed, want);
    }

    /// In the dictionary's order the freeze ranks the terms in it, and a
    /// cleared interner keys its next batch's terms afresh.
    #[test]
    fn finish_ranks_terms_in_the_dictionarys_order() {
        let arrival = [
            "<b>",
            "\"10\"^^<http://www.w3.org/2001/XMLSchema#integer>",
            "",
            "\"9\"^^<http://www.w3.org/2001/XMLSchema#integer>",
            "_:b0",
            "\"z\"",
            "<a>",
            "\"a\"@en",
        ];
        let mut terms = TermInterner::new(TermOrder::Dictionary);
        // A first batch, of other terms and more of them, cleared.
        for i in 0..20 {
            terms.intern(format!(
                "\"{i}\"^^<http://www.w3.org/2001/XMLSchema#double>"
            ));
        }
        terms.clear();
        let ids: Vec<u32> = arrival
            .iter()
            .map(|t| terms.intern((*t).to_owned()))
            .collect();
        let frozen = terms.finish();
        let sorted: Vec<&str> = frozen.sorted.iter().map(|t| &**t).collect();
        assert_eq!(
            sorted,
            [
                "",
                "\"z\"",
                "\"a\"@en",
                "\"9\"^^<http://www.w3.org/2001/XMLSchema#integer>",
                "\"10\"^^<http://www.w3.org/2001/XMLSchema#integer>",
                "<a>",
                "<b>",
                "_:b0",
            ]
        );
        for (term, id) in arrival.iter().zip(&ids) {
            let rank = frozen.rank_of[*id as usize] as usize;
            assert_eq!(&*frozen.sorted[rank], *term, "id {id}");
        }
    }

    /// In the dictionary's order a new term costs its key and its place in
    /// its sort beside what it costs in byte order: at least 40 bytes more.
    #[test]
    fn the_cost_counts_a_terms_key_in_the_dictionarys_order() {
        let mut by_bytes = TermInterner::new(TermOrder::Bytes);
        let mut keyed = TermInterner::new(TermOrder::Dictionary);
        for i in 0..1_000u64 {
            let term = format!("<http://e.org/{i}>");
            by_bytes.intern(term.clone());
            keyed.intern(term);
            let terms = i + 1;
            assert!(
                keyed.cost() >= by_bytes.cost() + 40 * terms,
                "{terms} terms: {} against {}",
                keyed.cost(),
                by_bytes.cost()
            );
        }
        let full = keyed.cost();
        keyed.clear();
        assert!(keyed.cost() < full);
        assert!(
            keyed.cost() > by_bytes.cost() - by_bytes.blocks,
            "the keys' allocation is kept"
        );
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
        let mut terms = TermInterner::new(TermOrder::Bytes);
        assert_eq!(terms.cost(), 0);
        let long = format!("\"{}\"", "x".repeat(100));
        for term in ["", "<a>", long.as_str(), "\"é\"@fr", "_:b0"] {
            let before = terms.cost();
            terms.intern(term.to_owned());
            let after = terms.cost();
            assert!(
                after >= before + block(term.len()) + 24,
                "{term:?}: {before} -> {after}"
            );
            terms.intern(term.to_owned());
            assert_eq!(terms.cost(), after, "{term:?} again");
        }
    }

    /// A cleared interner holds no term and hands out ids from 0 again, but
    /// keeps allocations the size of what it held, which its cost goes on
    /// counting: refilled with the same terms it grows none of them, and
    /// costs no more than it did.
    #[test]
    fn a_cleared_interner_numbers_from_zero_and_keeps_room_for_its_terms() {
        let words: Vec<String> = (0..100).map(|i| format!("<http://e.org/{i}>")).collect();
        let mut terms = TermInterner::new(TermOrder::Bytes);
        for word in &words {
            terms.intern(word.clone());
        }
        let full = terms.cost();
        terms.clear();
        assert_eq!(terms.len(), 0);
        assert!(terms.cost() < full);
        assert!(
            terms.cost() > TermInterner::new(TermOrder::Bytes).cost(),
            "the allocations are kept"
        );
        let (slots, table) = (terms.terms.capacity(), terms.index.allocation_size());
        for (id, word) in words.iter().enumerate() {
            assert_eq!(terms.intern(word.clone()), id as u32, "{word}");
        }
        assert_eq!(terms.terms.capacity(), slots, "refilled within its vector");
        assert_eq!(terms.index.allocation_size(), table, "and its table");
        assert!(terms.cost() <= full, "{} past {full}", terms.cost());
    }

    /// `sorted_ids` lists every id once, in its term's byte order, and
    /// `term` reads the term an id names.
    #[test]
    fn sorted_ids_list_the_ids_in_their_terms_byte_order() {
        let mut terms = TermInterner::new(TermOrder::Bytes);
        for quad in pool_quads() {
            terms.intern_quad(quad);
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
}
