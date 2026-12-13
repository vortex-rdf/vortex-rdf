package org.vortexrdf;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * A read of a store: a pattern of four positions, {@code (s, p, o, g)}, each free, bound to a term or bound to a term
 * code, and what to keep of its match. Every read of {@link VortexRdfStore} takes one: {@link VortexRdfStore#count},
 * {@link VortexRdfStore#countMany}, {@link VortexRdfStore#quads}, {@link VortexRdfStore#iterateQuads},
 * {@link VortexRdfStore#matchCodes} and {@link VortexRdfStore#matchCodeChunks}.
 *
 * <p>A term is an N-Triples spelling, as in {@link VortexRdfStore}; the default graph is {@code ""}. A malformed term
 * raises {@link IllegalArgumentException} naming its position when the probe is read. A code is the store's own
 * ({@link TermDictionary}): it skips the lookup of a term the caller has already resolved. {@link VortexRdfStore#ABSENT},
 * what {@link TermDictionary#encode} answers for a term the store lacks, matches nothing, as does a code no quad holds
 * at that position. A code needs a store with a term dictionary; terms read every layout.
 *
 * <p>The match is narrowed in order: by its keeps ({@link #keep}, {@link #keepRange}), each keeping the rows whose code
 * at a position is among the codes given (a keep, too, needs a store with a term dictionary), then by its window:
 * {@link #offset} rows skipped, then at most {@link #limit} rows taken. {@code count(probe.limit(1))} tells whether any
 * quad matches, reading at most one row.
 *
 * <p>Immutable: each method answers a new probe and leaves this one as it was, so one probe can be shared and
 * reused.
 */
public final class Probe {
	/** A position of a pattern, in the order of a quad's terms. */
	public enum Position {
		/** The subject: a named or blank node. */
		SUBJECT,
		/** The predicate: a named node. */
		PREDICATE,
		/** The object: any term. */
		OBJECT,
		/** The graph: a named or blank node, or the default graph, {@code ""}. */
		GRAPH
	}

	/** A spec's kind of keep: a set of codes. */
	private static final long SET = 0;

	/** A spec's kind of keep: the half-open range of codes from its first to its second. */
	private static final long RANGE = 1;

	/** A spec's limit for none. */
	private static final long NO_LIMIT = -1;

	private static final String[] NAMES = { "s", "p", "o", "g" };

	/** The keeps of a probe that has none. */
	private static final long[] NO_KEEPS = {};

	/** Each position's term; {@code null} unless the position binds a term. */
	private final String[] terms;
	/** Each position's code; {@link VortexRdfStore#NONE} unless the position binds a code. */
	private final long[] codes;
	/** The keeps, in order, as their spec: each its position, kind, number of codes and codes. */
	private final long[] keeps;
	private final int keepCount;
	private final long offset;
	/** The most rows to take; {@link #NO_LIMIT} for every row after the offset. */
	private final long limit;

	private Probe(String[] terms, long[] codes, long[] keeps, int keepCount, long offset, long limit) {
		this.terms = terms;
		this.codes = codes;
		this.keeps = keeps;
		this.keepCount = keepCount;
		this.offset = offset;
		this.limit = limit;
	}

	/**
	 * {@return the probe of a pattern of terms, with no keep and no window}
	 *
	 * @param s the subject, or {@code null} for any
	 * @param p the predicate, or {@code null} for any
	 * @param o the object, or {@code null} for any
	 * @param g the graph, {@code ""} for the default graph, or {@code null} for any
	 */
	public static Probe of(String s, String p, String o, String g) {
		long none = VortexRdfStore.NONE;
		return new Probe(new String[] { s, p, o, g }, new long[] { none, none, none, none }, NO_KEEPS, 0, 0, NO_LIMIT);
	}

	/**
	 * {@return the probe of a pattern of codes, with no keep and no window}
	 *
	 * @param s the subject's code, or negative (such as {@link VortexRdfStore#NONE}) for any
	 * @param p the predicate's code, or negative for any
	 * @param o the object's code, or negative for any
	 * @param g the graph's code, or negative for any
	 */
	public static Probe ofCodes(long s, long p, long o, long g) {
		return new Probe(new String[4], new long[] { orNone(s), orNone(p), orNone(o), orNone(g) }, NO_KEEPS, 0, 0,
				NO_LIMIT);
	}

	/** {@return {@code code}, or {@link VortexRdfStore#NONE}, a free position, for any negative one} */
	static long orNone(long code) {
		return Math.max(code, VortexRdfStore.NONE);
	}

	/**
	 * {@return this probe with {@code position} bound to a term}
	 *
	 * @param position the position to bind
	 * @param term the term's N-Triples spelling, or {@code null} to free the position
	 */
	public Probe with(Position position, String term) {
		int i = position.ordinal();
		String[] terms = this.terms.clone();
		long[] codes = this.codes.clone();
		terms[i] = term;
		codes[i] = VortexRdfStore.NONE;
		return new Probe(terms, codes, keeps, keepCount, offset, limit);
	}

	/**
	 * {@return this probe with {@code position} bound to a code}
	 *
	 * @param position the position to bind
	 * @param code the term's code, or negative (such as {@link VortexRdfStore#NONE}) to free the position
	 */
	public Probe with(Position position, long code) {
		int i = position.ordinal();
		String[] terms = this.terms.clone();
		long[] codes = this.codes.clone();
		terms[i] = null;
		codes[i] = orNone(code);
		return new Probe(terms, codes, keeps, keepCount, offset, limit);
	}

	/**
	 * {@return this probe keeping, of the rows its earlier keeps kept, those whose code at {@code position} is one of
	 * {@code codes}} The codes may come in any order and repeat; none keeps no row.
	 *
	 * @param position the position whose code is kept
	 * @param codes the codes to keep, copied; none negative
	 * @throws IllegalArgumentException if a code is negative
	 */
	public Probe keep(Position position, long... codes) {
		Objects.requireNonNull(position, "position");
		for (long code : codes) {
			if (code < 0) {
				throw new IllegalArgumentException("a keep's codes must not be negative: " + code);
			}
		}
		return withKeep(position, SET, codes);
	}

	/**
	 * {@return this probe keeping, of the rows its earlier keeps kept, those whose code at {@code position} is from
	 * {@code start} (inclusive) to {@code end} (exclusive)} Codes rank the dictionary's spellings in byte order, so a
	 * term kind ({@link TermDictionary#ranges()}) is one such range. An {@code end} not past {@code start} keeps no row.
	 *
	 * @param position the position whose code is kept
	 * @param start the first code kept, not negative
	 * @param end one past the last code kept, not negative
	 * @throws IllegalArgumentException if {@code start} or {@code end} is negative
	 */
	public Probe keepRange(Position position, long start, long end) {
		Objects.requireNonNull(position, "position");
		if (start < 0 || end < 0) {
			throw new IllegalArgumentException("a keep range's codes must not be negative: " + start + ", " + end);
		}
		return withKeep(position, RANGE, start, end);
	}

	private Probe withKeep(Position position, long kind, long... codes) {
		long[] keeps = Arrays.copyOf(this.keeps, this.keeps.length + 3 + codes.length);
		int at = this.keeps.length;
		keeps[at] = position.ordinal();
		keeps[at + 1] = kind;
		keeps[at + 2] = codes.length;
		System.arraycopy(codes, 0, keeps, at + 3, codes.length);
		return new Probe(terms, this.codes, keeps, keepCount + 1, offset, limit);
	}

	/**
	 * {@return this probe skipping the first {@code rows} rows of its kept match}
	 *
	 * @param rows the rows to skip, not negative; 0 skips none
	 * @throws IllegalArgumentException if {@code rows} is negative
	 */
	public Probe offset(long rows) {
		return new Probe(terms, codes, keeps, keepCount, checkedOffset(rows), limit);
	}

	/** {@return {@code rows}, refused when negative} */
	private static long checkedOffset(long rows) {
		if (rows < 0) {
			throw new IllegalArgumentException("offset must not be negative: " + rows);
		}
		return rows;
	}

	/**
	 * {@return this probe taking at most {@code rows} rows after its offset}
	 *
	 * @param rows the most rows to take, not negative
	 * @throws IllegalArgumentException if {@code rows} is negative
	 */
	public Probe limit(long rows) {
		if (rows < 0) {
			throw new IllegalArgumentException("limit must not be negative: " + rows);
		}
		return new Probe(terms, codes, keeps, keepCount, offset, rows);
	}

	/** {@return the probe in brief: its bound positions (a code after {@code #}), keeps and window} */
	@Override
	public String toString() {
		StringBuilder text = new StringBuilder("Probe[");
		String separator = "";
		for (int i = 0; i < 4; i++) {
			if (terms[i] != null || codes[i] >= 0) {
				text.append(separator).append(NAMES[i]).append('=');
				text.append(terms[i] != null ? terms[i] : "#" + codes[i]);
				separator = ", ";
			}
		}
		for (int at = 0; at < keeps.length; at += 3 + (int) keeps[at + 2]) {
			long[] kept = Arrays.copyOfRange(keeps, at + 3, at + 3 + (int) keeps[at + 2]);
			text.append(separator).append("keep ").append(NAMES[(int) keeps[at]]).append(' ');
			text.append(keeps[at + 1] == RANGE ? "[" + kept[0] + ", " + kept[1] + ")" : Arrays.toString(kept));
			separator = ", ";
		}
		if (offset > 0) {
			text.append(separator).append("offset ").append(offset);
			separator = ", ";
		}
		if (limit != NO_LIMIT) {
			text.append(separator).append("limit ").append(limit);
		}
		return text.append(']').toString();
	}

	/**
	 * {@return the terms of {@code probes}, four per probe, in their order, or null when none binds a term: what
	 * {@link Native} reads them from}
	 */
	static String[] terms(List<Probe> probes) {
		String[] terms = new String[4 * probes.size()];
		for (int i = 0; i < probes.size(); i++) {
			System.arraycopy(probes.get(i).terms, 0, terms, 4 * i, 4);
		}
		for (String term : terms) {
			if (term != null) {
				return terms;
			}
		}
		return null;
	}

	/**
	 * {@return the specs of {@code probes}, one after another, in their order: what {@link Native} reads their codes,
	 * keeps and windows from} A probe's spec is its four codes ({@link VortexRdfStore#NONE} where it binds none), its
	 * offset, its limit ({@code -1} for none) and its number of keeps, then each keep's position (0 to 3), kind (0 a
	 * set of codes, 1 a range), number of codes and codes (a range's start and end).
	 */
	static long[] specs(List<Probe> probes) {
		int length = 0;
		for (Probe probe : probes) {
			length += 7 + probe.keeps.length;
		}
		long[] specs = new long[length];
		int at = 0;
		for (Probe probe : probes) {
			System.arraycopy(probe.codes, 0, specs, at, 4);
			specs[at + 4] = probe.offset;
			specs[at + 5] = probe.limit;
			specs[at + 6] = probe.keepCount;
			System.arraycopy(probe.keeps, 0, specs, at + 7, probe.keeps.length);
			at += 7 + probe.keeps.length;
		}
		return specs;
	}

	/** {@return this probe's terms, four, as {@link #terms(List)} gives them} */
	String[] terms() {
		return terms(List.of(this));
	}

	/** {@return this probe's code at {@code position} (0 to 3), {@link VortexRdfStore#NONE} unless it binds one} */
	long code(int position) {
		return codes[position];
	}

	/**
	 * {@return the rest of this probe's spec ({@link #specs(List)}) after its codes: its offset, limit, number of keeps
	 * and keeps; null when it narrows nothing, with no offset, limit or keep}
	 */
	long[] narrowing() {
		return narrowing(offset, limit, keeps, keepCount);
	}

	/**
	 * {@return the {@link #narrowing()} of {@link #ofCodes}{@code (...).offset(rows)}, built without a probe: what the
	 * store's code shortcuts send}
	 *
	 * @throws IllegalArgumentException if {@code rows} is negative
	 */
	static long[] offsetNarrowing(long rows) {
		return narrowing(checkedOffset(rows), NO_LIMIT, NO_KEEPS, 0);
	}

	private static long[] narrowing(long offset, long limit, long[] keeps, int keepCount) {
		if (offset == 0 && limit == NO_LIMIT && keepCount == 0) {
			return null;
		}
		long[] narrowing = new long[3 + keeps.length];
		narrowing[0] = offset;
		narrowing[1] = limit;
		narrowing[2] = keepCount;
		System.arraycopy(keeps, 0, narrowing, 3, keeps.length);
		return narrowing;
	}
}
