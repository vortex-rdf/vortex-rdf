package org.vortexrdf;

import java.util.Objects;

/**
 * A SPARQL condition on a term, which a {@link TermDictionary} tests over term codes ({@link TermDictionary#filterCodes},
 * {@link TermDictionary#filterCodesAll}, {@link TermDictionary#filterRanges},
 * {@link TermDictionary#filterRangesAll}): a kind, its argument and the string kinds' options. The kinds are those of
 * Python's {@code TermDict.filter_codes} (docs/matching.md, §15.4):
 *
 * <ul>
 * <li>{@code is_literal}, {@code is_iri}, {@code is_blank}, whose argument is ignored ({@code ""}, say);
 * <li>{@code datatype}, of an IRI with or without angle brackets; {@code lang}, of a language tag;
 * {@code lang_matches}, of a BCP 47 language range, as SPARQL's {@code langMatches};
 * <li>{@code num_lt}, {@code num_le}, {@code num_gt}, {@code num_ge}, {@code num_eq}, {@code num_ne}, of a numeric
 * literal's N-Triples spelling or a bare number typed by its syntax ({@code 5} an integer, {@code 1.5} a decimal,
 * {@code 1e3} a double), compared by value as SPARQL 1.1 compares numbers;
 * <li>{@code date_lt}, {@code date_le}, {@code date_gt}, {@code date_ge}, {@code date_eq}, {@code date_ne},
 * {@code datetime_lt}, {@code datetime_le}, {@code datetime_gt}, {@code datetime_ge}, {@code datetime_eq},
 * {@code datetime_ne}, of an {@code xsd:date} or {@code xsd:dateTime} constant, an N-Triples literal of that datatype
 * or its bare lexical form. Two values that both have a timezone compare as instants, a date by its first moment, and
 * two that both have none in local time; where only one has a timezone, every operator is undecided. A value the
 * dictionary does not hold (a dateTime finer than a microsecond, a date or dateTime out of the stored range) is
 * undecided, and a constant out of that range leaves every value undecided. A dateTime constant between two
 * microseconds, as an engine's {@code NOW()} can be, leaves a term at either decided only where both give one verdict.
 * Ordering a literal of another datatype (a date against a dateTime included) or one whose form its datatype does not
 * allow fails, and so does {@code =}, while {@code !=} leaves both undecided; an {@code xsd:dateTimeStamp} is undecided
 * against a dateTime, and an IRI or a blank node passes {@code !=} and fails the rest;
 * <li>the string kinds: {@code str_prefix}, of the prefix as it is; {@code contains}, {@code strstarts} and
 * {@code strends}, of the constant's strict N-Triples spelling; {@code regex}, of the pattern as written, with its
 * {@link #flags}. A pattern outside the subset a dictionary evaluates (Python's {@code filter_codes} lists it), and
 * flag {@code i} on a non-ASCII pattern, leave every candidate undecided; one with flag {@code i}, a shorthand such
 * as {@code \d} or {@code \b} decides ASCII texts only.
 * </ul>
 *
 * <p>A string kind reads a string literal's text, or with {@link #asStr} SPARQL's {@code STR()} of any term, and with
 * a {@link #caseMap} that text lower- or upper-cased first: {@code contains} with both is
 * {@code CONTAINS(LCASE(STR(?x)), c)}. No other kind takes an option.
 *
 * <p>A value: any strings build one, and a dictionary checks it when it tests it, where an unknown kind, an argument
 * the kind cannot read and an option it does not take raise {@link IllegalArgumentException} with the native message:
 * the checks Python's {@code TermPredicate} makes when it is built, raising {@code ValueError}. Each option's method
 * answers a new predicate and leaves this one as it was.
 *
 * @param kind the kind, such as {@code "num_gt"} or {@code "regex"}
 * @param arg the kind's argument
 * @param flags {@code regex}'s flags, as SPARQL's {@code REGEX} takes them: {@code i}, {@code s} and {@code m} apply
 *     and any other letter is ignored; {@code ""} for none
 * @param caseMap the case a string kind maps its text to before testing it; {@code null} for none
 * @param asStr whether a string kind reads {@code STR()} of any term rather than a string literal's text
 */
public record TermPredicate(String kind, String arg, String flags, CaseMap caseMap, boolean asStr) {
	/** The case a string kind maps its text to, as SPARQL's {@code LCASE} and {@code UCASE} do. */
	public enum CaseMap {
		/** Lower case: {@code LCASE}. */
		LOWER,
		/** Upper case: {@code UCASE}. */
		UPPER
	}

	/**
	 * A predicate of every argument; only {@code caseMap} may be {@code null}.
	 *
	 * @param kind the kind
	 * @param arg the kind's argument
	 * @param flags {@code regex}'s flags; {@code ""} for none
	 * @param caseMap the case a string kind maps its text to; {@code null} for none
	 * @param asStr whether a string kind reads {@code STR()} of any term
	 * @throws NullPointerException if {@code kind}, {@code arg} or {@code flags} is {@code null}
	 */
	public TermPredicate {
		Objects.requireNonNull(kind, "kind");
		Objects.requireNonNull(arg, "arg");
		Objects.requireNonNull(flags, "flags");
	}

	/**
	 * {@return the predicate of a kind and its argument, with no option}
	 *
	 * @param kind the kind
	 * @param arg the kind's argument
	 */
	public static TermPredicate of(String kind, String arg) {
		return new TermPredicate(kind, arg, "", null, false);
	}

	/**
	 * {@return this predicate with {@code regex} flags}
	 *
	 * @param flags the flags; {@code ""} for none
	 */
	public TermPredicate flags(String flags) {
		return new TermPredicate(kind, arg, flags, caseMap, asStr);
	}

	/**
	 * {@return this predicate mapping a string kind's text to a case}
	 *
	 * @param caseMap the case; {@code null} for none
	 */
	public TermPredicate caseMap(CaseMap caseMap) {
		return new TermPredicate(kind, arg, flags, caseMap, asStr);
	}

	/**
	 * {@return this predicate with a string kind reading {@code STR()} of any term, or not}
	 *
	 * @param asStr whether a string kind reads {@code STR()}
	 */
	public TermPredicate asStr(boolean asStr) {
		return new TermPredicate(kind, arg, flags, caseMap, asStr);
	}
}
