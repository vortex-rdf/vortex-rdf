package org.vortexrdf;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import org.vortexrdf.TermDictionary.CodeRange;

/**
 * A dictionary's type sections, in code order ({@link TermDictionary#sections()}): which codes are of which term class,
 * language tag or datatype. {@link #list()} is a copy, which outlives the store; the lookups ask the store, answer
 * sections of that list and fail with {@link IllegalStateException} after the store is closed. The store holds its
 * sections in memory, so no lookup reads its file.
 */
public final class TypeSections {
	/** The longs a section crosses as: first code, valued end, end, long fractions and number of columns. */
	private static final int LONGS = 5;

	private final VortexRdfStore store;
	private final List<TypeSection> list;

	/** The sections {@code list} of the dictionary of {@code store}, as {@link #read} reads them. */
	TypeSections(VortexRdfStore store, List<TypeSection> list) {
		this.store = store;
		this.list = list;
	}

	/**
	 * The sections of what {@link Native#sections} answers. An answer of another shape, or one that names a class or a
	 * column no constant spells, is a {@link VortexException}.
	 */
	static List<TypeSection> read(Object[] answer) {
		String[] texts = (String[]) answer[0];
		String[] names = (String[]) answer[1];
		long[] longs = (long[]) answer[2];
		int count = longs.length / LONGS;
		if (longs.length != LONGS * count || texts.length != 2 * count) {
			throw new VortexException("sections: " + longs.length + " longs and " + texts.length
					+ " classes and labels answered, not " + LONGS + " and 2 per section");
		}
		List<TypeSection> sections = new ArrayList<>(count);
		int named = 0;
		for (int i = 0; i < count; i++) {
			long start = longs[LONGS * i];
			long valuedEnd = longs[LONGS * i + 1];
			long end = longs[LONGS * i + 2];
			if (start < 0 || valuedEnd < start || end < valuedEnd) {
				throw new VortexException("sections: section " + i + "'s codes " + start + ", " + valuedEnd + ", " + end
						+ " are no ranges");
			}
			List<ValueColumn> columns = new ArrayList<>();
			for (long left = longs[LONGS * i + 4]; left > 0 && named < names.length; left--) {
				columns.add(ValueColumn.of(names[named++]));
			}
			if (columns.size() != longs[LONGS * i + 4]) {
				throw new VortexException("sections: " + names.length + " columns answered, fewer than the sections fill");
			}
			sections.add(new TypeSection(i, TermClass.of(texts[2 * i]), texts[2 * i + 1], columns,
					CodeRange.of(start, end), CodeRange.of(start, valuedEnd), CodeRange.of(valuedEnd, end),
					longs[LONGS * i + 3] != 0));
		}
		if (named != names.length) {
			throw new VortexException("sections: " + names.length + " columns answered, more than the sections fill");
		}
		return List.copyOf(sections);
	}

	/** {@return the sections, in code order; unmodifiable} */
	public List<TypeSection> list() {
		return list;
	}

	/**
	 * {@return the section holding a code; empty for a code no term has}
	 *
	 * @param code the code to find
	 */
	public Optional<TypeSection> sectionOfCode(long code) {
		return at(store.callInt(h -> Native.sectionOfCode(h, code)));
	}

	/**
	 * {@return the section of a class with a label; empty where the dictionary has none}
	 *
	 * @param termClass the class of the section's terms
	 * @param label the language tag or the datatype IRI of the section's terms, as spelled; {@code ""} in a class of one
	 *     section
	 */
	public Optional<TypeSection> find(TermClass termClass, String label) {
		Objects.requireNonNull(termClass, "termClass");
		Objects.requireNonNull(label, "label");
		// A label with an unpaired surrogate would cross as another one; no section has it.
		boolean crosses = TermDictionary.hasUtf8(label);
		return at(store.callInt(h -> crosses ? Native.findSection(h, termClass.spelling(), label) : -1));
	}

	/**
	 * {@return the sections of a class, in code order; none for a class no term has}
	 *
	 * @param termClass the class of the sections' terms
	 */
	public List<TypeSection> sectionsOfClass(TermClass termClass) {
		Objects.requireNonNull(termClass, "termClass");
		return at(store.call(h -> Native.sectionsOfClass(h, termClass.spelling())));
	}

	/**
	 * {@return the sections of the language tags a language range matches, as SPARQL's {@code langMatches} matches them,
	 * and of those it leaves undecided}
	 *
	 * @param range the BCP 47 language range, such as {@code "en"}, or {@code "*"} for any tag
	 * @throws IllegalArgumentException if {@code range} has an unpaired surrogate
	 */
	public LangSections langRange(String range) {
		Objects.requireNonNull(range, "range");
		if (!TermDictionary.hasUtf8(range)) {
			throw new IllegalArgumentException("the language range has an unpaired surrogate");
		}
		Object[] answer = store.call(h -> Native.langRange(h, range));
		return new LangSections(at((long[]) answer[0]), at((long[]) answer[1]));
	}

	/** The section at an index a lookup answered; empty for -1. */
	private Optional<TypeSection> at(int index) {
		return index < 0 ? Optional.empty() : Optional.of(list.get(index));
	}

	/** The sections of the runs of indexes a lookup answered, each run its start then its end. */
	private List<TypeSection> at(long[] runs) {
		List<TypeSection> sections = new ArrayList<>();
		for (CodeRange run : CodeRange.listOf(runs)) {
			sections.addAll(list.subList((int) run.start(), (int) run.end()));
		}
		return List.copyOf(sections);
	}

	/**
	 * The answer of {@link #langRange}: the sections whose language tag the range matches and those it leaves undecided,
	 * each in code order and unmodifiable. A language-tagged section in neither does not match.
	 */
	public static final class LangSections {
		private final List<TypeSection> passed;
		private final List<TypeSection> undecided;

		private LangSections(List<TypeSection> passed, List<TypeSection> undecided) {
			this.passed = passed;
			this.undecided = undecided;
		}

		/** {@return the sections whose tag the range matches} */
		public List<TypeSection> passed() {
			return passed;
		}

		/**
		 * {@return the sections {@code langMatches} leaves undecided, for the caller to test: those of a tag, or of every
		 * tag where the range is, outside ASCII letters, digits and hyphens}
		 */
		public List<TypeSection> undecided() {
			return undecided;
		}
	}
}
