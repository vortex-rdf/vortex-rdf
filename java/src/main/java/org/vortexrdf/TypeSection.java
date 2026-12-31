package org.vortexrdf;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

import org.vortexrdf.TermDictionary.CodeRange;

/**
 * One section of a dictionary ({@link TypeSections}): the terms of one class and one language tag or datatype, whose
 * codes are one range. The terms that have a value come first, in value order, and the others, its tail, after them in
 * spelling order.
 *
 * @param index the section's position among the dictionary's sections
 * @param termClass the class of its terms
 * @param label the language tag or the datatype IRI of its terms, as spelled; {@code ""} in a class of one section
 * @param columns every column its valued terms fill, {@link #column()} first; empty when they fill none
 * @param codes its terms' codes
 * @param valued the codes of the terms the section orders by value: by the number, boolean, date or dateTime in its
 *     column (a date with a timezone by its first moment), or, in a section with no column (the strings', with a
 *     language tag or without, the IRIs', the blank nodes'), by their text; equal values in spelling order. The
 *     default graph's section, the malformed one and the foreign one have none
 * @param tail the codes of its other terms, in spelling order: those with no value its column holds, a string whose
 *     escapes do not decode, and every term of the default graph's, the malformed and the foreign section
 * @param hasLongFractions whether a valued term of an {@code xsd:decimal} section has a fraction of more than 15
 *     significant digits, which no double holds exactly
 */
public record TypeSection(int index, TermClass termClass, String label, List<ValueColumn> columns, CodeRange codes,
		CodeRange valued, CodeRange tail, boolean hasLongFractions) {
	/**
	 * A section of every field, {@code columns} copied.
	 *
	 * @param index the section's position among the dictionary's sections
	 * @param termClass the class of its terms
	 * @param label the language tag or the datatype IRI of its terms, or {@code ""}
	 * @param columns every column its valued terms fill, the one of their values first
	 * @param codes its terms' codes
	 * @param valued the codes of its valued terms
	 * @param tail the codes of its terms with no value
	 * @param hasLongFractions whether a valued decimal has a fraction of more than 15 significant digits
	 * @throws NullPointerException if any argument, or any of {@code columns}, is {@code null}
	 */
	public TypeSection {
		Objects.requireNonNull(termClass, "termClass");
		Objects.requireNonNull(label, "label");
		columns = List.copyOf(columns);
		Objects.requireNonNull(codes, "codes");
		Objects.requireNonNull(valued, "valued");
		Objects.requireNonNull(tail, "tail");
	}

	/**
	 * {@return the column holding the values of the section's valued terms, the first of {@link #columns()}; empty when
	 * they fill none}
	 */
	public Optional<ValueColumn> column() {
		return columns.stream().findFirst();
	}
}
