package org.vortexrdf;

/**
 * What the terms of a {@link TypeSection} are, in the order of their codes (docs/file-format.md, §5.1). A class holds
 * one section, or one per language tag or datatype, its {@link TypeSection#label}.
 */
public enum TermClass {
	/** The default graph's name, {@code ""}. */
	DEFAULT_GRAPH("default-graph"),
	/** Plain literals and {@code xsd:string} ones, by lexical form. */
	STRING("string"),
	/** Language-tagged literals, a section per tag, by lexical form. */
	LANG_STRING("lang-string"),
	/** {@code xsd:boolean}, by value. */
	BOOLEAN("boolean"),
	/** The XSD numeric datatypes, a section each, by value. */
	NUMERIC("numeric"),
	/**
	 * {@code xsd:date} and {@code xsd:dateTime} without a timezone, a section each, by local time; and the literals of
	 * the two that have no value and no allowed form with a timezone.
	 */
	TEMPORAL("temporal"),
	/** {@code xsd:date} and {@code xsd:dateTime} with a timezone, a section each, by instant, a date's its first. */
	TEMPORAL_ZONED("temporal-zoned"),
	/** Every other datatype, a section each, by the number its text spells. */
	DATATYPE("datatype"),
	/** A literal that does not split into a lexical form and a suffix. */
	MALFORMED("malformed"),
	/** IRIs, by the text between the brackets. */
	IRI("iri"),
	/** Blank nodes, by label. */
	BLANK("blank"),
	/** Any other spelling, which no store this library builds holds. */
	FOREIGN("foreign");

	private final String spelling;

	TermClass(String spelling) {
		this.spelling = spelling;
	}

	/** {@return the class's name in the library and in a file, such as {@code "default-graph"}} */
	public String spelling() {
		return spelling;
	}

	/** The class the library names {@code spelling}; one no constant has is a {@link VortexException}. */
	static TermClass of(String spelling) {
		for (TermClass termClass : values()) {
			if (termClass.spelling.equals(spelling)) {
				return termClass;
			}
		}
		throw new VortexException("sections: an unknown term class answered: " + spelling);
	}
}
