package org.vortexrdf;

/**
 * A column of a dictionary's values, which the terms of a {@link TypeSection} fill: the value of each literal of its
 * type, by code (docs/file-format.md, §5).
 */
public enum ValueColumn {
	/** {@code xsd:boolean} values. */
	BOOLEAN("boolean"),
	/** The values of the XSD integer types, of 64 bits. */
	INT("int"),
	/** {@code xsd:decimal} values, exact. */
	DECIMAL("decimal"),
	/** {@code xsd:float} values. */
	FLOAT("float"),
	/** {@code xsd:double} values. */
	DOUBLE("double"),
	/** The number the text of a literal of any other datatype spells, as a double. */
	NUMBER("number"),
	/**
	 * {@code xsd:dateTime} values, in microseconds from 1970-01-01T00:00:00: of UTC with a timezone, of the local time
	 * without one.
	 */
	DATETIME("datetime"),
	/** The days of the {@code xsd:date} values, as written, from 1970-01-01. */
	DATE("date"),
	/** The timezones of the dates and dateTimes that have one, in minutes east of UTC. */
	TZ_OFFSET("tz_offset");

	private final String spelling;

	ValueColumn(String spelling) {
		this.spelling = spelling;
	}

	/** {@return the column's name in the library and in a file, such as {@code "tz_offset"}} */
	public String spelling() {
		return spelling;
	}

	/** The column the library names {@code spelling}; one no constant has is a {@link VortexException}. */
	static ValueColumn of(String spelling) {
		for (ValueColumn column : values()) {
			if (column.spelling.equals(spelling)) {
				return column;
			}
		}
		throw new VortexException("sections: an unknown value column answered: " + spelling);
	}
}
