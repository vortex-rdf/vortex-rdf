package org.vortexrdf;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Objects;

/**
 * The values a {@link ValueColumn} holds for a list or a range of codes, a row a code
 * ({@link TermDictionary#valuesOfCodes}, {@link TermDictionary#valuesOfRange}). One accessor reads the values, the one
 * of the column's type: {@link #booleans}, {@link #longs}, {@link #decimalWords}, {@link #floats}, {@link #doubles},
 * {@link #ints} or {@link #shorts}; the others throw {@link IllegalStateException}. A null row, whose code has no value
 * in the column, holds 0 or {@code false}, which {@link #validity} tells from a value.
 * <p>
 * Each array is the caller's: the answer keeps no other copy. It holds no part of the store, so it outlives it.
 */
public final class CodeValues {
	/** The 64 bits of a word, which make a {@code long} unsigned. */
	private static final BigInteger WORD = BigInteger.ONE.shiftLeft(Long.SIZE).subtract(BigInteger.ONE);

	/** The most elements an array has: a JVM may refuse one within a few elements of {@link Integer#MAX_VALUE}. */
	private static final int MAX_ARRAY = Integer.MAX_VALUE - 8;

	/**
	 * The array a column's values cross in, or a fold's sums ({@link ValueSums}), the accessor that hands it out, and
	 * the kind a fold's values cross by, which {@code java/src/folds.rs} spells too.
	 */
	enum Rows {
		BOOLEANS(0, "booleans", boolean[].class, 1),
		SHORTS(1, "shorts", short[].class, 1),
		INTS(2, "ints", int[].class, 1),
		LONGS(3, "longs", long[].class, 1),
		DECIMAL_WORDS(4, "decimalWords", long[].class, 2),
		FLOATS(5, "floats", float[].class, 1),
		DOUBLES(6, "doubles", double[].class, 1);

		private final int kind;
		private final String accessor;
		private final Class<?> type;
		/** The array's elements a row. */
		private final int width;

		Rows(int kind, String accessor, Class<?> type, int width) {
			this.kind = kind;
			this.accessor = accessor;
			this.type = type;
			this.width = width;
		}

		static Rows of(ValueColumn column) {
			return switch (column) {
				case BOOLEAN -> BOOLEANS;
				case INT, DATETIME -> LONGS;
				case DECIMAL -> DECIMAL_WORDS;
				case FLOAT -> FLOATS;
				case DOUBLE, NUMBER -> DOUBLES;
				case DATE -> INTS;
				case TZ_OFFSET -> SHORTS;
			};
		}

		/** {@return the number {@link Native#foldByGroup} knows the array by} */
		int kind() {
			return kind;
		}

		/** {@return the name of the accessor that hands the array out} */
		String accessor() {
			return accessor;
		}

		/** {@return {@code array}, the answer to {@code call}; an array of another type or length is a fault} */
		Object checked(String call, Object array, int length) {
			if (!type.isInstance(array) || Array.getLength(array) != (long) width * length) {
				throw new VortexException(call + ": the answer is no " + type.getSimpleName() + " of " + width
						+ " per row for " + length + " rows");
			}
			return array;
		}
	}

	private final ValueColumn column;
	private final Rows rows;
	private final Object values;
	private final boolean[] validity;
	/** The decimal column's precision and scale; null for another column. */
	private final int[] shape;

	private CodeValues(ValueColumn column, Rows rows, Object values, boolean[] validity, int[] shape) {
		this.column = column;
		this.rows = rows;
		this.values = values;
		this.validity = validity;
		this.shape = shape;
	}

	/**
	 * The values of what {@link Native#valuesOfCodes} answers for {@code column}. An answer of another shape is a
	 * {@link VortexException}.
	 */
	static CodeValues read(ValueColumn column, Object[] answer) {
		Rows rows = Rows.of(column);
		boolean[] validity = (boolean[]) answer[1];
		int[] shape = (int[]) answer[2];
		Object values = rows.checked("values of " + column, answer[0], validity.length);
		if (column == ValueColumn.DECIMAL ? shape == null || shape.length != 2 : shape != null) {
			throw new VortexException("values of " + column + ": a precision and a scale are answered for DECIMAL alone");
		}
		return new CodeValues(column, rows, values, validity, shape);
	}

	/** Refuses a read of more rows than the array of {@code column} holds. */
	static void checkRows(ValueColumn column, long rows) {
		int most = MAX_ARRAY / Rows.of(column).width;
		if (rows > most) {
			throw new IllegalArgumentException(rows + " rows of " + column + ", where one read holds at most " + most
					+ ": read the codes in parts");
		}
	}

	/** {@return the type of {@link #array}} */
	Rows rows() {
		return rows;
	}

	/** {@return the values as they crossed, a null row's 0 or {@code false}} */
	Object array() {
		return values;
	}

	/** {@return the scale of {@link ValueColumn#DECIMAL}, 0 for another column} */
	int scaleOrZero() {
		return shape == null ? 0 : shape[1];
	}

	/** {@return the column the values are read from} */
	public ValueColumn column() {
		return column;
	}

	/** {@return the number of rows, one a code} */
	public int length() {
		return validity.length;
	}

	/**
	 * {@return whether a row holds a value; {@code false} for a null row}
	 *
	 * @param row the row to check
	 * @throws IndexOutOfBoundsException if there is no such row
	 */
	public boolean isValid(int row) {
		return validity[Objects.checkIndex(row, validity.length)];
	}

	/** {@return which rows hold a value, one element a row} */
	public boolean[] validity() {
		return validity;
	}

	/**
	 * {@return the values of {@link ValueColumn#BOOLEAN}, one a row}
	 *
	 * @throws IllegalStateException if the values are another column's
	 */
	public boolean[] booleans() {
		return (boolean[]) values(Rows.BOOLEANS, "booleans");
	}

	/**
	 * {@return the values of {@link ValueColumn#INT}, or those of {@link ValueColumn#DATETIME} in microseconds from 1970,
	 * one a row} A dateTime with a timezone counts from 1970 in UTC, one without in its local time.
	 *
	 * @throws IllegalStateException if the values are another column's
	 */
	public long[] longs() {
		return (long[]) values(Rows.LONGS, "longs");
	}

	/**
	 * {@return the values of {@link ValueColumn#DECIMAL}, whole numbers of 10^-{@link #scale}, two elements a row} A value
	 * is a signed 128-bit integer: row {@code i} has its low 64 bits at {@code 2 * i} and its high 64 bits, which hold
	 * the sign, at {@code 2 * i + 1}. {@link #decimal} reads one row as a number.
	 *
	 * @throws IllegalStateException if the values are another column's
	 */
	public long[] decimalWords() {
		return (long[]) values(Rows.DECIMAL_WORDS, "decimalWords");
	}

	/**
	 * {@return the values of {@link ValueColumn#FLOAT}, one a row}
	 *
	 * @throws IllegalStateException if the values are another column's
	 */
	public float[] floats() {
		return (float[]) values(Rows.FLOATS, "floats");
	}

	/**
	 * {@return the values of {@link ValueColumn#DOUBLE} or {@link ValueColumn#NUMBER}, one a row}
	 *
	 * @throws IllegalStateException if the values are another column's
	 */
	public double[] doubles() {
		return (double[]) values(Rows.DOUBLES, "doubles");
	}

	/**
	 * {@return the values of {@link ValueColumn#DATE}, in days from 1970, the day as written, one a row}
	 *
	 * @throws IllegalStateException if the values are another column's
	 */
	public int[] ints() {
		return (int[]) values(Rows.INTS, "ints");
	}

	/**
	 * {@return the values of {@link ValueColumn#TZ_OFFSET}, in minutes east of UTC, one a row}
	 *
	 * @throws IllegalStateException if the values are another column's
	 */
	public short[] shorts() {
		return (short[]) values(Rows.SHORTS, "shorts");
	}

	/**
	 * {@return a row of {@link ValueColumn#DECIMAL} as the exact number, of scale {@link #scale}; {@code null} for a null
	 * row}
	 *
	 * @param row the row to read
	 * @throws IllegalStateException if the values are another column's
	 * @throws IndexOutOfBoundsException if there is no such row
	 */
	public BigDecimal decimal(int row) {
		long[] words = (long[]) values(Rows.DECIMAL_WORDS, "decimal");
		return isValid(row) ? decimal(words, row, shape[1]) : null;
	}

	/** {@return the number of {@code scale} whose unscaled value is a row's two words, the low one first} */
	static BigDecimal decimal(long[] words, int row, int scale) {
		BigInteger low = BigInteger.valueOf(words[2 * row]).and(WORD);
		BigInteger high = BigInteger.valueOf(words[2 * row + 1]);
		return new BigDecimal(high.shiftLeft(Long.SIZE).add(low), scale);
	}

	/**
	 * {@return the most digits an unscaled value of {@link ValueColumn#DECIMAL} has, 1 to 38}
	 *
	 * @throws IllegalStateException if the values are another column's
	 */
	public int precision() {
		values(Rows.DECIMAL_WORDS, "precision");
		return shape[0];
	}

	/**
	 * {@return the digits of the fraction of {@link ValueColumn#DECIMAL}, 0 to 18: a value is its unscaled integer times
	 * 10^-{@code scale}}
	 *
	 * @throws IllegalStateException if the values are another column's
	 */
	public int scale() {
		values(Rows.DECIMAL_WORDS, "scale");
		return shape[1];
	}

	/** The values, for the accessor {@code called}, which reads those of {@code asked}; refused for another column's. */
	private Object values(Rows asked, String called) {
		if (rows != asked) {
			throw new IllegalStateException("the values of a " + column + " column are read with " + rows.accessor
					+ "(), not " + called + "()");
		}
		return values;
	}
}
