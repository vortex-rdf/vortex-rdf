package org.vortexrdf;

import java.math.BigDecimal;
import java.util.Objects;
import java.util.Optional;

/**
 * The sums of a fold ({@link GroupFold#sums}, {@link SelectionSums#sums}), one a group or a selection, in the type of
 * its values. One accessor reads them, the one of that type: {@link #longs}, {@link #floats}, {@link #doubles} or
 * {@link #decimalWords}; the others throw {@link IllegalStateException}.
 * <p>
 * The array is the caller's: the answer keeps no other copy. An integer sum that does not fit its type is wrapped,
 * which the fold's {@code overflowed()} tells.
 */
public final class ValueSums {
	private final CodeValues.Rows rows;
	private final Object sums;
	private final int length;
	/** The scale of the sums of decimals; 0 for others. */
	private final int scale;

	private ValueSums(CodeValues.Rows rows, Object sums, int length, int scale) {
		this.rows = rows;
		this.sums = sums;
		this.length = length;
		this.scale = scale;
	}

	/**
	 * The sums a fold of values of type {@code rows} answers for {@code length} groups or selections, none for
	 * {@code null}. An answer of another shape is a {@link VortexException}.
	 */
	static Optional<ValueSums> read(CodeValues.Rows rows, Object sums, int length, int scale) {
		return Optional.ofNullable(sums)
				.map(array -> new ValueSums(rows, rows.checked("the sums of a fold", array, length), length, scale));
	}

	/** {@return the number of sums, one a group or a selection} */
	public int length() {
		return length;
	}

	/**
	 * {@return the sums of a {@code long[]} or of the values of {@link ValueColumn#INT} or
	 * {@link ValueColumn#DATETIME}, one a row}
	 *
	 * @throws IllegalStateException if the sums are of another type
	 */
	public long[] longs() {
		return (long[]) sums(CodeValues.Rows.LONGS, "longs");
	}

	/**
	 * {@return the sums of a {@code float[]} or of the values of {@link ValueColumn#FLOAT}, one a row}
	 *
	 * @throws IllegalStateException if the sums are of another type
	 */
	public float[] floats() {
		return (float[]) sums(CodeValues.Rows.FLOATS, "floats");
	}

	/**
	 * {@return the sums of a {@code double[]} or of the values of {@link ValueColumn#DOUBLE} or
	 * {@link ValueColumn#NUMBER}, one a row}
	 *
	 * @throws IllegalStateException if the sums are of another type
	 */
	public double[] doubles() {
		return (double[]) sums(CodeValues.Rows.DOUBLES, "doubles");
	}

	/**
	 * {@return the sums of the values of {@link ValueColumn#DECIMAL}, whole numbers of 10^-{@link #scale}, two elements
	 * a row} A sum is a signed 128-bit integer, laid out as in {@link CodeValues#decimalWords}: row {@code i} has its
	 * low 64 bits at {@code 2 * i} and its high 64 bits, which hold the sign, at {@code 2 * i + 1}. {@link #decimal}
	 * reads one row as a number.
	 *
	 * @throws IllegalStateException if the sums are of another type
	 */
	public long[] decimalWords() {
		return (long[]) sums(CodeValues.Rows.DECIMAL_WORDS, "decimalWords");
	}

	/**
	 * {@return a row of the sums of {@link ValueColumn#DECIMAL} as the exact number, of scale {@link #scale}}
	 *
	 * @param row the group or the selection to read
	 * @throws IllegalStateException if the sums are of another type
	 * @throws IndexOutOfBoundsException if there is no such row
	 */
	public BigDecimal decimal(int row) {
		long[] words = (long[]) sums(CodeValues.Rows.DECIMAL_WORDS, "decimal");
		return CodeValues.decimal(words, Objects.checkIndex(row, length), scale);
	}

	/**
	 * {@return the digits of the fraction of the sums of {@link ValueColumn#DECIMAL}, those of the values: a sum is its
	 * unscaled integer times 10^-{@code scale}}
	 *
	 * @throws IllegalStateException if the sums are of another type
	 */
	public int scale() {
		sums(CodeValues.Rows.DECIMAL_WORDS, "scale");
		return scale;
	}

	/** The sums, for the accessor {@code called}, which reads those of {@code asked}; refused for another type's. */
	private Object sums(CodeValues.Rows asked, String called) {
		if (rows != asked) {
			throw new IllegalStateException(
					"these sums are read with " + rows.accessor() + "(), not " + called + "()");
		}
		return sums;
	}
}
