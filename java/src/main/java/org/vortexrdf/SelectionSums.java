package org.vortexrdf;

import java.util.Optional;

/**
 * The partials of each selection of rows ({@link Columns#sumSelections(CodeValues, long[], long[], boolean)}): parallel
 * columns, a row a selection. A selection with no value has a count and a sum of 0. Each array is the caller's: the
 * answer keeps no other copy.
 */
public final class SelectionSums {
	private final long[] counts;
	private final long[] nulls;
	private final Optional<ValueSums> sums;
	private final boolean[] overflowed;

	private SelectionSums(long[] counts, long[] nulls, Optional<ValueSums> sums, boolean[] overflowed) {
		this.counts = counts;
		this.nulls = nulls;
		this.sums = sums;
		this.overflowed = overflowed;
	}

	/** The partials {@link Native#sumSelections} answers for values of type {@code rows}, decimals of {@code scale}. */
	static SelectionSums read(CodeValues.Rows rows, int scale, Object[] answer) {
		long[] counts = (long[]) answer[0];
		return new SelectionSums(counts, (long[]) answer[1], ValueSums.read(rows, answer[2], counts.length, scale),
				(boolean[]) answer[3]);
	}

	/** {@return the number of selections} */
	public int length() {
		return counts.length;
	}

	/** {@return the rows of each selection that hold a value} */
	public long[] counts() {
		return counts;
	}

	/** {@return the rows of each selection that are null} */
	public long[] nulls() {
		return nulls;
	}

	/**
	 * {@return the sum of each selection's values; empty for booleans and for integers of 16 or 32 bits} A float sum
	 * starts at 0 and adds in the order the rows are listed, or in row order over every row but a list, in the values'
	 * own type, rounding at each addition.
	 */
	public Optional<ValueSums> sums() {
		return sums;
	}

	/**
	 * {@return whether each selection's exact sum does not fit the values' type, so that the integer in {@link #sums}
	 * is wrapped} {@code false} for floats and for values with no sum.
	 */
	public boolean[] overflowed() {
		return overflowed;
	}
}
