package org.vortexrdf;

import java.util.Optional;

/**
 * The partials of each group of a fold ({@link Columns#foldByGroup(CodeValues, long[], int)}): parallel columns, a row
 * a group. A group with no value has a count and a sum of 0, and no least and no greatest row. Each array is the
 * caller's: the answer keeps no other copy.
 */
public final class GroupFold {
	private final long[] counts;
	private final long[] nulls;
	private final long[] least;
	private final long[] greatest;
	private final Optional<ValueSums> sums;
	private final boolean[] overflowed;

	private GroupFold(long[] counts, long[] nulls, long[] least, long[] greatest, Optional<ValueSums> sums,
			boolean[] overflowed) {
		this.counts = counts;
		this.nulls = nulls;
		this.least = least;
		this.greatest = greatest;
		this.sums = sums;
		this.overflowed = overflowed;
	}

	/** The partials {@link Native#foldByGroup} answers for values of type {@code rows}, decimals of {@code scale}. */
	static GroupFold read(CodeValues.Rows rows, int scale, Object[] answer) {
		long[] counts = (long[]) answer[0];
		return new GroupFold(counts, (long[]) answer[1], (long[]) answer[2], (long[]) answer[3],
				ValueSums.read(rows, answer[4], counts.length, scale), (boolean[]) answer[5]);
	}

	/** {@return the number of groups} */
	public int length() {
		return counts.length;
	}

	/** {@return the rows of each group that hold a value} */
	public long[] counts() {
		return counts;
	}

	/** {@return the rows of each group that are null} */
	public long[] nulls() {
		return nulls;
	}

	/**
	 * {@return the row of each group's least value, the first of equal ones; {@code -1} for a group with no value}
	 */
	public long[] least() {
		return least;
	}

	/**
	 * {@return the row of each group's greatest value, the first of equal ones; {@code -1} for a group with no value}
	 */
	public long[] greatest() {
		return greatest;
	}

	/**
	 * {@return the sum of each group's values; empty for booleans and for integers of 16 or 32 bits} A float sum starts
	 * at 0 and adds in row order in the values' own type, rounding at each addition.
	 */
	public Optional<ValueSums> sums() {
		return sums;
	}

	/**
	 * {@return whether each group's exact sum does not fit the values' type, so that the integer in {@link #sums} is
	 * wrapped} {@code false} for floats and for values with no sum.
	 */
	public boolean[] overflowed() {
		return overflowed;
	}
}
