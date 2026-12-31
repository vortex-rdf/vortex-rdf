package org.vortexrdf;

/**
 * The groups of the rows of key columns ({@link Columns#groupIds}), numbered from 0 in the order the rows first show
 * them. Each array is the caller's: the answer keeps no other copy.
 */
public final class GroupIds {
	private final long[] ids;
	private final long[] firstRows;

	/** The groups of {@code ids}, {@code firstRows} holding the first row of each. */
	GroupIds(long[] ids, long[] firstRows) {
		this.ids = ids;
		this.firstRows = firstRows;
	}

	/** {@return the group of each row, 0 to {@link #groups}, exclusive} */
	public long[] ids() {
		return ids;
	}

	/**
	 * {@return the first row of each group, ascending} The key columns read at it hold each group's key.
	 */
	public long[] firstRows() {
		return firstRows;
	}

	/** {@return the number of groups} */
	public int groups() {
		return firstRows.length;
	}
}
