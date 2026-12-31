package org.vortexrdf;

import java.lang.ref.Reference;

/**
 * A flag that stops the calls given it, set once from any thread and never cleared. Once {@link #cancel()} is called, a
 * read racing this token stops at its next await and throws {@link java.util.concurrent.CancellationException}; an
 * iterator it serves throws so at its next chunk and then answers no more rows; and a call given it later throws before
 * it starts. One token may serve any number of calls, on any stores, on any threads, which is how one query's reads are
 * stopped together.
 *
 * <p>The reads that take one are {@link VortexRdfStore#count(Probe, CancelToken)},
 * {@link VortexRdfStore#viewStatistics(Probe, CancelToken)},
 * {@link VortexRdfStore#countMany(java.util.List, int, CancelToken)} (the batch as one read),
 * {@link VortexRdfStore#matchCodes(Probe, java.nio.ByteBuffer, int, CancelToken)},
 * {@link VortexRdfStore#viewStatistics(Probe, CancelToken)},
 * {@link VortexRdfStore#matchCodeBounds(Probe, Probe.Position, CancelToken)},
 * {@link VortexRdfStore#matchValueCounts(Probe, Probe.Position, CancelToken)}, and
 * {@link VortexRdfStore#iterateQuads(Probe, int, CancelToken)} and
 * {@link VortexRdfStore#matchCodeChunks(Probe, int, CancelToken)}, whose match and each chunk race it.
 * The builds, {@link VortexRdfStore#serializeRdf(java.nio.file.Path, java.nio.file.Path, String, String, java.util.List,
 * CancelToken)} and {@link VortexRdfStore#fromRdf(byte[], String, String, java.util.List, CancelToken)}, take one too,
 * and say where a cancel stops them. Its native flag is freed once this token becomes unreachable; the iterators it
 * serves keep their own hold on the flag.
 */
public final class CancelToken {
	private final long handle;

	/** A token not cancelled. */
	public CancelToken() {
		long token = Native.tokenOpen();
		handle = token;
		Native.CLEANER.register(this, () -> Native.tokenClose(token));
	}

	/** Cancels this token, and so the calls it serves; cancelling it again is harmless. */
	public void cancel() {
		Native.tokenCancel(handle);
		Reference.reachabilityFence(this);
	}

	/** {@return whether this token was cancelled} */
	public boolean isCancelled() {
		boolean cancelled = Native.tokenCancelled(handle);
		Reference.reachabilityFence(this);
		return cancelled;
	}

	/**
	 * The native handle a call takes for {@code token}: 0 for none. The caller keeps {@code token} reachable until the
	 * native call that takes the handle returns ({@link Reference#reachabilityFence}), so the flag is not freed under
	 * it.
	 */
	static long handle(CancelToken token) {
		return token == null ? 0 : token.handle;
	}
}
