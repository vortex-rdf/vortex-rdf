package org.vortexrdf.bench;

import java.nio.file.Path;

/**
 * The files a worker reads, all written by {@code java/bench/run.py}: the dataset, its triples projection and the
 * probes.
 */
public record WorkerFiles(Path quads, Path triples, Path probes) {
}
