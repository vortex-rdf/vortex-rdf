//! A closed batch's quad runs rewritten in global ranks (#224). A batch
//! spilled its runs as its own term ids, sorted in its terms' order;
//! once the term merge has ranked every batch's terms
//! ([`merge_terms`](super::term_merge::merge_terms)), each id maps to its
//! term's global rank through the batch's id → rank table (`rank_of_{b}.bin`)
//! and its ranks among every batch's terms. The build's term order is the
//! same order however the terms were batched, so a rewritten run stays
//! sorted and its quads distinct.

use std::path::{Path, PathBuf};

use super::term_merge::GlobalRanks;
use crate::error::{Result, VortexRdfError};
use crate::store::builders::runs::{
    QUAD_RECORD_BYTES, Rank, RankWidth, RecordReader, RecordWriter, read_u32s, write_ranks,
};
use crate::store::builders::spill::spill_io_error;

/// Batch `batch`'s id → rank table, as `Batches::close` wrote it: one
/// little-endian `u32` an id, the rank of its term within the batch.
fn read_rank_of(path: &Path) -> Result<Vec<u32>> {
    let mut reader = RecordReader::open(path)?;
    let mut ranks = Vec::new();
    let mut word = [0u8; 4];
    while reader.read(&mut word, "term rank")? {
        ranks.push(u32::from_le_bytes(word));
    }
    Ok(ranks)
}

/// Rewrite batch `batch`'s quad `runs` (spilled as its term ids) as runs of
/// global ranks at `width`, `quads_ranked_{n}.bin` from `n = *next` on, each
/// id mapped to the global rank of its term; the inputs and the batch's
/// `rank_of_{batch}.bin` are deleted. An id past the batch's terms, or a
/// rank past its global ranks, is a corrupt spill file: a `Deserialization`
/// error.
pub(crate) fn rewrite_batch(
    dir: &Path,
    batch: usize,
    runs: &[PathBuf],
    ranks: &GlobalRanks,
    width: RankWidth,
    next: &mut usize,
) -> Result<Vec<PathBuf>> {
    let rank_of_path = dir.join(format!("rank_of_{batch}.bin"));
    let rank_of = read_rank_of(&rank_of_path)?;
    let granks = ranks.granks_of(batch, rank_of.len())?;
    let global = |id: u32| -> Result<Rank> {
        rank_of
            .get(id as usize)
            .and_then(|&rank| granks.get(rank as usize))
            .copied()
            .ok_or_else(|| {
                VortexRdfError::Deserialization(format!(
                    "spill record of batch {batch} names term {id}, past its {} terms",
                    rank_of.len()
                ))
            })
    };
    let mut written = Vec::with_capacity(runs.len());
    let mut ids = [0u8; QUAD_RECORD_BYTES];
    let mut record = [0u8; RankWidth::Eight.quad_bytes()];
    let record = &mut record[..width.quad_bytes()];
    for run in runs {
        let out = dir.join(format!("quads_ranked_{next}.bin"));
        *next += 1;
        let mut reader = RecordReader::open(run)?;
        let mut writer = RecordWriter::create(&out)?;
        while reader.read(&mut ids, "quad")? {
            let [s, p, o, g] = read_u32s(&ids);
            write_ranks(
                &[global(s)?, global(p)?, global(o)?, global(g)?],
                width,
                record,
            )?;
            writer.write(record)?;
        }
        writer.finish()?;
        drop(reader);
        std::fs::remove_file(run).map_err(|e| spill_io_error(dir, "removal", e))?;
        written.push(out);
    }
    std::fs::remove_file(&rank_of_path).map_err(|e| spill_io_error(dir, "removal", e))?;
    Ok(written)
}
