//! A build's memory stays within its budget (#224), as the build's own
//! process sees it. The test binary runs itself again as a child
//! ([`build_memory_child`]) that writes a store of about 4M distinct terms
//! under `VORTEX_RDF_BUILD_MEMORY=256M`, as a user's build does, and prints
//! how far its resident set grew; the parent holds that to the budget.
#![cfg(target_os = "linux")]

use std::process::Command;

use super::*;
use crate::store::test_hooks::{ForcedCores, ForcedTermShare};

/// The child's budget, as a user types it.
const BUDGET: &str = "256M";

/// The child's budget, in kB.
const BUDGET_KB: u64 = 256 << 10;

/// How far past its budget the child's resident set may grow: 15%.
const SLACK_PERCENT: u64 = 15;

/// The quads the child writes, each with a fresh subject and object.
const QUADS: u64 = 2_000_000;

/// Set in the child's environment: the child builds only when a parent
/// spawned it, not when a run of the ignored tests reaches it.
const CHILD_VAR: &str = "VORTEX_RDF_TEST_BUILD_MEMORY_CHILD";

/// The core count the child's build sizes its writer for
/// ([`ForcedCores`]), when set. Read by the child alone, never by the
/// library.
const CORES_VAR: &str = "VORTEX_RDF_TEST_CORES";

/// The term share the child's build gives a batch of terms
/// ([`ForcedTermShare`]), when set: `18446744073709551615` keeps the build
/// one batch, as a build without a budget is. Read by the child alone.
const TERM_SHARE_VAR: &str = "VORTEX_RDF_TEST_TERM_SHARE";

/// What this process's `/proc/self/status` gives for `field` (`VmRSS`,
/// `VmHWM`), in kB.
fn status_kb(field: &str) -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    status
        .lines()
        .find_map(|line| line.strip_prefix(field)?.strip_prefix(':'))
        .and_then(|value| value.trim().strip_suffix(" kB"))
        .and_then(|kb| kb.trim().parse().ok())
        .unwrap_or_else(|| panic!("no {field} in /proc/self/status:\n{status}"))
}

/// [`QUADS`] quads, made as they are pulled: quad `i`'s subject and object
/// are `<http://ex.org/s/…>` and `<http://ex.org/o/…>` with `i` in 15
/// digits, 33 bytes each, under one predicate in the default graph.
fn quads() -> impl futures::Stream<Item = crate::error::Result<RawQuad>> + Unpin + Send + 'static {
    stream::iter((0..QUADS).map(|i| {
        Ok(RawQuad {
            s: format!("<http://ex.org/s/{i:015}>"),
            p: "<http://ex.org/p>".to_string(),
            o: format!("<http://ex.org/o/{i:015}>"),
            g: String::new(),
        })
    }))
}

/// The child: write [`quads`] as a Dictionary-layout store without indexes
/// through `quads_stream_to_vortex_file` on a multi-threaded runtime, as the
/// CLI does, under the budget its parent set, and print
/// `rss_start=<kB> hwm=<kB>`: the resident set before the build and the
/// process's peak.
#[test]
#[ignore = "a_build_stays_within_its_budget runs it in a process of its own"]
fn build_memory_child() {
    if std::env::var_os(CHILD_VAR).is_none() {
        return;
    }
    let number = |var: &str| std::env::var(var).ok().map(|value| value.parse().unwrap());
    let _cores = number(CORES_VAR).map(|cores: u64| ForcedCores::set(cores as usize));
    let _share = number(TERM_SHARE_VAR).map(ForcedTermShare::set);
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let rss_start = status_kb("VmRSS");
    runtime
        .block_on(crate::io::quads_stream_to_vortex_file(
            quads(),
            &dir.path().join("store.vortex"),
            LayoutStrategy::Dictionary,
            Vec::new(),
        ))
        .unwrap();
    println!("rss_start={rss_start} hwm={}", status_kb("VmHWM"));
}

/// The child's resident set before its build and its peak, in kB, run with
/// `cores` and `term_share` forced when given.
fn child_peak(cores: Option<u64>, term_share: Option<u64>) -> (u64, u64) {
    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .args([
            "--exact",
            "tests::build_memory::build_memory_child",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_VAR, "1")
        .env("VORTEX_RDF_BUILD_MEMORY", BUDGET)
        .env_remove("VORTEX_RDF_SPILL_DIR")
        .env_remove(CORES_VAR)
        .env_remove(TERM_SHARE_VAR);
    for (var, value) in [(CORES_VAR, cores), (TERM_SHARE_VAR, term_share)] {
        if let Some(value) = value {
            child.env(var, value.to_string());
        }
    }
    let output = child.output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "the child failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    // libtest prints the child's line after its own `test … ... ` header.
    let line = (stdout.lines())
        .find_map(|line| line.find("rss_start=").map(|at| &line[at..]))
        .unwrap_or_else(|| panic!("the child printed no peak:\n{stdout}"));
    let field = |name: &str| -> u64 {
        (line.split_whitespace())
            .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
            .and_then(|kb| kb.parse().ok())
            .unwrap_or_else(|| panic!("no {name} in {line:?}"))
    };
    (field("rss_start"), field("hwm"))
}

/// A build of about 4M distinct terms, on which main peaks near 530 MB,
/// grows its process by no more than its 256 MiB budget and 15%: on this
/// machine's cores, and with its writer sized as for 64.
#[test]
fn a_build_stays_within_its_budget() {
    let bound = BUDGET_KB * (100 + SLACK_PERCENT) / 100;
    for cores in [None, Some(64)] {
        let (rss_start, hwm) = child_peak(cores, None);
        let grown = hwm.saturating_sub(rss_start);
        assert!(
            grown <= bound,
            "{cores:?} cores: the build grew its process by {grown} kB, past {bound} kB \
             (from {rss_start} kB to {hwm} kB)"
        );
    }
}
