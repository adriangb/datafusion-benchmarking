//! Interleaved base/branch runs through DataFusion's `benchmarks/interleave.py`.
//!
//! The default run measures every iteration of the base, then every iteration
//! of the branch. A slow period on the node then lands on one side only. In
//! interleave mode the runner starts a fresh base and branch process per
//! query, and `interleave.py` alternates single iterations between them in
//! ABBA order through `--lockstep-in` / `--lockstep-out`. Each side still
//! writes its usual `-o` JSON, so `bench.sh compare` reads the result as usual.
//!
//! A trigger comment selects the mode through its shared `env:` block:
//!
//! | Variable | Default | Meaning |
//! |---|---|---|
//! | `BENCH_MODE` | `sequential` | `sequential` or `interleave` |
//! | `INTERLEAVE_ITERATIONS` | `10` | `--iterations`: minimum pairs per query |
//! | `INTERLEAVE_MAX_TIME` | unset | `--max-time`: seconds per query, both sides |
//!
//! Interleave mode needs `interleave.py` in the branch checkout and a binary
//! that accepts `--lockstep-in` on both sides: `benchmark_runner` if both have
//! one, else `dfbench` (see [`binary`]). It covers only the [`suite`]s below. Any other benchmark, or a checkout without that support, runs
//! sequentially, and the result comment says so for each benchmark.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::{bail, Result};

use crate::runner::execution::CommandRun;
use crate::runner::shell;

pub const MODE_VAR: &str = "BENCH_MODE";
pub const ITERATIONS_VAR: &str = "INTERLEAVE_ITERATIONS";
pub const MAX_TIME_VAR: &str = "INTERLEAVE_MAX_TIME";

const DEFAULT_ITERATIONS: u32 = 10;

/// How the runner measures the two sides of a `bench.sh` benchmark.
#[derive(Debug, Clone, PartialEq)]
pub enum BenchMode {
    Sequential,
    Interleave(InterleaveOptions),
}

#[derive(Debug, Clone, PartialEq)]
pub struct InterleaveOptions {
    pub iterations: u32,
    pub max_time: Option<f64>,
}

/// Read the mode from the trigger's shared `env:` block.
///
/// A bad value is an error rather than a silent sequential run, because the
/// person who asked for interleaving would otherwise read sequential numbers.
pub fn bench_mode(shared_env: &HashMap<String, String>) -> Result<BenchMode> {
    let mode = shared_env
        .get(MODE_VAR)
        .map(|m| m.trim().to_ascii_lowercase());
    match mode.as_deref() {
        None | Some("") | Some("sequential") => Ok(BenchMode::Sequential),
        Some("interleave") | Some("interleaved") => {
            let iterations = match shared_env.get(ITERATIONS_VAR) {
                None => DEFAULT_ITERATIONS,
                Some(v) => match v.trim().parse::<u32>() {
                    Ok(n) if n >= 1 => n,
                    _ => bail!("{ITERATIONS_VAR} must be a whole number of at least 1, got {v:?}"),
                },
            };
            let max_time = match shared_env.get(MAX_TIME_VAR) {
                None => None,
                Some(v) => match v.trim().parse::<f64>() {
                    Ok(t) if t > 0.0 && t.is_finite() => Some(t),
                    _ => bail!("{MAX_TIME_VAR} must be a number of seconds above 0, got {v:?}"),
                },
            };
            Ok(BenchMode::Interleave(InterleaveOptions {
                iterations,
                max_time,
            }))
        }
        Some(other) => bail!("{MODE_VAR} must be `sequential` or `interleave`, got {other:?}"),
    }
}

/// A benchmark that `interleave.py` can drive. It runs every query of the
/// benchmark in one baseline and one branch process, of either [`Binary`].
#[derive(Debug, Clone, PartialEq)]
pub struct Suite {
    /// The `benchmark_runner` invocation.
    pub runner: Invocation,
    /// The `dfbench` invocation, for checkouts whose `benchmark_runner` cannot
    /// interleave.
    pub dfbench: Invocation,
    /// The file name `bench.sh` gives this benchmark under `results/<side>/`.
    /// Both binaries share it.
    pub results_filename: String,
}

/// One binary's arguments for a [`Suite`].
#[derive(Debug, Clone, PartialEq)]
pub struct Invocation {
    /// `KEY=VALUE` settings that `bench.sh` sets for this suite.
    pub env: Vec<String>,
    /// The suite or subcommand name and its arguments, without `-o`.
    pub args: Vec<String>,
}

/// The binary that runs both sides of an interleaved benchmark.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Binary {
    BenchmarkRunner,
    Dfbench,
}

impl Binary {
    pub fn name(self) -> &'static str {
        match self {
            Binary::BenchmarkRunner => "benchmark_runner",
            Binary::Dfbench => "dfbench",
        }
    }

    fn invocation(self, suite: &Suite) -> &Invocation {
        match self {
            Binary::BenchmarkRunner => &suite.runner,
            Binary::Dfbench => &suite.dfbench,
        }
    }
}

/// The interleavable form of `bench`, or `None` if the runner has none.
///
/// The `benchmark_runner` arguments match what `bench.sh` passes for a
/// sequential run, so both modes measure the same thing. The `dfbench`
/// arguments match what `bench.sh` passed before it moved to
/// `benchmark_runner`. `--iterations` is left out: in lockstep mode the
/// orchestrator decides every iteration.
pub async fn suite(bench: &str, bench_benchmarks: &Path) -> Result<Option<Suite>> {
    let data_dir = bench_benchmarks.join("data");
    if let Some((sf, in_mem)) = tpch_layout(bench) {
        let format = if in_mem { "mem" } else { "parquet" };
        let runner = Invocation {
            env: vec![],
            args: words(&["tpch", "--format", format, "--scale-factor", sf])
                .into_iter()
                .chain(["--path".into(), path_arg(&data_dir)])
                .collect(),
        };
        let mut dfbench_args = words(&[
            "tpch",
            "--scale-factor",
            sf,
            "--format",
            "parquet",
            "--prefer_hash_join",
            "true",
        ]);
        if in_mem {
            dfbench_args.push("-m".into());
        }
        dfbench_args.extend([
            "--path".into(),
            path_arg(&data_dir.join(format!("tpch_sf{sf}"))),
        ]);
        let prefix = if in_mem { "tpch_mem" } else { "tpch" };
        return Ok(Some(Suite {
            runner,
            dfbench: Invocation {
                env: vec![],
                args: dfbench_args,
            },
            results_filename: format!("{prefix}_sf{sf}.json"),
        }));
    }
    let Some(layout) = clickbench_layout(bench) else {
        return Ok(None);
    };
    let runner_env = if layout.pushdown {
        vec![
            "DATAFUSION_EXECUTION_PARQUET_PUSHDOWN_FILTERS=true".to_string(),
            "DATAFUSION_EXECUTION_PARQUET_REORDER_FILTERS=true".to_string(),
        ]
    } else {
        vec![]
    };
    let runner = Invocation {
        env: runner_env,
        args: words(&[layout.runner_suite, "--partitioning", layout.partitioning])
            .into_iter()
            .chain(["--path".into(), path_arg(&data_dir)])
            .collect(),
    };
    let mut dfbench_args = vec!["clickbench".to_string()];
    if layout.pushdown {
        dfbench_args.push("--pushdown".into());
    }
    dfbench_args.extend([
        "--path".into(),
        path_arg(&data_dir.join(layout.data)),
        "--queries-path".into(),
        path_arg(&bench_benchmarks.join(layout.queries_dir)),
    ]);
    Ok(Some(Suite {
        runner,
        dfbench: Invocation {
            env: vec![],
            args: dfbench_args,
        },
        results_filename: format!("{bench}.json"),
    }))
}

fn words(items: &[&str]) -> Vec<String> {
    items.iter().map(|w| w.to_string()).collect()
}

/// (scale factor, in memory) of a TPC-H benchmark.
fn tpch_layout(bench: &str) -> Option<(&'static str, bool)> {
    Some(match bench {
        "tpch" => ("1", false),
        "tpch10" => ("10", false),
        "tpch_mem" => ("1", true),
        "tpch_mem10" => ("10", true),
        _ => return None,
    })
}

/// How `bench.sh` runs a ClickBench variant.
struct ClickbenchLayout {
    /// `benchmark_runner` suite name.
    runner_suite: &'static str,
    /// `benchmark_runner --partitioning` value.
    partitioning: &'static str,
    /// `dfbench --path` under `data/`.
    data: &'static str,
    /// `dfbench --queries-path` under `benchmarks/`.
    queries_dir: &'static str,
    /// Parquet filter pushdown on.
    pushdown: bool,
}

fn clickbench_layout(bench: &str) -> Option<ClickbenchLayout> {
    let (runner_suite, partitioning, pushdown) = match bench {
        "clickbench_1" => ("clickbench", "single", false),
        "clickbench_partitioned" => ("clickbench", "partitioned", false),
        "clickbench_pushdown" => ("clickbench", "partitioned", true),
        "clickbench_extended" => ("clickbench_extended", "single", false),
        _ => return None,
    };
    let data = if partitioning == "single" {
        "hits.parquet"
    } else {
        "hits_partitioned"
    };
    let queries_dir = if runner_suite == "clickbench_extended" {
        "queries/clickbench/extended"
    } else {
        "queries/clickbench/queries"
    };
    Some(ClickbenchLayout {
        runner_suite,
        partitioning,
        data,
        queries_dir,
        pushdown,
    })
}

fn path_arg(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

/// One side of an interleaved run.
pub struct Side<'a> {
    /// The directory that holds the side's prebuilt binaries
    /// (`target/release`).
    pub bin_dir: &'a Path,
    pub results_file: &'a Path,
    pub extra_env: &'a [String],
}

/// The binary that interleaves `suite` on this run, or why none can.
///
/// The runner prefers `benchmark_runner`, which `bench.sh` uses, and falls
/// back to `dfbench` for checkouts that predate lockstep support in
/// `benchmark_runner`. Both sides must use the same binary. `--help` is the
/// probe because a binary without lockstep support rejects `--lockstep-in`
/// only once a query starts.
pub async fn binary(
    script: &Path,
    suite: &Suite,
    base_bin_dir: &Path,
    branch_bin_dir: &Path,
) -> std::result::Result<Binary, String> {
    if !script.exists() {
        return Err("the branch has no `benchmarks/interleave.py`".into());
    }
    let mut reasons = Vec::new();
    for binary in [Binary::BenchmarkRunner, Binary::Dfbench] {
        let mut supported = true;
        for (side, dir) in [("base", base_bin_dir), ("branch", branch_bin_dir)] {
            if !supports_lockstep(binary, suite, dir).await {
                reasons.push(format!("the {side} `{}` does not", binary.name()));
                supported = false;
                break;
            }
        }
        if supported {
            return Ok(binary);
        }
    }
    Err(format!("{} support `--lockstep-in`", reasons.join(" and ")))
}

async fn supports_lockstep(binary: Binary, suite: &Suite, bin_dir: &Path) -> bool {
    let bin = bin_dir.join(binary.name());
    if !bin.exists() {
        return false;
    }
    // `dfbench` lists the flag under each subcommand. `benchmark_runner`
    // lists it at the top level.
    let help_args: Vec<&str> = match binary {
        Binary::Dfbench => vec![suite.dfbench.args[0].as_str(), "--help"],
        Binary::BenchmarkRunner => vec!["--help"],
    };
    shell::run_command(&path_arg(&bin), &help_args, Path::new("/"))
        .await
        .is_ok_and(|help| help.contains("--lockstep-in"))
}

/// The `python3 interleave.py ...` command for `suite`.
///
/// Each side's command is a string that `interleave.py` splits with `shlex`.
/// It starts with `env`, so the per-side env vars and `TMPDIR` reach only that
/// side's process.
#[allow(clippy::too_many_arguments)]
pub fn command(
    script: &Path,
    options: &InterleaveOptions,
    suite: &Suite,
    binary: Binary,
    base: &Side<'_>,
    branch: &Side<'_>,
    cwd: &Path,
    spill_dir: &Path,
) -> CommandRun {
    let mut args = vec![
        path_arg(script),
        "--iterations".into(),
        options.iterations.to_string(),
    ];
    if let Some(max_time) = options.max_time {
        args.extend(["--max-time".into(), max_time.to_string()]);
    }
    args.extend([
        "--baseline".into(),
        side_command(suite, binary, base, spill_dir),
        "--branch".into(),
        side_command(suite, binary, branch, spill_dir),
    ]);
    CommandRun {
        program: "python3".into(),
        args,
        cwd: cwd.into(),
        spill_dir: Some(spill_dir.into()),
    }
}

fn side_command(suite: &Suite, binary: Binary, side: &Side<'_>, spill_dir: &Path) -> String {
    let invocation = binary.invocation(suite);
    let mut words = vec!["env".to_string()];
    words.extend(side.extra_env.iter().cloned());
    // After `extra_env`, like `bench.sh`, which sets them inline for the suite.
    words.extend(invocation.env.iter().cloned());
    // After `extra_env`, so a trigger cannot move the spill files away from
    // the directory the monitor samples.
    words.push(format!("TMPDIR={}", spill_dir.display()));
    words.push(path_arg(&side.bin_dir.join(binary.name())));
    words.extend(invocation.args.iter().cloned());
    words.extend(["-o".into(), path_arg(side.results_file)]);
    words
        .iter()
        .map(|w| shell_quote(w))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Quote `word` for Python's `shlex.split`.
fn shell_quote(word: &str) -> String {
    let safe = !word.is_empty()
        && word
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_./=:,+@%".contains(c));
    if safe {
        word.to_string()
    } else {
        format!("'{}'", word.replace('\'', r"'\''"))
    }
}

/// How one benchmark was measured.
#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Interleaved,
    /// Interleave mode was requested, but this benchmark ran sequentially.
    Sequential {
        reason: String,
    },
}

/// The result comment's line on the mode, plus a note for each benchmark that
/// could not interleave.
pub fn mode_section(mode: &BenchMode, outcomes: &[(String, Outcome)]) -> String {
    let options = match mode {
        BenchMode::Sequential => {
            return "**Mode:** sequential (all base iterations, then all branch iterations)\n\n"
                .into();
        }
        BenchMode::Interleave(options) => options,
    };
    let mut limits = format!("at least {} pairs per query", options.iterations);
    if let Some(max_time) = options.max_time {
        limits.push_str(&format!(", up to {max_time}s per query"));
    }
    let mut section = format!(
        "**Mode:** interleaved (`interleave.py`: base and branch alternate single \
         iterations ABBA in a fresh process pair per query, {limits})\n\n"
    );
    let fallbacks: Vec<_> = outcomes
        .iter()
        .filter_map(|(bench, outcome)| match outcome {
            Outcome::Sequential { reason } => Some((bench, reason)),
            Outcome::Interleaved => None,
        })
        .collect();
    if !fallbacks.is_empty() {
        section.push_str("These benchmarks ran **sequentially** instead:\n\n");
        for (bench, reason) in fallbacks {
            section.push_str(&format!("- `{bench}`: {reason}\n"));
        }
        section.push('\n');
    }
    section
}

/// The shared spill directory of an interleaved run. Both processes of a
/// query run at the same time, so the monitor cannot split their spill.
pub fn spill_dir(bench: &str) -> PathBuf {
    PathBuf::from(format!("/workspace/spill-interleave-{bench}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn mode_defaults_to_sequential() {
        assert_eq!(bench_mode(&env(&[])).unwrap(), BenchMode::Sequential);
        assert_eq!(
            bench_mode(&env(&[(MODE_VAR, "sequential")])).unwrap(),
            BenchMode::Sequential
        );
    }

    #[test]
    fn mode_interleave_with_defaults_and_overrides() {
        assert_eq!(
            bench_mode(&env(&[(MODE_VAR, "interleave")])).unwrap(),
            BenchMode::Interleave(InterleaveOptions {
                iterations: 10,
                max_time: None
            })
        );
        assert_eq!(
            bench_mode(&env(&[
                (MODE_VAR, "Interleave"),
                (ITERATIONS_VAR, "4"),
                (MAX_TIME_VAR, "30"),
            ]))
            .unwrap(),
            BenchMode::Interleave(InterleaveOptions {
                iterations: 4,
                max_time: Some(30.0)
            })
        );
    }

    #[test]
    fn mode_rejects_bad_values() {
        assert!(bench_mode(&env(&[(MODE_VAR, "abba")])).is_err());
        for bad in ["0", "-1", "ten"] {
            assert!(bench_mode(&env(&[(MODE_VAR, "interleave"), (ITERATIONS_VAR, bad)])).is_err());
        }
        for bad in ["0", "-5", "inf", "soon"] {
            assert!(bench_mode(&env(&[(MODE_VAR, "interleave"), (MAX_TIME_VAR, bad)])).is_err());
        }
    }

    #[tokio::test]
    async fn tpch_suite_matches_bench_sh_without_iterations() {
        let suite = suite_or_panic("tpch10").await;
        assert_eq!(
            suite.runner,
            Invocation {
                env: vec![],
                args: words(&[
                    "tpch",
                    "--format",
                    "parquet",
                    "--scale-factor",
                    "10",
                    "--path",
                    "/b/data"
                ]),
            }
        );
        assert_eq!(
            suite.dfbench.args,
            [
                "tpch",
                "--scale-factor",
                "10",
                "--format",
                "parquet",
                "--prefer_hash_join",
                "true",
                "--path",
                "/b/data/tpch_sf10"
            ]
        );
        assert_eq!(suite.results_filename, "tpch_sf10.json");

        let mem = suite_or_panic("tpch_mem").await;
        assert_eq!(mem.runner.args[..3], ["tpch", "--format", "mem"]);
        assert!(mem.dfbench.args.contains(&"-m".to_string()));
        assert_eq!(mem.results_filename, "tpch_mem_sf1.json");
    }

    async fn suite_or_panic(bench: &str) -> Suite {
        suite(bench, Path::new("/b")).await.unwrap().unwrap()
    }

    #[tokio::test]
    async fn clickbench_suites_follow_bench_sh() {
        let s = suite_or_panic("clickbench_partitioned").await;
        assert_eq!(
            s.runner.args,
            [
                "clickbench",
                "--partitioning",
                "partitioned",
                "--path",
                "/b/data"
            ]
        );
        assert!(s.runner.env.is_empty());
        assert_eq!(
            s.dfbench.args,
            [
                "clickbench",
                "--path",
                "/b/data/hits_partitioned",
                "--queries-path",
                "/b/queries/clickbench/queries",
            ]
        );
        assert_eq!(s.results_filename, "clickbench_partitioned.json");

        let s = suite_or_panic("clickbench_pushdown").await;
        assert_eq!(s.runner.args[2], "partitioned");
        assert_eq!(
            s.runner.env,
            [
                "DATAFUSION_EXECUTION_PARQUET_PUSHDOWN_FILTERS=true",
                "DATAFUSION_EXECUTION_PARQUET_REORDER_FILTERS=true"
            ]
        );
        assert_eq!(s.dfbench.args[1], "--pushdown");
        assert_eq!(s.dfbench.args[3], "/b/data/hits_partitioned");

        let s = suite_or_panic("clickbench_extended").await;
        assert_eq!(
            s.runner.args[..3],
            ["clickbench_extended", "--partitioning", "single"]
        );
        assert_eq!(s.dfbench.args[2], "/b/data/hits.parquet");
        assert_eq!(s.dfbench.args[4], "/b/queries/clickbench/extended");

        let s = suite_or_panic("clickbench_1").await;
        assert_eq!(
            s.runner.args[..3],
            ["clickbench", "--partitioning", "single"]
        );
        assert_eq!(s.dfbench.args[2], "/b/data/hits.parquet");
        assert_eq!(s.results_filename, "clickbench_1.json");

        assert!(suite("tpcds", Path::new("/b")).await.unwrap().is_none());
        assert!(suite("sort_pushdown", Path::new("/b"))
            .await
            .unwrap()
            .is_none());
    }

    /// Write an executable `name` in `dir` whose output is `help`.
    fn fake_bin(dir: &Path, name: &str, help: &str) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir_all(dir).unwrap();
        let path = dir.join(name);
        std::fs::write(&path, format!("#!/bin/sh\necho '{help}'\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[tokio::test]
    async fn binary_prefers_benchmark_runner_and_falls_back_to_dfbench() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("interleave.py");
        let base = dir.path().join("base");
        let branch = dir.path().join("branch");
        let suite = suite_or_panic("tpch").await;

        assert_eq!(
            binary(&script, &suite, &base, &branch).await,
            Err("the branch has no `benchmarks/interleave.py`".into())
        );
        std::fs::write(&script, "").unwrap();

        assert_eq!(
            binary(&script, &suite, &base, &branch).await,
            Err(
                "the base `benchmark_runner` does not and the base `dfbench` does not \
                 support `--lockstep-in`"
                    .into()
            )
        );

        for side in [&base, &branch] {
            fake_bin(side, "dfbench", "--lockstep-in <FILE>");
            fake_bin(side, "benchmark_runner", "--iterations <N>");
        }
        assert_eq!(
            binary(&script, &suite, &base, &branch).await,
            Ok(Binary::Dfbench)
        );

        // Only the branch runner has lockstep support: both sides must match.
        fake_bin(&branch, "benchmark_runner", "--lockstep-in <FILE>");
        assert_eq!(
            binary(&script, &suite, &base, &branch).await,
            Ok(Binary::Dfbench)
        );

        fake_bin(&base, "benchmark_runner", "--lockstep-in <FILE>");
        std::fs::remove_file(base.join("dfbench")).unwrap();
        assert_eq!(
            binary(&script, &suite, &base, &branch).await,
            Ok(Binary::BenchmarkRunner)
        );
    }

    #[test]
    fn command_passes_each_side_its_env_and_output() {
        let suite = Suite {
            runner: Invocation {
                env: vec!["SUITE_SETTING=on".into()],
                args: words(&["tpch", "--path", "/b/data"]),
            },
            dfbench: Invocation {
                env: vec![],
                args: words(&["tpch", "--path", "/b/data/tpch_sf1"]),
            },
            results_filename: "tpch_sf1.json".into(),
        };
        let base_env = vec!["DATAFUSION_RUNTIME_MEMORY_LIMIT=1G".to_string()];
        let branch_env = vec!["RUST_LOG=a b".to_string()];
        let base = Side {
            bin_dir: Path::new("/base/target/release"),
            results_file: Path::new("/b/results/HEAD/tpch_sf1.json"),
            extra_env: &base_env,
        };
        let branch = Side {
            bin_dir: Path::new("/br/target/release"),
            results_file: Path::new("/b/results/my-branch/tpch_sf1.json"),
            extra_env: &branch_env,
        };
        let options = InterleaveOptions {
            iterations: 6,
            max_time: Some(30.0),
        };
        let script = Path::new("/br/benchmarks/interleave.py");
        let run = |binary| {
            command(
                script,
                &options,
                &suite,
                binary,
                &base,
                &branch,
                Path::new("/b"),
                Path::new("/spill"),
            )
        };

        let dfbench = run(Binary::Dfbench);
        assert_eq!(dfbench.program, "python3");
        assert_eq!(
            dfbench.args,
            [
                "/br/benchmarks/interleave.py",
                "--iterations",
                "6",
                "--max-time",
                "30",
                "--baseline",
                "env DATAFUSION_RUNTIME_MEMORY_LIMIT=1G TMPDIR=/spill \
                 /base/target/release/dfbench tpch --path /b/data/tpch_sf1 \
                 -o /b/results/HEAD/tpch_sf1.json",
                "--branch",
                "env 'RUST_LOG=a b' TMPDIR=/spill /br/target/release/dfbench tpch \
                 --path /b/data/tpch_sf1 -o /b/results/my-branch/tpch_sf1.json",
            ]
        );
        assert_eq!(dfbench.cwd, Path::new("/b"));
        assert_eq!(dfbench.spill_dir.as_deref(), Some(Path::new("/spill")));

        let runner = run(Binary::BenchmarkRunner);
        assert_eq!(
            runner.args[5..],
            [
                "--baseline",
                "env DATAFUSION_RUNTIME_MEMORY_LIMIT=1G SUITE_SETTING=on TMPDIR=/spill \
                 /base/target/release/benchmark_runner tpch --path /b/data \
                 -o /b/results/HEAD/tpch_sf1.json",
                "--branch",
                "env 'RUST_LOG=a b' SUITE_SETTING=on TMPDIR=/spill \
                 /br/target/release/benchmark_runner tpch --path /b/data \
                 -o /b/results/my-branch/tpch_sf1.json",
            ]
        );
    }

    #[test]
    fn shell_quote_round_trips_awkward_words() {
        assert_eq!(shell_quote("plain/path-1.json"), "plain/path-1.json");
        assert_eq!(shell_quote(""), "''");
        assert_eq!(shell_quote("it's"), r"'it'\''s'");
    }

    #[test]
    fn mode_section_states_the_mode_and_each_fallback() {
        assert!(mode_section(&BenchMode::Sequential, &[]).starts_with("**Mode:** sequential"));

        let mode = BenchMode::Interleave(InterleaveOptions {
            iterations: 10,
            max_time: Some(60.0),
        });
        let all_ok = mode_section(&mode, &[("tpch".into(), Outcome::Interleaved)]);
        assert!(all_ok.starts_with("**Mode:** interleaved"));
        assert!(all_ok.contains("at least 10 pairs per query, up to 60s per query"));
        assert!(!all_ok.contains("sequentially"));

        let mixed = mode_section(
            &mode,
            &[
                ("tpch".into(), Outcome::Interleaved),
                (
                    "tpcds".into(),
                    Outcome::Sequential {
                        reason: "the runner has no interleaved form of it".into(),
                    },
                ),
            ],
        );
        assert!(mixed.contains(
            "ran **sequentially** instead:\n\n- `tpcds`: the runner has no interleaved form of it\n"
        ));
        assert!(!mixed.contains("`tpch`"));
    }
}
