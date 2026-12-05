//! Interleaved base/branch runs through DataFusion's `benchmarks/interleave.py`.
//!
//! The default run measures every iteration of the base, then every iteration
//! of the branch. A slow period on the node then lands on one side only. In
//! interleave mode the runner starts a fresh base and branch `dfbench` process
//! per query, and `interleave.py` alternates single iterations between them in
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
//! Interleave mode needs `interleave.py` in the branch checkout and a `dfbench`
//! on both sides that accepts `--lockstep-in`. It covers only the [`suite`]s
//! below. Any other benchmark, or a checkout without that support, runs
//! sequentially, and the result comment says so for each benchmark.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};

use crate::runner::execution::CommandRun;
use crate::runner::shell;

pub const MODE_VAR: &str = "BENCH_MODE";
pub const ITERATIONS_VAR: &str = "INTERLEAVE_ITERATIONS";
pub const MAX_TIME_VAR: &str = "INTERLEAVE_MAX_TIME";

const DEFAULT_ITERATIONS: u32 = 10;

/// How the runner measures the two sides of a `dfbench` benchmark.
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

/// A `dfbench` invocation that `interleave.py` can drive, minus `--query`.
#[derive(Debug, Clone, PartialEq)]
pub struct Suite {
    /// The `dfbench` subcommand and its arguments, without `-o`.
    pub args: Vec<String>,
    /// The file name `bench.sh` gives this benchmark under `results/<side>/`.
    pub results_filename: String,
    /// The query ids, in the `--queries` syntax of `interleave.py`.
    pub queries: String,
}

/// The interleavable form of `bench`, or `None` if the runner has none.
///
/// The arguments match what `bench.sh` (or the runner's direct TPC-H path)
/// passes for a sequential run, so both modes measure the same thing.
/// `--iterations` is left out: in lockstep mode the orchestrator decides
/// every iteration.
pub async fn suite(bench: &str, bench_benchmarks: &Path) -> Result<Option<Suite>> {
    if let Some((tpch_args, results_filename)) = super::bench_datafusion::tpch_direct_args(bench) {
        let sf = flag_value(&tpch_args, "--scale-factor").context("tpch args lack a scale")?;
        let mut args = without_flag(tpch_args.clone(), "--iterations");
        args.extend([
            "--path".into(),
            path_arg(&bench_benchmarks.join(format!("data/tpch_sf{sf}"))),
        ]);
        return Ok(Some(Suite {
            args,
            results_filename,
            queries: "1-22".into(),
        }));
    }
    let Some((data, queries_dir, pushdown)) = clickbench_layout(bench) else {
        return Ok(None);
    };
    let queries_path = bench_benchmarks.join(queries_dir);
    let mut args = vec!["clickbench".to_string()];
    if pushdown {
        args.push("--pushdown".into());
    }
    args.extend([
        "--path".into(),
        path_arg(&bench_benchmarks.join("data").join(data)),
        "--queries-path".into(),
        path_arg(&queries_path),
    ]);
    let names = sql_file_names(&queries_path).await?;
    let Some(queries) = query_id_range(&names) else {
        bail!("no qN.sql files in {}", queries_path.display());
    };
    Ok(Some(Suite {
        args,
        results_filename: format!("{bench}.json"),
        queries,
    }))
}

/// (data path under `data/`, queries dir, `--pushdown`) as `bench.sh` uses them.
fn clickbench_layout(bench: &str) -> Option<(&'static str, &'static str, bool)> {
    Some(match bench {
        "clickbench_1" => ("hits.parquet", "queries/clickbench/queries", false),
        "clickbench_partitioned" => ("hits_partitioned", "queries/clickbench/queries", false),
        "clickbench_pushdown" => ("hits_partitioned", "queries/clickbench/queries", true),
        "clickbench_extended" => ("hits.parquet", "queries/clickbench/extended", false),
        _ => return None,
    })
}

fn flag_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
    let i = args.iter().position(|a| a == flag)?;
    args.get(i + 1).map(String::as_str)
}

fn without_flag(args: Vec<String>, flag: &str) -> Vec<String> {
    let mut out = Vec::with_capacity(args.len());
    let mut skip_value = false;
    for arg in args {
        if skip_value {
            skip_value = false;
        } else if arg == flag {
            skip_value = true;
        } else {
            out.push(arg);
        }
    }
    out
}

fn path_arg(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

async fn sql_file_names(dir: &Path) -> Result<Vec<String>> {
    let mut entries = tokio::fs::read_dir(dir)
        .await
        .with_context(|| format!("reading {}", dir.display()))?;
    let mut names = Vec::new();
    while let Some(entry) = entries.next_entry().await? {
        names.push(entry.file_name().to_string_lossy().into_owned());
    }
    Ok(names)
}

/// `0-N` for files `q0.sql` .. `qN.sql`. `dfbench clickbench` numbers its
/// queries by these files, and `interleave.py` needs the ids up front.
fn query_id_range(file_names: &[String]) -> Option<String> {
    let ids: Vec<u32> = file_names
        .iter()
        .filter_map(|n| n.strip_prefix('q')?.strip_suffix(".sql")?.parse().ok())
        .collect();
    let max = ids.iter().max()?;
    Some(format!("{}-{max}", ids.iter().min()?))
}

/// One side of an interleaved run.
pub struct Side<'a> {
    pub dfbench: &'a Path,
    pub results_file: &'a Path,
    pub extra_env: &'a [String],
}

/// Why `bench` cannot interleave on this run, or `None` if it can.
///
/// `dfbench <subcommand> --help` is the probe because a `dfbench` that
/// predates lockstep support rejects `--lockstep-in` only once a query starts.
pub async fn unsupported_reason(
    script: &Path,
    suite: &Suite,
    base: &Path,
    branch: &Path,
) -> Option<String> {
    if !script.exists() {
        return Some("the branch has no `benchmarks/interleave.py`".into());
    }
    for (side, dfbench) in [("base", base), ("branch", branch)] {
        let help = shell::run_command(
            &path_arg(dfbench),
            &[suite.args[0].as_str(), "--help"],
            Path::new("/"),
        )
        .await
        .unwrap_or_default();
        if !help.contains("--lockstep-in") {
            return Some(format!(
                "the {side} `dfbench {}` does not support `--lockstep-in`",
                suite.args[0]
            ));
        }
    }
    None
}

/// The `python3 interleave.py ...` command for `suite`.
///
/// Each side's command is a string that `interleave.py` splits with `shlex`.
/// It starts with `env`, so the per-side env vars and `TMPDIR` reach only that
/// side's process.
pub fn command(
    script: &Path,
    options: &InterleaveOptions,
    suite: &Suite,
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
        "--queries".into(),
        suite.queries.clone(),
        "--baseline".into(),
        side_command(suite, base, spill_dir),
        "--branch".into(),
        side_command(suite, branch, spill_dir),
    ]);
    CommandRun {
        program: "python3".into(),
        args,
        cwd: cwd.into(),
        spill_dir: Some(spill_dir.into()),
    }
}

fn side_command(suite: &Suite, side: &Side<'_>, spill_dir: &Path) -> String {
    let mut words = vec!["env".to_string()];
    words.extend(side.extra_env.iter().cloned());
    // After `extra_env`, so a trigger cannot move the spill files away from
    // the directory the monitor samples.
    words.push(format!("TMPDIR={}", spill_dir.display()));
    words.push(path_arg(side.dfbench));
    words.extend(suite.args.iter().cloned());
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
    async fn tpch_suite_matches_the_direct_run_without_iterations() {
        let suite = suite("tpch10", Path::new("/b")).await.unwrap().unwrap();
        assert_eq!(
            suite.args,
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
        assert_eq!(suite.queries, "1-22");

        let mem = suite_or_panic("tpch_mem").await;
        assert!(mem.args.contains(&"-m".to_string()));
        assert_eq!(mem.results_filename, "tpch_mem_sf1.json");
    }

    async fn suite_or_panic(bench: &str) -> Suite {
        suite(bench, Path::new("/b")).await.unwrap().unwrap()
    }

    #[tokio::test]
    async fn clickbench_suites_follow_bench_sh() {
        let dir = tempfile::tempdir().unwrap();
        for sub in ["queries/clickbench/queries", "queries/clickbench/extended"] {
            std::fs::create_dir_all(dir.path().join(sub)).unwrap();
        }
        for i in 0..=42 {
            std::fs::write(
                dir.path()
                    .join(format!("queries/clickbench/queries/q{i}.sql")),
                "",
            )
            .unwrap();
        }
        for i in 0..=7 {
            std::fs::write(
                dir.path()
                    .join(format!("queries/clickbench/extended/q{i}.sql")),
                "",
            )
            .unwrap();
        }
        let root = dir.path().display().to_string();

        let s = suite("clickbench_partitioned", dir.path())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            s.args,
            [
                "clickbench".to_string(),
                "--path".into(),
                format!("{root}/data/hits_partitioned"),
                "--queries-path".into(),
                format!("{root}/queries/clickbench/queries"),
            ]
        );
        assert_eq!(s.results_filename, "clickbench_partitioned.json");
        assert_eq!(s.queries, "0-42");

        let s = suite("clickbench_pushdown", dir.path())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(s.args[1], "--pushdown");
        assert_eq!(s.args[3], format!("{root}/data/hits_partitioned"));

        let s = suite("clickbench_extended", dir.path())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(s.args[2], format!("{root}/data/hits.parquet"));
        assert_eq!(s.queries, "0-7");

        let s = suite("clickbench_1", dir.path()).await.unwrap().unwrap();
        assert_eq!(s.args[2], format!("{root}/data/hits.parquet"));
        assert_eq!(s.results_filename, "clickbench_1.json");

        assert!(suite("tpcds", dir.path()).await.unwrap().is_none());
        assert!(suite("sort_pushdown", dir.path()).await.unwrap().is_none());
    }

    #[test]
    fn query_id_range_ignores_other_files() {
        let names: Vec<String> = ["q2.sql", "q0.sql", "q1.sql", "README.md", "qx.sql"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(query_id_range(&names).as_deref(), Some("0-2"));
        assert_eq!(query_id_range(&[]), None);
    }

    #[test]
    fn command_passes_each_side_its_env_and_output() {
        let suite = Suite {
            args: vec!["tpch".into(), "--path".into(), "/b/data/tpch_sf1".into()],
            results_filename: "tpch_sf1.json".into(),
            queries: "1-22".into(),
        };
        let base_env = vec!["DATAFUSION_RUNTIME_MEMORY_LIMIT=1G".to_string()];
        let branch_env = vec!["RUST_LOG=a b".to_string()];
        let run = command(
            Path::new("/br/benchmarks/interleave.py"),
            &InterleaveOptions {
                iterations: 6,
                max_time: Some(30.0),
            },
            &suite,
            &Side {
                dfbench: Path::new("/base/target/release/dfbench"),
                results_file: Path::new("/b/results/HEAD/tpch_sf1.json"),
                extra_env: &base_env,
            },
            &Side {
                dfbench: Path::new("/br/target/release/dfbench"),
                results_file: Path::new("/b/results/my-branch/tpch_sf1.json"),
                extra_env: &branch_env,
            },
            Path::new("/b"),
            Path::new("/spill"),
        );
        assert_eq!(run.program, "python3");
        assert_eq!(
            run.args,
            [
                "/br/benchmarks/interleave.py",
                "--iterations",
                "6",
                "--max-time",
                "30",
                "--queries",
                "1-22",
                "--baseline",
                "env DATAFUSION_RUNTIME_MEMORY_LIMIT=1G TMPDIR=/spill \
                 /base/target/release/dfbench tpch --path /b/data/tpch_sf1 \
                 -o /b/results/HEAD/tpch_sf1.json",
                "--branch",
                "env 'RUST_LOG=a b' TMPDIR=/spill /br/target/release/dfbench tpch \
                 --path /b/data/tpch_sf1 -o /b/results/my-branch/tpch_sf1.json",
            ]
        );
        assert_eq!(run.cwd, Path::new("/b"));
        assert_eq!(run.spill_dir.as_deref(), Some(Path::new("/spill")));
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
