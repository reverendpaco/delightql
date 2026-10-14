// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
use crate::output_format::OutputFormat;
/// Command-line argument parsing for DelightQL CLI
use clap::{Parser, Subcommand, ValueEnum};
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    name = "delightql",
    version = delightql_buildinfo::human_static(),
    about = "DelightQL - Query language transpiler",
    long_about = None,
    disable_help_subcommand = true,
    after_help = "EXAMPLES:\n  \
dql query '_(a, b @ 1, 2 ; 3, 4)'                    # no database: an anonymous table\n  \
dql query --db app.db 'users(*), age > 30'\n  \
dql query --db app.db 'users(_, name, age)'          # positional pattern: one slot per column, _ discards\n  \
dql query --db app.db 'users(uid, name, _), orders(_, uid, total) |> %(name ~> sum:(total) as spent)'\n  \
echo 'users(*) ~> count:(*) as n' | dql query --db app.db   # as names the column\n  \
dql query --db app.db --to sql -f raw 'users(*)'\n  \
dql explain semantic/cast\n\n\
FINDING YOUR WAY:\n  \
dql query --db app.db 'ls(*), namespace = \"main\"'    # the database's tables\n  \
dql query --db app.db 'users(^)'                     # a table's columns, in order\n  \
dql explain semantic/arity                           # what an error's [identifier] means\n  \
dql man examples                                     # runnable examples\n\n\
The pipe is |> (feeds a relation into %()/#()/+() operators); ~> is the\n\
aggregate separator, not the pipe. A shared bare variable (uid above) IS\n\
the join. Depth lives in the manual: dql man dql lists every page; the\n\
language reference is dql book reference."
)]
pub struct CliArgs {
    /// Subcommand to execute (if omitted and no flags, starts REPL)
    #[command(subcommand)]
    pub command: Option<Command>,

    // Consumer lists in the doc one-liners below mirror the refusal
    // matrix in main.rs: clap propagates global flags into every
    // subcommand's --help, including subcommands that refuse them —
    // so each flag's own text must say where it works. A hidden command
    // is left out of the list.
    /// SQLite database file (query, book)
    #[arg(long = "db", value_name = "DATABASE", global = true)]
    pub database: Option<PathBuf>,

    /// With --db: create the database file if missing (query only)
    #[arg(long = "create-db", global = true, requires = "database")]
    pub create_db: bool,

    /// Prefix for structured error records on stderr (default: the invisible ASCII RS byte, 0x1E; see dql(1))
    #[arg(long, global = true, default_value = "\x1E", hide_default_value = true)]
    pub error_prefix: String,

    /// Error record body format on stderr: text or json
    #[arg(long, global = true, value_enum, default_value = "text")]
    pub error_format: ErrorFormat,

    /// Render a compile stage (--to sql) for this dialect instead of the connection's: sqlite or duckdb; refused on an executing invocation
    /// Retired. A statement compiles and runs in the dialect of the
    /// connection its reads reach; the spelling is kept only so a request
    /// for the old override refuses with guidance instead of being parsed
    /// as an unknown argument.
    #[arg(long, global = true, hide = true, value_name = "DIALECT")]
    pub dialect: Option<String>,

    /// Mechanism for reaching a postgres resource: fatboy (default) or siso (query only)
    #[arg(long, global = true, value_name = "MECHANISM", hide = true)]
    pub via: Option<String>,
}

/// Subcommands for DelightQL CLI
#[derive(Subcommand)]
pub enum Command {
    /// Print build identity (machine-readable with --json)
    Version {
        /// Emit as a single-line JSON object
        #[arg(long)]
        json: bool,
    },

    /// Execute a query (from string, file, or stdin)
    #[command(visible_alias = "q")]
    Query {
        /// Query string (if omitted: reads stdin, or starts the REPL on a TTY)
        query: Option<String>,

        /// Read the query from FILE ('-' means stdin)
        #[arg(long, conflicts_with = "query")]
        file: Option<PathBuf>,

        /// Inspect instead of executing: the generated SQL, or a digest of a pure statement (an effect refuses)
        #[arg(long, value_enum)]
        to: Option<Stage>,

        /// Output format (table, box, json, jsonl, csv, tsv, list, raw; hash and fingerprint digest an executed result)
        #[arg(short = 'f', long, value_parser = parse_output_format)]
        format: Option<OutputFormat>,

        /// Suppress headers in results
        #[arg(long, short = 'n')]
        no_headers: bool,

        /// Disable output sanitization (allows raw terminal control sequences)
        #[arg(long)]
        no_sanitize: bool,

        /// Suppress REPL banner and meta output (interactive mode only)
        #[arg(long, short = 'q')]
        quiet: bool,

        /// Execute multiple queries sequentially (for a file of queries without the #!dql query-sequence line, which selects this alone)
        #[arg(long)]
        sequential: bool,

        /// Re-run a recorded session through the real terminal: a
        /// replay-script.<MS> file, or a bug-<MS>.tgz from `.bug`
        #[cfg(feature = "repl")]
        #[arg(long, value_name = "SCRIPT|TARBALL", conflicts_with_all = ["query", "file"])]
        replay_repl: Option<PathBuf>,
    },

    /// Format/prettify DelightQL code
    Format {
        /// Source code or file path (if omitted, reads from stdin)
        source: Option<String>,

        /// Style bundle from sys::format.bundle (e.g. "book"); a
        /// .dql-format file still overrides individual knobs
        #[arg(long)]
        style: Option<String>,

        /// Use colored output (always, auto, never)
        #[arg(long, default_value = "auto")]
        color: ColorMode,

        /// Print nothing; exit 0 if already formatted, 1 if not,
        /// 2 if the formatter cannot determine (parse error, unhandled
        /// construct). For CI enforcement.
        #[arg(long)]
        fail_if_not_formatted: bool,
    },

    /// Tools for ad-hoc data munging and manipulation. Hidden: alpha does
    /// not promise them, but they keep working when named.
    #[command(alias = "t", hide = true)]
    Tools {
        #[command(subcommand)]
        tool: ToolCommand,
    },

    /// Show a manual page (tokens hyphen-join: `dql man dql target` = dql-target(1))
    Man {
        /// Optional leading section number, then name tokens
        name: Vec<String>,
    },

    /// Emit an embedded documentation book as Markdown (bare: list books)
    Book {
        /// Book name (currently: reference)
        name: Option<String>,
        /// Also write the bundle's images into DIR (default: images/) so
        /// the emitted markdown's relative references resolve for pandoc
        #[arg(long, value_name = "DIR", num_args = 0..=1, default_missing_value = "images")]
        export_images: Option<PathBuf>,
    },

    /// Editor support: export the embedded grammar, highlight queries, and compiled parser
    Editor {
        #[command(subcommand)]
        action: EditorCommand,
    },

    /// Show a command's manual page (`dql help query` = `dql man query`; bare = usage)
    Help {
        /// Command name tokens (same grammar as `dql man`)
        name: Vec<String>,
    },

    /// Generate shell completions to stdout
    Completions {
        /// Shell to generate completions for
        #[arg(value_enum)]
        shell: clap_complete::Shell,
    },

    /// Run self-diagnostics (checks dql's own health)
    Selftest {
        /// Emit findings as a JSON array (machine-readable, for CI)
        #[arg(long)]
        json: bool,

        /// Treat warnings as failures (exit nonzero on any WARN)
        #[arg(long)]
        strict: bool,
    },

    /// Explain a DelightQL identifier (error, danger gate, or config)
    Explain {
        /// The identifier to explain
        identifier: String,
    },

    /// Manage target adapters (the per-engine fatboy binaries)
    Target {
        #[command(subcommand)]
        action: TargetCommand,
    },

    /// Hidden implementation channel: the REPL's parser containment worker.
    /// Spawned by the interactive client from its own executable; framed
    /// stdin/stdout protocol, no compatibility promise, absent from help.
    #[cfg(feature = "repl")]
    #[command(hide = true, name = "__repl-parser-worker")]
    ReplParserWorker {
        /// Parent-minted worker generation this process serves.
        #[arg(long)]
        generation: u64,
    },

    /// Start the internal relay-protocol server on a Unix socket (no compatibility promise; see man dql-server)
    #[command(hide = true)]
    Server {
        /// Unix socket path (default: /tmp/dql-{pid}.sock)
        #[arg(long)]
        socket: Option<std::path::PathBuf>,

        /// Number of worker threads (default: available CPUs)
        #[arg(long, default_value = "0")]
        workers: usize,

        /// Shut down after N seconds of no messages (0 = disabled)
        #[arg(long, default_value = "0")]
        idle_timeout: u64,

        /// Shut down after N seconds with zero active connections (0 = disabled)
        #[arg(long, default_value = "0")]
        socket_idle_timeout: u64,
    },
}

/// Subcommands under `dql editor`
#[derive(Subcommand)]
pub enum EditorCommand {
    /// Write the editor-support artifacts into DIR: parser/delightql.so +
    /// queries/delightql/*.scm (an editor runtimepath) and grammar/
    /// (a rebuildable tree-sitter project)
    Export {
        /// Output directory, which must be named (created if absent)
        #[arg(long, value_name = "DIR")]
        dir: PathBuf,

        /// Overwrite the files of an earlier export without asking
        #[arg(long)]
        force: bool,
    },
}

/// Subcommands under `dql target`. An adapter is put in place by its
/// package, or by hand beside dql, in the store or on PATH; dql never
/// fetches one.
#[derive(Subcommand)]
pub enum TargetCommand {
    /// Show each known adapter and where it resolves from
    #[command(visible_alias = "ls")]
    List,
}

/// Subcommands under `dql tools`
#[derive(Subcommand)]
pub enum ToolCommand {
    /// JSON destructuring from stdin
    #[command(visible_alias = "j")]
    Jstruct {
        /// DQL query to run against j(j TEXT)
        query: String,

        /// Output format (table, box, json, jsonl, csv, tsv, list, raw; hash and fingerprint digest an executed result)
        #[arg(short = 'f', long, value_parser = parse_output_format)]
        format: Option<OutputFormat>,

        /// Inspect instead of executing: a compile stage, or a digest of a pure statement (an effect refuses)
        #[arg(long, value_enum)]
        to: Option<Stage>,
    },

    /// CSV destructuring from stdin
    #[command(visible_alias = "c")]
    Csvstruct {
        /// DQL query to run against c(...)
        query: String,

        /// Output format (table, box, json, jsonl, csv, tsv, list, raw; hash and fingerprint digest an executed result)
        #[arg(short = 'f', long, value_parser = parse_output_format)]
        format: Option<OutputFormat>,

        /// Inspect instead of executing: a compile stage, or a digest of a pure statement (an effect refuses)
        #[arg(long, value_enum)]
        to: Option<Stage>,

        /// First row is column headers
        #[arg(long)]
        has_headers: bool,

        /// Field delimiter (default: comma)
        #[arg(long, default_value = ",")]
        delimiter: String,
    },

    /// Multi-source file munging (load tables from files, then query)
    #[command(visible_alias = "m")]
    Filemunge {
        /// DQL query to run against loaded tables
        query: String,

        /// Table spec: name:format[:noheader] path
        /// Formats: csv, tsv, json-singleton
        /// csv/tsv default to header; add :noheader to override
        #[arg(long = "table", num_args = 2, value_names = ["SPEC", "PATH"])]
        tables: Vec<String>,

        /// Output format (table, box, json, jsonl, csv, tsv, list, raw; hash and fingerprint digest an executed result)
        #[arg(short = 'f', long, value_parser = parse_output_format)]
        format: Option<OutputFormat>,

        /// Inspect instead of executing: a compile stage, or a digest of a pure statement (an effect refuses)
        #[arg(long, value_enum)]
        to: Option<Stage>,
    },
}

impl Command {
    /// The compile stage this command renders at, when it inspects rather
    /// than executes: the `--to` of `query` and of the tools that take one.
    pub fn compile_stage(&self) -> Option<&'static str> {
        let to = match self {
            Command::Query { to, .. } => *to,
            Command::Tools { tool } => match tool {
                ToolCommand::Jstruct { to, .. } | ToolCommand::Csvstruct { to, .. } | ToolCommand::Filemunge { to, .. } => *to,
            },
            _ => None,
        };
        to.and_then(Stage::compile_stage)
    }
}

/// Body format for structured error records. With the default RS
/// prefix, json mode is exactly RFC 7464 (JSON text sequences —
/// what `jq --seq` reads): RS + JSON + LF.
#[derive(Debug, Clone, Copy, PartialEq, ValueEnum)]
pub enum ErrorFormat {
    /// `[uri] message` / `Error: message`
    Text,
    /// `{"uri": ..., "message": ...}` (uri null when unbadged)
    Json,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum ColorMode {
    /// Always use colors
    Always,
    /// Auto-detect based on terminal (default)
    Auto,
    /// Never use colors
    Never,
}

/// What `--to` asks for. Every value but `results` is an INSPECTION: the
/// statement is compiled, or — for the digests — run only if the compiler
/// finds it effect-free, on a session that refuses an effect before any
/// dispatcher runs. `results` (the default) is the executing road. The
/// compile stages before `sql` are hidden: accepted when named, absent from
/// help, completions, `cli::surface` and the REPL's `.to` list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Stage {
    /// Show CST (Concrete Syntax Tree)
    #[value(hide = true)]
    Cst,
    /// Show Unresolved AST
    #[value(name = "ast-unresolved", hide = true)]
    AstUnresolved,
    /// Show the frozen graph: the middle's one elaborated form, every name
    /// bound and every judgment decided
    #[value(hide = true)]
    Graph,
    /// Show generated SQL
    Sql,
    /// Execute query and show results (default)
    Results,
    /// Show result fingerprint JSON for semantic comparison
    Fingerprint,
    /// Show just the data hash as plain text (column-name independent)
    Hash,
}

impl Stage {
    /// The `sys::execution.compile` stage name this asks for, when it asks
    /// for a compilation rather than a result.
    pub fn compile_stage(self) -> Option<&'static str> {
        match self {
            Stage::Cst => Some("cst"),
            Stage::AstUnresolved => Some("ast-unresolved"),
            Stage::Graph => Some("graph"),
            Stage::Sql => Some("sql"),
            Stage::Results | Stage::Fingerprint | Stage::Hash => None,
        }
    }

    /// The digest this asks for, when it asks for one of a result.
    pub fn digest(self) -> Option<crate::output_format::Digest> {
        use crate::output_format::Digest;
        match self {
            Stage::Fingerprint => Some(Digest::Fingerprint),
            Stage::Hash => Some(Digest::Hash),
            Stage::Cst | Stage::AstUnresolved | Stage::Graph | Stage::Sql | Stage::Results => None,
        }
    }
}

/// `cmd` without its hidden subcommands and options, at every level: the
/// tree shell completion is generated from. clap_complete's generators
/// filter hidden values but keep hidden subcommands, and some shells keep
/// hidden options, so a hidden item would otherwise be offered. clap takes
/// names as `'static` strings, so the tree it copies from lives as long.
pub fn listed_command(cmd: &'static clap::Command) -> clap::Command {
    let mut listed = clap::Command::new(cmd.get_name())
        .visible_aliases(cmd.get_visible_aliases())
        .disable_help_subcommand(cmd.is_disable_help_subcommand_set())
        .args(
            cmd.get_arguments()
                .filter(|arg| !arg.is_hide_set())
                .cloned(),
        )
        .subcommands(
            cmd.get_subcommands()
                .filter(|sub| !sub.is_hide_set())
                .map(listed_command),
        );
    if let Some(about) = cmd.get_about() {
        listed = listed.about(about.clone());
    }
    if let Some(version) = cmd.get_version() {
        listed = listed.version(version);
    }
    listed
}

fn parse_output_format(s: &str) -> Result<OutputFormat, String> {
    OutputFormat::from_str(s).ok_or_else(|| {
        format!(
            "Invalid format '{}'. Available formats: {}",
            s,
            OutputFormat::all_formats().join(", ")
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn consult_flag_is_removed() {
        // --consult does not exist: consult!() in DQL source is the one
        // spelling. The flag must not quietly return as an alias.
        let parsed = CliArgs::try_parse_from(["dql", "query", "--consult", "x.dql", "users(*)"]);
        assert!(parsed.is_err(), "--consult must be an unknown flag");
    }

    #[test]
    fn sink_flag_is_removed() {
        // Emit is a silent reserve: no CLI surface may advertise or
        // accept a sink binding. Row fan-out belongs to the effect
        // algebra (stdout!, sink!) when it lands.
        let parsed = CliArgs::try_parse_from(["dql", "query", "--sink", "a=b.csv", "users(*)"]);
        assert!(parsed.is_err(), "--sink must be an unknown flag");
    }

    /// The words of `text`, a word being a run of letters, digits and
    /// hyphens: `--via`, `ast-unresolved`, and `tools` inside
    /// `dql__subcmd__tools`.
    fn words(text: &str) -> std::collections::BTreeSet<String> {
        text.split(|c: char| !(c.is_ascii_alphanumeric() || c == '-'))
            .filter(|word| !word.is_empty())
            .map(str::to_string)
            .collect()
    }

    /// What alpha hides is accepted when named, and named nowhere a user
    /// looks for what dql offers: not in help, not in shell completions
    /// (`cli::surface` is tested beside its builder).
    #[test]
    fn hidden_surface_is_accepted_but_not_listed() {
        for argv in [
            &["dql", "tools", "jstruct", "j(*)"][..],
            &["dql", "t", "csvstruct", "--has-headers", "c(*)"],
            &[
                "dql",
                "tools",
                "filemunge",
                "--table",
                "t:csv",
                "t.csv",
                "t(*)",
            ],
            &["dql", "server", "--socket-idle-timeout", "5"],
            &["dql", "query", "--via", "siso", "users(*)"],
            &["dql", "query", "--to", "cst", "users(*)"],
            &["dql", "query", "--to", "ast-unresolved", "users(*)"],
            &["dql", "query", "--to", "graph", "users(*)"],
            // The retired override parses so that main refuses it by name.
            &["dql", "query", "--dialect", "duckdb", "users(*)"],
        ] {
            assert!(
                CliArgs::try_parse_from(argv).is_ok(),
                "{argv:?} must be accepted"
            );
        }

        let hidden = [
            "tools",
            "jstruct",
            "csvstruct",
            "filemunge",
            "server",
            "--via",
            "cst",
            "ast-unresolved",
            "graph",
            "postgres",
            "postgresql",
            "mysql",
            "sqlserver",
            "repl-parser-worker",
        ];
        let mut built = CliArgs::command();
        built.build();
        let mut listings = vec![(
            "dql --help".to_string(),
            built.render_long_help().to_string(),
        )];
        for sub in ["query", "format", "target", "editor"] {
            let help = built
                .find_subcommand_mut(sub)
                .expect("a listed command")
                .render_long_help()
                .to_string();
            listings.push((format!("dql {sub} --help"), help));
        }
        let root = Box::leak(Box::new(CliArgs::command()));
        for shell in <clap_complete::Shell as ValueEnum>::value_variants() {
            let mut script = Vec::new();
            clap_complete::generate(*shell, &mut listed_command(root), "dql", &mut script);
            listings.push((
                format!("dql completions {shell}"),
                String::from_utf8(script).expect("a completion script is text"),
            ));
        }
        for (listing, text) in &listings {
            let words = words(text);
            for word in hidden {
                assert!(!words.contains(word), "{listing} names {word}");
            }
        }
        // The pruned tree keeps everything that is listed.
        let listed = listed_command(root);
        let names = |cmd: &clap::Command| {
            cmd.get_subcommands()
                .filter(|sub| !sub.is_hide_set())
                .map(|sub| sub.get_name().to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(names(&listed), names(root));
        assert!(listed
            .find_subcommand("query")
            .is_some_and(|query| query.get_arguments().any(|arg| arg.get_id() == "to")));
    }

    /// Surface alpha does not promise is refused, never accepted and
    /// ignored: `mount!` attaches a database, danger gates and config are
    /// annotations in the query, the REPL colors with its own rules, man
    /// pages are read through `dql man`, and dql never installs or
    /// verifies an adapter (a package puts it in place).
    #[test]
    fn dropped_surface_is_refused() {
        for argv in [
            &["dql", "query", "--debug", "+timing", "users(*)"][..],
            &["dql", "query", "--attach", "x.db=x", "users(*)"],
            &["dql", "query", "--highlights", "h.scm", "users(*)"],
            &["dql", "query", "--theme", "t.toml", "users(*)"],
            &[
                "dql",
                "query",
                "--danger",
                "semantics/min_multiplicity=ON",
                "users(*)",
            ],
            &[
                "dql",
                "query",
                "--config",
                "generation/rule/inlining/view=ON",
                "users(*)",
            ],
            &["dql", "format", "--highlights", "h.scm", "users(*)"],
            &["dql", "format", "--theme", "t.toml", "users(*)"],
            &["dql", "man", "--dump", "out"],
            &["dql", "target", "install", "duckdb", "--from", "dir"],
            &["dql", "target", "verify"],
        ] {
            assert!(
                CliArgs::try_parse_from(argv).is_err(),
                "{argv:?} must be refused"
            );
        }
    }
}
