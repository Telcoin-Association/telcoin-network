//! DB diagnostics command.
//!
//! `db stats` prints read-only statistics for the execution database. `db validate` walks a
//! consensus epoch pack's `data` stream and reports integrity issues, reproducing the importer's
//! `MissingBatches` check and classifying each missing batch as Absent (a real data gap) vs
//! Misordered (present, but in the wrong consensus-header group). `db reset-execution` moves the
//! execution database aside, so the next start rebuilds it from genesis (`reset_execution`).
//! `db migrate-execution` runs the MDBX to tn-lmdb migration of the execution database with the
//! node stopped (`tn_reth::migrate_reth_db`).

use crate::{
    node::{validate_faucet_build, NamedChain, OptInValueParser},
    version::SHORT_VERSION,
};
use clap::{Args, Parser, Subcommand};
use comfy_table::{Cell, Row, Table as ComfyTable};
use eyre::{bail, eyre};
use human_bytes::human_bytes;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tn_config::{Config, ConfigFmt, ConfigTrait as _, PidLock, TelcoinDirs};
use tn_reth::{
    db_check, db_table_stats, iter_static_files, migrate_reth_db, refuse_pending_migration,
    snapshot::{check_scaffold_window, SnapshotRestorer},
    DatabaseArgs, DatadirFormat, DbCheckReport, DbTableStat, RethCommand, RethConfig, RethEnv,
    StaticFileProvider, TNPrimitives, TxBodies, DB_CHECK_NEEDS_STOPPED_NODE,
    DB_TABLE_STATS_NEEDS_STOPPED_NODE,
};
use tn_storage::{
    consensus::{ConsensusChain, PastPackCheck},
    consensus_pack::{
        legacy_migration_dry_run, pack_unsealed_version, wal_consistent_end, ConsensusPack,
        EpochMigrate, EpochRepair, DATA_NAME, SENTINEL_MIN_VERSION,
    },
    epoch_records::{validate_record_against_anchor, EpochRecordDb, EpochRecordValidation},
    exec_state_pack::{ExecStatePackReader, VerifyReport},
    pack_validate::{
        classify_physical_corruption, incomplete_trailing_output, lost_pack_remedy,
        recovery_refusal, validate_pack_file, validate_pack_file_bounded, Verdict,
    },
};
use tn_types::{
    BlockNumHash, BlsPublicKey, Committee, Epoch, EpochCertificate, EpochDigest, EpochRecord,
    ExecHeader, SealedHeader, TaskManager, B256,
};

mod load_state_marker;
mod reset_execution;
pub(crate) use load_state_marker::refuse_interrupted_load_state;
pub(crate) use reset_execution::refuse_interrupted_reset;

/// Inspect, check and repair the execution and consensus databases.
#[derive(Debug, Parser)]
pub struct DbCommand {
    /// Database diagnostics subcommand.
    #[command(subcommand)]
    command: DbSubcommand,
}

/// Supported database diagnostics subcommands.
#[derive(Debug, Subcommand)]
enum DbSubcommand {
    /// Report the execution database's static files and table sizes.
    ///
    /// Prints the static files, then the storage format the reth database records (its layout,
    /// and whether it stores each transaction inline or as its position in the consensus packs,
    /// which then hold its only copy), then each table of the reth database (rows, pages and
    /// size).
    /// Read-only (changes no file). The default (tn-lmdb) build needs the node stopped: it refuses
    /// while a node holds the datadir, and holds the datadir while it runs, so a node started
    /// meanwhile is refused until the report finishes. It never migrates: it refuses an MDBX
    /// database not yet migrated to tn-lmdb (the node's first start migrates it), and an
    /// `mdbx.dat` the node refuses too. A build with the `mdbx` feature reads while the node runs,
    /// and refuses a tn-lmdb or migrated database as the node does. Refuses a datadir an
    /// unfinished `db reset-execution` left.
    Stats,

    /// Check the execution database's pages for damage.
    ///
    /// Runs the tn-lmdb engine's full check of the reth database (`db/tn-lmdb.dat`) at its newest
    /// committed state: every page's checksum and structure, every tree and overflow run, each
    /// table's counts and the file's page accounting, which reads do not run. It checks nothing
    /// else: not the static files (`static_files/`, where damage shows only when a read reaches
    /// it), and not the consensus database (`db validate` and `db repair` check its packs, `db
    /// tndb-stat` replays its logs). Read-only (changes no file); the node MUST be stopped: it
    /// refuses while a node holds the datadir, and holds the datadir while it runs. Damage is an
    /// error naming what failed. It reads through the OS page cache: after a write error, reboot
    /// the host before it, or it may check cached pages the device never took. Refuses a datadir
    /// an unfinished `db reset-execution` left. A build with the `mdbx` feature refuses: MDBX
    /// keeps no page checksums.
    Check,

    /// Migrate the execution database from MDBX to tn-lmdb now.
    ///
    /// Runs, with the node stopped, the migration the node's next start would run (the default,
    /// tn-lmdb, build; a build with the `mdbx` feature refuses). It writes, with no dry run: it
    /// copies `db/mdbx.dat` into `db/tn-lmdb.dat`, verifies the copy, and then removes the MDBX
    /// files. Takes the node's `--db.*` flags, so the migrated file gets the page size,
    /// reservation and growth step the node runs with: pass the node's. Refuses while a node
    /// holds the datadir, and holds the datadir while it runs. Finishes a migration a stopped
    /// start left after its commit point, refuses what the node's start refuses (too little
    /// free disk, an unfinished `db reset-execution` or `db load-state` included), and with no
    /// MDBX database has nothing to do. Prints the rows migrated per table.
    MigrateExecution(DbMigrateExecutionArgs),

    /// Check one consensus epoch pack for damage.
    ///
    /// Walks the pack's `data` log and reports integrity issues: a torn tail that a restart or `db
    /// repair` truncates, or damage that loses data, with what to do about it. Takes a pack's path
    /// (an `epoch-<N>` directory or its `data` file, anywhere), or `--epoch N` alone for
    /// `<datadir>/consensus-db/epochs/epoch-<N>` (for an interrupted install, the last good copy
    /// `epoch-<N>.replaced` the node's next start puts back), or `--all` for every epoch of the
    /// datadir (from its lowest pack to its newest, failing on a missing past one). Takes no
    /// datadir lock. Read-only (changes no file). Validate the newest epoch, or one whose pack is
    /// not sealed yet, only with the node STOPPED: a running node may truncate or grow that file
    /// under this command, which can then crash (SIGBUS; the node's data is not harmed), and the
    /// command warns when it sees such a pack. A sealed past epoch can be validated while the node
    /// runs. With `--epoch N` or `--all`, a past epoch's pack (one before the epoch the node
    /// resumes from) that validates is then checked against the datadir's epoch records: it must
    /// end with the final output the local record of its epoch names, and is INVALID when it does
    /// not (a prefix of the epoch, a pack holding only its meta, another chain's pack); one the
    /// records cannot judge yet (no record of its epoch, say) is reported not checked. A pack
    /// named by its path is checked for its integrity only. Exits non-zero for damage, for a
    /// pack that is not its whole past epoch, and for a torn tail in a past epoch (which only
    /// `db repair` truncates); with `--all`, when any epoch fails.
    Validate(DbValidateArgs),

    /// Repair consensus packs and epoch records at rest (dry run unless --force).
    ///
    /// For each epoch's pack: truncates a torn tail of its `data` log and rebuilds its indexes
    /// from that log, then seals it. With `--force` it also opens the epoch-records DB
    /// (`epochs.pack`, `epoch_certs.pack`), which heals it (a torn tail truncated, indexes
    /// rebuilt), and first puts back an interrupted install (`epoch-N.replaced` with no `epoch-N`)
    /// as the node's next start would. Damage it cannot repair is reported with its recovery,
    /// never touched. Without `--epoch` it skips the newest epoch (the one a running node holds
    /// open); name it with `--epoch N` once the node is stopped. The node MUST be stopped: it
    /// refuses while a node holds the datadir, and holds the datadir while it runs. The dry run
    /// reports what `--force` would do and changes nothing; it exits 0 when it finds only what
    /// `--force` would repair. It does not open an interrupted install's copy: it names the ones
    /// `--force` checks once it has put them back, and `db validate --epoch N` checks a copy now.
    /// Exits non-zero when anything is unrepairable or a check failed.
    Repair(DbRepairArgs),

    /// Migrate legacy consensus packs to v2 (dry run unless --force).
    ///
    /// Rewrites each legacy (pre-v2) epoch pack into a v2 data log (header-first), rebuilds its
    /// indexes, and seals it. The node migrates a pack itself only when it resumes its epoch or
    /// reads the epoch's consensus data (for a peer, or a consensus lookup); reads of its
    /// transactions by position fail on a legacy pack until it is migrated.
    /// The node MUST be stopped: it refuses while a node holds the datadir, and holds the datadir
    /// while it runs. Without `--force` it reports what it would migrate and changes nothing. A
    /// pack whose committed data is damaged is reported with its recovery, never truncated. Exits
    /// non-zero when a pack could not be migrated.
    Migrate(DbMigrateArgs),

    /// Re-import one past epoch's consensus pack from a copy (dry run unless --force).
    ///
    /// Puts back the pack of past epoch N (`<datadir>/consensus-db/epochs/epoch-N`) from a copy:
    /// this node's backup of `epoch-N`, or another node's sealed `epoch-N` (only its `data` file
    /// is read). A legacy v0 (batches-first) copy, a backup from before the header-first format,
    /// is refused: convert it first with `db migrate --force` in a scratch datadir, as the
    /// refusal says. The copy is not trusted: it goes through the import a peer's stream takes,
    /// which checks its last output against this node's certified record of epoch N and every
    /// earlier one by its parent links, and it is installed only once verified, sealed and
    /// read back, renamed into place as the node installs an import. It replaces a missing
    /// pack, a damaged one, or an interrupted install whose copy is damaged. Epoch 0's copy is
    /// checked against certified record 0 and the genesis committee (the datadir's
    /// `genesis/committee.yaml`), which the node opens epoch 0 with. It refuses the epoch
    /// the node resumes and any later one (and a datadir with no latest-consensus hint, whose
    /// resume epoch is unknown), an epoch whose certified record (or
    /// the record before it) this node lacks, a copy inside the epochs directory (put it
    /// elsewhere: the import and the node remove directories there), and a pack in place that
    /// validates and ends with the epoch's certified final output. The node MUST be stopped: it
    /// refuses while a node holds the datadir, and holds the datadir while it runs. Without
    /// `--force` it imports and verifies the copy in a directory of its own under the epochs
    /// directory (`import-N`), removes that, and changes nothing else. It needs about the pack's
    /// size free on the datadir's filesystem beyond the floor a peer's import keeps free (one
    /// growth step of the execution database plus a margin; pass the node's `--db.growth-step` if
    /// it runs with one), and stops before free space drops below that floor. Exits non-zero when
    /// it refuses or the copy fails.
    ImportEpoch(DbImportEpochArgs),

    /// Restore a state-export bundle into a fresh datadir.
    ///
    /// Loads an EVM state export (an `epoch-N` directory written by `--enable-state-export`) into
    /// a new reth database, and rebuilds the consensus pack of the bundle's epoch and the epoch
    /// records under `consensus-db/`. The bundle must hold `state_data`, `consensus_data`,
    /// `epoch_records` and `epoch_certs`, from the close of an epoch of 1 or more. Fresh datadir
    /// only: it refuses a datadir whose execution database holds blocks past genesis, one with an
    /// MDBX database still to migrate, one an unfinished `db reset-execution` left, and one whose
    /// `consensus-db/epochs` holds the bundle epoch's pack (move `consensus-db` aside first; a
    /// validator restored that way stays stopped until the network has closed the last epoch it
    /// took part in). The node must be stopped: it refuses while a node holds the datadir, and
    /// holds the datadir while it runs. Before it writes anything it verifies the bundle's whole
    /// certificate chain against the genesis committee, and the state against the last epoch
    /// record. The import can run for hours on a large state. A failed run removes the chain data
    /// it created (never keys or config); a stopped one (killed, power lost) leaves a marker the
    /// node refuses (written before the run creates the execution database or, in a datadir that
    /// held chain data, once it has found that database at genesis), and a rerun with the same
    /// bundle removes what it created and restores again. `--verify-only` runs those checks and
    /// the ones the restore makes as it writes (the state data read whole, its header window,
    /// the consensus pack's import in the system temp directory) on the bundle and stops,
    /// writing nothing to the datadir.
    ///
    /// The database gets the format new datadirs get: it holds no transaction up to the pack's
    /// block, and in the default build stores each later transaction as its position in the
    /// consensus packs the node saves from the next epoch on, so it never needs a pack from before
    /// the restore.
    LoadState(DbLoadStateArgs),

    /// Report what the consensus database (tndb) holds.
    ///
    /// For each environment (`epoch`, `kad`, `cache`): its generation, log, live and dead bytes,
    /// and each table's rows and index state. It replays each log as an open would, so a log it
    /// cannot read is reported as an error. Read-only (changes no file); refuses while a node
    /// holds the datadir, as the other at-rest tools do, and holds the datadir while it runs, so a
    /// node started meanwhile is refused until the report finishes.
    TndbStat,

    /// Move the execution database aside (dry run unless --force).
    ///
    /// The next start rebuilds it from genesis by re-executing the chain, in the storage layout
    /// new datadirs get. Moves `db`, `static_files` and `restored-state-floor` into
    /// `execution-reset-<UTC time>` under the datadir (renames, never deletes: moving them back
    /// undoes it); the consensus database, keys and config stay. The node MUST be stopped: it
    /// refuses while a node holds the datadir, and holds the datadir while it runs. Refuses a
    /// datadir whose consensus database lacks the pack of an epoch the node cannot fetch again,
    /// one at or below the epoch it resumes from (one bootstrapped with `db load-state` lacks
    /// every epoch below the restored one): the rebuild re-executes every epoch from 0 from the
    /// node's own packs. A pack below the resume epoch counts only when it is the whole epoch,
    /// checked against this node's epoch records (a stalled rebuild's stub refuses): it reads
    /// every past pack, the dry run too. A missing pack after the resume epoch passes, as
    /// the next start fetches it from peers. `--for-swap` skips that refusal
    /// for the side-observer swap. Refuses, in both modes, a datadir an unfinished `db load-state`
    /// left, as the node does. Without `--force` it prints what would move and changes nothing.
    ///
    /// The default build's new datadirs store each transaction once: their rows hold its position
    /// in a batch of the consensus packs, so a rebuild is how an existing datadir moves to that
    /// format, and from then on the node needs every pack its rows point into. A start that finds
    /// one missing refuses, naming the epochs, and a rebuild does not get past that (it
    /// re-executes from the same packs): put back each missing past `epoch-N` from a backup taken
    /// after that epoch closed or another node's sealed copy (`db import-epoch`), or start over as
    /// a new node with `consensus-db` moved aside as well (a validator then stays stopped until
    /// the network has closed the last epoch it took part in), or swap in an observer's execution
    /// database (`--for-swap`).
    ResetExecution(DbResetExecutionArgs),
}

impl DbSubcommand {
    /// The line naming what the command acts on, which it prints first: the datadir, made
    /// absolute, or for `validate` given a pack path, which then ignores `--datadir`, that path.
    fn target(&self, datadir: &Path) -> String {
        let absolute = |path: &Path| std::path::absolute(path).unwrap_or_else(|_| path.into());
        match self {
            Self::Validate(DbValidateArgs { path: Some(path), .. }) => {
                format!("pack: {}", absolute(path).display())
            }
            _ => format!("datadir: {}", absolute(datadir).display()),
        }
    }
}

/// Refuse a `datadir` that is not a directory, before the datadir lock: its lockfile cannot be
/// created there, and the lock's error would not say why.
fn require_datadir(datadir: &Path) -> eyre::Result<()> {
    if !datadir.is_dir() {
        bail!("datadir {} does not exist", datadir.display());
    }
    Ok(())
}

/// Move the execution database aside (`db reset-execution`).
#[derive(Debug, Args)]
pub struct DbResetExecutionArgs {
    /// Move the entries. Without it, print what would move and change nothing.
    #[arg(long)]
    pub force: bool,
    /// The side-observer swap: a synced observer's `db` and `static_files` are copied in before
    /// the next start, which then executes only the consensus output past the copy's tip. Skips
    /// the refusal of a datadir whose consensus database lacks the pack of an epoch it cannot
    /// fetch again (one bootstrapped with `db load-state`). Without that copy the next start
    /// rebuilds from genesis, which such a datadir cannot do.
    ///
    /// An observer's database that stores transactions by their position in consensus packs
    /// needs this node to hold the pack of every epoch from the one of its first transaction to
    /// its tip's: the next start refuses otherwise, naming the epochs this node lacks (a node
    /// bootstrapped with `db load-state` holds packs only from the restored epoch on). An observer
    /// bootstrapped with `db load-state` stores no transaction up to its restored epoch, so one
    /// restored from this node's last missing epoch or a later one recovers a node that lost past
    /// packs.
    #[arg(long)]
    pub for_swap: bool,
}

impl DbResetExecutionArgs {
    /// Run the reset on `datadir` (a dry run without `--force`) and print what it did.
    fn execute(&self, datadir: PathBuf) -> eyre::Result<()> {
        let mode = if self.for_swap {
            reset_execution::ResetMode::Swap
        } else {
            reset_execution::ResetMode::Rebuild
        };
        let plan = reset_execution::reset_execution(&datadir, self.force, mode)?;
        self.report(&datadir, &plan, &mut std::io::stdout(), &mut std::io::stderr())
    }

    /// Print what the reset of `datadir` did (or would do) to `out`, and its warnings to `warn`,
    /// as the other `db` commands keep warnings off their reports.
    fn report(
        &self,
        datadir: &Path,
        plan: &reset_execution::ResetPlan,
        out: &mut impl std::io::Write,
        warn: &mut impl std::io::Write,
    ) -> eyre::Result<()> {
        let moves = plan.moves.iter().map(|m| m.display().to_string()).collect::<Vec<_>>();
        if let Some(partial) = &plan.resumes {
            writeln!(out, "finishing the unfinished execution reset in {}", partial.display())?;
        }
        if self.force {
            let next = if self.for_swap {
                "copy the observer's execution database in before the next start"
            } else {
                "the next start rebuilds it from genesis"
            };
            writeln!(
                out,
                "moved the execution database ({}) aside to {}; {next}. To undo, stop the node and \
                 move the entries back into {}",
                moves.join(", "),
                plan.target.display(),
                datadir.display(),
            )?;
        } else {
            writeln!(
                out,
                "dry run: would move {} into {}; pass --force to apply",
                moves.join(", "),
                plan.target.display(),
            )?;
        }
        for (link, to) in &plan.links {
            writeln!(
                warn,
                "warning: {} is a link to {}: the reset moves the link, not what it points to, \
                 and the next start creates a new {} in the datadir, on the datadir's filesystem",
                link.display(),
                to.display(),
                link.display(),
            )?;
        }
        for (epoch, why) in &plan.unchecked {
            writeln!(
                warn,
                "warning: the pack of epoch {epoch} was not checked against this node's epoch \
                 records ({why}); the rebuild re-executes it as it is and stops there if it is not \
                 the whole epoch"
            )?;
        }
        let available = plan
            .available_bytes
            .map_or_else(|| "an unknown amount".to_owned(), |bytes| human_bytes(bytes as f64));
        writeln!(
            out,
            "the moved-aside execution database holds {} until {} is deleted; the new one needs \
             about as much again, and the datadir's filesystem has {available} free",
            human_bytes(plan.moved_bytes as f64),
            plan.target.display(),
        )?;
        if plan.available_bytes.is_some_and(|free| free < plan.moved_bytes) {
            writeln!(
                warn,
                "warning: less is free than the moved-aside database holds: free space before the \
                 next start, or the new database may fill the filesystem"
            )?;
        }
        Ok(())
    }
}

/// Migrate the execution database from MDBX to tn-lmdb (`db migrate-execution`).
#[derive(Debug, Args)]
pub struct DbMigrateExecutionArgs {
    /// The node's `--db.*` flags: the migrated file takes their page size, reservation and growth
    /// step, so pass what the node runs with.
    #[clap(flatten)]
    pub db: DatabaseArgs,
}

impl DbMigrateExecutionArgs {
    /// Run the migration of the reth database under `datadir`, holding the datadir lock, and print
    /// what it did.
    fn execute(&self, datadir: PathBuf) -> eyre::Result<()> {
        // Refuse while a live node holds the datadir, and hold it so a node cannot start while
        // the database moves; released when this returns.
        let _pid_lock = PidLock::acquire(&datadir)?;
        // an unfinished `db reset-execution` may hold `db/` in its staging directory
        refuse_interrupted_reset(&datadir)?;
        // the node refuses this datadir until `db load-state` is rerun, which redoes the restore
        refuse_interrupted_load_state(&datadir)?;
        let db = datadir.reth_db_path();
        match migrate_reth_db(&db, &self.db)? {
            Some(marker) => print!("the reth database at {}: {marker}", db.display()),
            None => println!("nothing to migrate: no MDBX database at {}", db.display()),
        }
        Ok(())
    }
}

/// Print `db stats`'s report for `datadir` to `out`: the static files first, then each table of
/// the reth database, so the static files are reported even when the tables cannot be read (an
/// MDBX database not yet migrated, say).
fn print_stats(datadir: &PathBuf, out: &mut impl std::io::Write) -> eyre::Result<()> {
    if let Some(static_files_table) = static_files_summary_table_for_datadir(datadir)? {
        writeln!(out, "{static_files_table}")?;
    } else {
        writeln!(
            out,
            "(no static files directory found at {})",
            datadir.join("static_files").display()
        )?;
    }
    writeln!(out)?;
    let db_stats = db_table_stats(&datadir.reth_db_path())?;
    let format = DatadirFormat::stored(&datadir.reth_db_path())?;
    writeln!(out, "{}", storage_format_line(format))?;
    writeln!(out, "{}", stats_table(&db_stats))?;
    Ok(())
}

/// The line `db stats` prints for the storage format the datadir's reth database records
/// ([`DatadirFormat::stored`]), in the words of the start's `reth datadir: storage format` log
/// line: where the datadir keeps its transactions decides whether its consensus packs are their
/// only copy.
fn storage_format_line(format: Option<DatadirFormat>) -> String {
    match format {
        Some(DatadirFormat { layout, tx_bodies: TxBodies::Pointers }) => format!(
            "storage format: layout {layout}, transactions by position (tx_bodies=pointers): each \
             is stored as its position in a batch of the consensus packs, which hold its only copy"
        ),
        Some(DatadirFormat { layout, tx_bodies: TxBodies::Inline }) => format!(
            "storage format: layout {layout}, transactions inline (tx_bodies=inline): each is \
             stored in the static files"
        ),
        None => "storage format: no marker, a datadir from before it: layout v1, transactions \
                 inline (tx_bodies=inline), which the node's next start records"
            .to_string(),
    }
}

impl DbCommand {
    /// Execute the database diagnostics command.
    ///
    /// `datadir` is the resolved top-level `--datadir`. Because that flag is global, clap
    /// propagates it to every level, so it can be placed before `db`, between `db` and the
    /// subcommand (reth-style, `telcoin-network db --datadir PATH stats`), or after the
    /// subcommand.
    pub fn execute(&self, datadir: PathBuf) -> eyre::Result<()> {
        // Say what this acts on before anything else, so an omitted or mistyped `--datadir` (the
        // default is the OS data directory) shows at once; on stderr, beside the other warnings,
        // so the reports on stdout stay as they are.
        eprintln!("{}", self.command.target(&datadir));
        if !matches!(self.command, DbSubcommand::Validate(DbValidateArgs { path: Some(_), .. })) {
            require_datadir(&datadir)?;
        }
        match &self.command {
            DbSubcommand::Stats => {
                // Held for the whole report when the reth database cannot be read beside a
                // running node, as the other at-rest tools hold it.
                let _pid_lock = DB_TABLE_STATS_NEEDS_STOPPED_NODE
                    .then(|| PidLock::acquire(&datadir))
                    .transpose()?;
                // what an unfinished `db reset-execution` moved is not the datadir's state
                refuse_interrupted_reset(&datadir)?;
                print_stats(&datadir, &mut std::io::stdout())?;
            }
            DbSubcommand::Check => {
                let _pid_lock =
                    DB_CHECK_NEEDS_STOPPED_NODE.then(|| PidLock::acquire(&datadir)).transpose()?;
                refuse_interrupted_reset(&datadir)?;
                let report = db_check(&datadir.reth_db_path())?;
                println!("{}", check_summary(&report));
                println!();
                println!("{}", check_table(&report));
            }
            DbSubcommand::MigrateExecution(args) => args.execute(datadir)?,
            DbSubcommand::Validate(args) => args.execute(&datadir)?,
            DbSubcommand::Repair(args) => args.execute(datadir)?,
            DbSubcommand::Migrate(args) => args.execute(datadir)?,
            DbSubcommand::ImportEpoch(args) => args.execute(datadir)?,
            DbSubcommand::LoadState(args) => args.execute(datadir)?,
            DbSubcommand::TndbStat => tndb_stat(&datadir)?,
            DbSubcommand::ResetExecution(args) => args.execute(datadir)?,
        }
        Ok(())
    }
}

/// Validate a consensus epoch pack file.
///
/// Read-only: this never mutates the pack. It opens the `data` stream read-only via mmap, so
/// validating the CURRENT/latest epoch — the one a running node holds open for append — is unsafe:
/// the node truncates that file on epoch-close and remaps it on growth, and a concurrent truncate
/// can crash this command with a SIGBUS (node data is never harmed). `validate` does not consult
/// the `telcoin.pid` lock — validate the current/latest epoch only with the node STOPPED. A sealed
/// past epoch is safe to validate live, except briefly during an epoch handoff before the
/// just-sealed pack has its clean-close sentinel.
#[derive(Debug, Args)]
pub struct DbValidateArgs {
    /// Path to a pack `data` stream file, or an `epoch-NN` directory containing one. Without it,
    /// `--epoch N` names `<datadir>/consensus-db/epochs/epoch-<N>` (for an interrupted install,
    /// its last good copy, `epoch-<N>.replaced`), and `--all` every epoch there.
    ///
    /// The `data` stream is self-contained for validation — the sidecar `idx`/`hash`/`bhash`
    /// indexes are not required.
    pub path: Option<PathBuf>,

    /// Epoch number of the pack.
    ///
    /// With a path, required unless it can be derived from an `epoch-NN` directory in the path.
    /// The header `uid` is derived from the epoch, so an incorrect value fails to open the file.
    #[arg(long)]
    pub epoch: Option<Epoch>,

    /// Validate every epoch's pack under `<datadir>/consensus-db/epochs`, in order, from the
    /// lowest present to the newest, and fail if any fails or a past one is missing (one after
    /// the epoch the node resumes from is reported missing without failing: the node's next start
    /// fetches it). It warns on the newest epoch, which a running node writes. For an interrupted
    /// install it validates the last good copy (`epoch-N.replaced`) the node's next start puts
    /// back as the missing `epoch-N`.
    #[arg(long, conflicts_with_all = ["path", "epoch"])]
    pub all: bool,
}

impl DbValidateArgs {
    /// Validate the pack(s) named, under `datadir` when no path is given, and print the reports
    /// to stdout.
    fn execute(&self, datadir: &PathBuf) -> eyre::Result<()> {
        self.run(datadir, &mut std::io::stdout())
    }

    /// [`Self::execute`], printing the reports to `out` (warnings and progress stay on stderr).
    fn run(&self, datadir: &PathBuf, out: &mut impl std::io::Write) -> eyre::Result<()> {
        match (&self.path, self.epoch, self.all) {
            (Some(path), epoch, _) => {
                validate_pack(path, epoch, out)?;
                writeln!(
                    out,
                    "not checked against the epoch records: a pack named by its path is checked \
                     for its integrity only; `telcoin-network db validate --epoch N` also checks a \
                     past epoch's pack in the datadir against the datadir's epoch records"
                )?;
                Ok(())
            }
            (None, _, true) => validate_all(datadir, out),
            (None, Some(epoch), false) => validate_epoch(datadir, epoch, out),
            (None, None, false) => bail!("name the pack: a PATH, `--epoch N` or `--all`"),
        }
    }
}

/// `db validate --all`: validate every epoch's pack under `epochs_dir` in order, from the lowest
/// present (a datadir bootstrapped with `db load-state` starts at its restored epoch) to the
/// newest, and fail naming the epochs that failed. An interrupted install's epoch is reported as
/// one, and its last good copy (`epoch-N.replaced`), which the node's next start puts back as
/// `epoch-N`, is validated in its place. An epoch in that range with no pack is reported missing:
/// it fails at or below the epoch the node resumes from (nothing fetches it again, and the start
/// refuses the resume epoch without its pack), while one after it is fetched by the next start.
fn validate_all(datadir: &PathBuf, out: &mut impl std::io::Write) -> eyre::Result<()> {
    let epochs_dir = &datadir.epochs_db_path();
    if !epochs_dir.is_dir() {
        bail!("no consensus epochs directory at {}", epochs_dir.display());
    }
    let interrupted = interrupted_installs(epochs_dir)?;
    let epochs = ConsensusPack::epoch_dirs(epochs_dir)
        .map_err(|e| eyre!("failed to list epochs under {}: {e}", epochs_dir.display()))?;
    // an interrupted install has no `epoch-N`, so no epoch is in both lists
    let packs: BTreeSet<Epoch> = epochs.iter().chain(&interrupted).copied().collect();
    let (Some(&lowest), Some(&newest)) = (packs.first(), packs.last()) else {
        writeln!(out, "0 epoch pack(s) under {} validated", epochs_dir.display())?;
        return Ok(());
    };
    // with no hint, every epoch below the newest is past
    let resume = ConsensusChain::resume_epoch(epochs_dir).unwrap_or(newest);
    let mut failed = Vec::new();
    let mut fetched = Vec::new();
    for epoch in lowest..=newest {
        if !packs.contains(&epoch) {
            let missing = format!(
                "epoch {epoch}: MISSING — no `epoch-{epoch}` and no interrupted install of it \
                 (`epoch-{epoch}.replaced`)"
            );
            if epoch > resume {
                writeln!(
                    out,
                    "{missing}; it is after the epoch the node resumes from ({resume}), so the \
                     node's next start fetches it from peers."
                )?;
                fetched.push(epoch.to_string());
            } else if epoch == resume {
                writeln!(
                    out,
                    "{missing}, and it is the epoch the node resumes from: its start opens this \
                     epoch's pack to resume it and refuses without it. With the node stopped, \
                     restore a whole restore point or start the node over as a new one; a \
                     validator restored or started over either way stays stopped until the \
                     network has closed the last epoch it took part in."
                )?;
                failed.push(epoch.to_string());
            } else {
                writeln!(out, "{missing}. {}", lost_pack_remedy(format!("epoch-{epoch}")))?;
                failed.push(epoch.to_string());
            }
            continue;
        }
        if !interrupted.contains(&epoch) {
            writeln!(out, "epoch {epoch}:")?;
        }
        if let Err(e) = validate_epoch(datadir, epoch, out) {
            writeln!(out, "epoch {epoch}: FAILED: {e:#}")?;
            failed.push(epoch.to_string());
        }
    }
    let count = newest - lowest + 1;
    if !failed.is_empty() {
        bail!(
            "{} of {count} epoch pack(s) under {} failed or are missing: epoch(s) {} (see the \
             reports above)",
            failed.len(),
            epochs_dir.display(),
            failed.join(", ")
        );
    }
    let fetched = if fetched.is_empty() {
        String::new()
    } else {
        format!("; epoch(s) {} missing, fetched by the next start", fetched.join(", "))
    };
    writeln!(
        out,
        "{} epoch pack(s) under {} validated{fetched}",
        packs.len(),
        epochs_dir.display()
    )?;
    Ok(())
}

/// Validate `epoch`'s pack under `datadir`'s epochs directory as the node's next start reads it,
/// and print the report to `out`: its `epoch-N`, or for an interrupted install (no `epoch-N`, an
/// `epoch-N.replaced`) the last good copy the start puts back, named first. A past epoch's pack
/// that validates is then checked against the datadir's epoch records
/// ([`check_against_records`]). `db validate --epoch N`, and each epoch of `--all`.
fn validate_epoch(
    datadir: &PathBuf,
    epoch: Epoch,
    out: &mut impl std::io::Write,
) -> eyre::Result<()> {
    let epochs_dir = datadir.epochs_db_path();
    let live = epochs_dir.join(format!("epoch-{epoch}"));
    let aside = epochs_dir.join(format!("epoch-{epoch}.replaced"));
    // the test `interrupted_installs` makes: an aside with no `epoch-N` beside it
    if matches!(live.try_exists(), Ok(false)) && aside.is_dir() {
        writeln!(out, "epoch {epoch}: {}", interrupted_install_note(epoch))?;
        writeln!(out, "epoch {epoch} (its last good copy, {}):", aside.display())?;
        validate_pack(&aside, Some(epoch), out)?;
    } else {
        validate_pack(&live, Some(epoch), out)?;
    }
    check_against_records(datadir, &epochs_dir, epoch, out)
}

/// After `epoch`'s pack under `epochs_dir` validated: for a past epoch ([`is_past_epoch`]), check
/// it against the datadir's epoch records ([`ConsensusChain::past_pack_check`], the rule `db
/// import-epoch` judges a pack in place by) and fail when it is not the whole epoch (a prefix of
/// it, a pack holding only its meta, another chain's pack), or say why the records could not judge
/// it. Epoch 0 is judged against the genesis committee in `datadir`.
///
/// `db validate` takes no lock and may run beside a live node, so this reads only what such a node
/// no longer writes: a past epoch's pack was sealed when the next epoch began, and the epoch the
/// node resumes from (or a later one), whose pack ends where the node stopped, is never judged. The
/// records log is read as the node's open recovers it, up to its last whole record, so a record
/// the node has not written yet (or is writing) leaves the epoch unchecked, never failed.
fn check_against_records(
    datadir: &PathBuf,
    epochs_dir: &Path,
    epoch: Epoch,
    out: &mut impl std::io::Write,
) -> eyre::Result<()> {
    let data_file = epochs_dir.join(format!("epoch-{epoch}")).join(DATA_NAME);
    if !is_past_epoch(&data_file, epoch) {
        writeln!(
            out,
            "epoch {epoch}: not checked against the epoch records: it is not a past epoch (the \
             node resumes from it or has yet to reach it), so its pack ends where the node stopped"
        )?;
        return Ok(());
    }
    let genesis = if epoch == 0 {
        match load_genesis_committee(datadir) {
            Ok(committee) => Some(committee),
            Err(e) => {
                writeln!(out, "epoch 0: not checked against the epoch records: {e:#}")?;
                return Ok(());
            }
        }
    } else {
        None
    };
    match ConsensusChain::past_pack_check(epochs_dir, epoch, genesis.as_ref()) {
        PastPackCheck::Complete => writeln!(
            out,
            "epoch {epoch}: checked against the epoch records: it ends with the final output the \
             local record of epoch {epoch} names"
        )?,
        PastPackCheck::Incomplete(why) => {
            writeln!(out, "INVALID: {why}")?;
            bail!("epoch {epoch}'s pack is not the whole epoch (see report above)");
        }
        PastPackCheck::Unchecked(why) => {
            writeln!(out, "epoch {epoch}: not checked against the epoch records: {why}")?
        }
    }
    Ok(())
}

/// Validate the pack at `path` (of `epoch`, else the epoch its `epoch-NN` directory names) and
/// print the report to `out`.
fn validate_pack(
    path: &Path,
    epoch: Option<Epoch>,
    out: &mut impl std::io::Write,
) -> eyre::Result<()> {
    let (data_file, epoch) = resolve_data_file_and_epoch(path, epoch)?;

    // Warn (do not refuse) if this looks like the current/latest epoch a running node may hold
    // open — `db validate` maps it read-only, so a concurrent truncate/grow could SIGBUS us.
    warn_if_current_epoch(&data_file, epoch);

    // A legacy v0 (batches-first) pack is only ever read by its migration to v2, so it is
    // judged by a dry run of that migration (what `db migrate`, `db repair` and the node all
    // run on it), not by the header-first walks below.
    if matches!(pack_unsealed_version(&data_file, epoch), Some((0, _))) {
        return match legacy_migration_dry_run(&data_file, epoch) {
            Ok(outputs) => {
                writeln!(
                    out,
                    "legacy v0 pack: a dry run of its migration to v2 copies {outputs} \
                     output(s) cleanly; `telcoin-network db migrate --force` converts it. Until \
                     then reads of its transactions by position fail: the node converts it only \
                     when it resumes this epoch or reads its consensus data (for a peer, or a \
                     consensus lookup), never for a transaction read."
                )?;
                Ok(())
            }
            Err(why) => {
                writeln!(out, "legacy v0 pack: its migration to v2 refuses: {why}")?;
                bail!("pack {} is INVALID (see report above)", data_file.display());
            }
        };
    }

    // Physical framing first: a torn/corrupt record stream cannot be walked for logical checks,
    // so classify the failure mode (truncatable tail vs data-losing corruption) and report the
    // recommended operator action instead of bailing with a bare read error.
    if let Some(corruption) = classify_physical_corruption(&data_file, epoch)
        .map_err(|e| eyre!("failed to open pack {}: {e}", data_file.display()))?
    {
        // a torn epoch meta's action depends on whether this is a past epoch, so place it
        write!(out, "{}", corruption.report(epoch_is_past(&data_file, epoch)))?;
        // A truncatable tail (torn/unacked) heals on the next append-open, but the intact
        // committed prefix before it must still be logically checked — otherwise `db validate`
        // reports nothing useful for the normal shape of any crashed current epoch. Bound the
        // walk at the last COMPLETE output (the WAL `consistent_end`), NOT at the
        // first bad record offset: a tear inside the in-flight output would
        // otherwise report that output's unwritten batches as false "absent" and
        // flip the verdict INVALID right after "SAFE".
        let mut prefix_invalid = false;
        // "Truncatable" is only what recovery would do: a tear past which an acked output
        // still lies is refused by a node restart and `db repair --force` alike, and a legacy
        // pack's tail is judged by the migration. Say so instead of promising a self-heal.
        if corruption.kind.is_truncatable() {
            if let Some(why) = recovery_refusal(&data_file, epoch) {
                writeln!(
                    out,
                    "NOT TRUNCATABLE: recovery would refuse to truncate this tail: {why}"
                )?;
                bail!("pack {} is corrupt (see report above)", data_file.display());
            }
            print_legacy_tail_note(&data_file, epoch, out)?;
        }
        if corruption.kind.is_truncatable() && corruption.records_ok_before > 0 {
            let bound = wal_consistent_end(&data_file, epoch).unwrap_or(corruption.offset);
            eprintln!("\nValidating the intact prefix before the tear (up to byte {bound})...",);
            match validate_pack_file_bounded(&data_file, epoch, None, Some(bound)) {
                Ok(report) => {
                    prefix_invalid = report.verdict == Verdict::Invalid;
                    write!(out, "{report}")?;
                }
                Err(e) => {
                    // The prefix could not be checked, so it cannot be reported healthy.
                    eprintln!("bounded validation of the intact prefix failed: {e}");
                    prefix_invalid = true;
                }
            }
        }
        // Exit code: a truncatable tail whose intact prefix is Valid is a benign, self-healing
        // shape → success. A data-losing corruption kind (or an INVALID prefix) is a real
        // problem → non-zero exit so scripts/operators notice.
        if !corruption.kind.is_truncatable() || prefix_invalid {
            bail!("pack {} is corrupt (see report above)", data_file.display());
        }
        return require_current_epoch_for_tail(&data_file, epoch, out);
    }

    // Every record frames, but an unclean pack can still end in an incomplete output whose
    // last record happens to end the file: an unacked in-flight write that recovery truncates,
    // not corruption. Report it as such and validate the complete prefix before it.
    if let Some(end) = incomplete_trailing_output(&data_file, epoch)
        .map_err(|e| eyre!("failed to check pack {}: {e}", data_file.display()))?
    {
        if let Some(why) = recovery_refusal(&data_file, epoch) {
            writeln!(
                out,
                "NOT TRUNCATABLE: the pack was not cleanly closed and its last output is \
                 incomplete (bytes past offset {end}), but recovery would refuse to truncate \
                 it: {why}"
            )?;
            bail!("pack {} is corrupt (see report above)", data_file.display());
        }
        writeln!(
            out,
            "TRUNCATABLE: the pack was not cleanly closed and its last output is incomplete \
             (bytes past offset {end}); this unacked in-flight write is truncated by a node \
             restart or `db repair --force`."
        )?;
        print_legacy_tail_note(&data_file, epoch, out)?;
        eprintln!("\nValidating the complete prefix (up to byte {end})...");
        let report = validate_pack_file_bounded(&data_file, epoch, None, Some(end))
            .map_err(|e| eyre!("failed to validate pack {}: {e}", data_file.display()))?;
        write!(out, "{report}")?;
        if report.verdict == Verdict::Invalid {
            bail!("pack {} is INVALID (see report above)", data_file.display());
        }
        return require_current_epoch_for_tail(&data_file, epoch, out);
    }

    let report = validate_pack_file(&data_file, epoch, None)
        .map_err(|e| eyre!("failed to validate pack {}: {e}", data_file.display()))?;

    // Report goes to `out`, stdout (tracing/logs go to stderr/file).
    write!(out, "{report}")?;
    // Non-zero exit on an INVALID verdict so automation can tell a healthy datadir from a
    // corrupt one by exit status.
    if report.verdict == Verdict::Invalid {
        bail!("pack {} is INVALID (see report above)", data_file.display());
    }
    Ok(())
}

/// A truncatable tail heals only where the node opens the epoch for append: the epoch it resumes
/// (or one it has yet to reach). The node only reads a past epoch and never truncates it, so there
/// the tail needs `db repair`: report that and fail. A legacy (pre-v2) pack is exempt: its
/// migration to v2 drops the tail (`db migrate --force`, or the node when it resumes the epoch or
/// reads its consensus data), as [`print_legacy_tail_note`] says.
fn require_current_epoch_for_tail(
    data_file: &Path,
    epoch: Epoch,
    out: &mut impl std::io::Write,
) -> eyre::Result<()> {
    let legacy = pack_unsealed_version(data_file, epoch)
        .is_some_and(|(version, _)| version < SENTINEL_MIN_VERSION);
    if !legacy && is_past_epoch(data_file, epoch) {
        writeln!(
            out,
            "ACTION NEEDED: epoch {epoch} is a past epoch, which the node only reads and never \
             truncates: stop the node and run `telcoin-network db repair --epoch {epoch} --force`."
        )?;
        bail!("pack {} needs `db repair` (see report above)", data_file.display());
    }
    Ok(())
}

/// Whether `epoch` is before the epoch the node resumes from, read from the latest-consensus hint
/// in the epochs directory holding `data_file`'s `epoch-N` directory (what the node itself opens
/// for append). Falls back to the directory listing when there is no hint; `false` when neither
/// can be read.
fn is_past_epoch(data_file: &Path, epoch: Epoch) -> bool {
    epoch_is_past(data_file, epoch).unwrap_or(false)
}

/// [`is_past_epoch`], or `None` when neither the hint nor the directory listing can be read (a
/// bare data file outside an epochs directory).
fn epoch_is_past(data_file: &Path, epoch: Epoch) -> Option<bool> {
    let resume = data_file.parent().and_then(Path::parent).and_then(ConsensusChain::resume_epoch);
    match resume {
        Some(resume) => Some(epoch < resume),
        None => later_epoch_beside(data_file, epoch),
    }
}

/// Whether the epochs directory holding `data_file`'s `epoch-N` directory also holds a later
/// epoch, an interrupted install's included. `None` when the layout cannot be read (e.g. a bare
/// data file outside an epochs dir).
fn later_epoch_beside(data_file: &Path, epoch: Epoch) -> Option<bool> {
    newest_epoch_beside(data_file).map(|newest| newest > epoch)
}

/// The newest epoch in the epochs directory holding `data_file`'s `epoch-N` directory (or an
/// interrupted install's `epoch-N.replaced`). An interrupted install counts as the epoch it
/// holds, which the node's next start puts back as `epoch-N` before it opens anything. `None`
/// when the directory cannot be listed or holds no epoch.
fn newest_epoch_beside(data_file: &Path) -> Option<Epoch> {
    let epochs_dir = data_file.parent()?.parent()?;
    let newest = ConsensusPack::epoch_dirs(epochs_dir).ok()?.last().copied();
    // an unreadable listing of installs leaves the `epoch-N` directories to decide
    let interrupted = ConsensusChain::interrupted_installs(epochs_dir).unwrap_or_default();
    newest.max(interrupted.last().copied())
}

/// For a legacy (pre-v2) pack whose unacked tail is truncatable, say how it goes away: the
/// migration to v2 drops it, run by `db migrate --force`, or by the node only when it resumes the
/// epoch or reads its consensus data (a read of its transactions by position fails instead). (A
/// v2 pack's tail is covered by the printed corruption's recommended action.)
fn print_legacy_tail_note(
    data_file: &Path,
    epoch: Epoch,
    out: &mut impl std::io::Write,
) -> eyre::Result<()> {
    if let Some((version, _)) = pack_unsealed_version(data_file, epoch) {
        if version < SENTINEL_MIN_VERSION {
            writeln!(
                out,
                "note: legacy (v{version}) pack — its migration to v2 drops this unacked tail: \
                 `telcoin-network db migrate --force` converts it. Until then reads of its \
                 transactions by position fail: the node converts it only when it resumes this \
                 epoch or reads its consensus data (for a peer, or a consensus lookup)."
            )?;
        }
    }
    Ok(())
}

/// Resolve the user-supplied `path` to a concrete `data` file and an epoch.
///
/// Accepts:
/// - a bare `data` file (epoch from `--epoch`, else an `epoch-NN` parent directory),
/// - an `epoch-NN` directory (epoch from the directory name, overridable with `--epoch`),
/// - any directory containing a `data` file (epoch from `--epoch`).
fn resolve_data_file_and_epoch(
    path: &Path,
    epoch_opt: Option<Epoch>,
) -> eyre::Result<(PathBuf, Epoch)> {
    let (data_file, dir_for_epoch) = if path.is_dir() {
        let candidate = path.join(DATA_NAME);
        if !candidate.is_file() {
            bail!("directory {} does not contain a `{DATA_NAME}` pack file", path.display());
        }
        (candidate, Some(path.to_path_buf()))
    } else if path.is_file() {
        (path.to_path_buf(), path.parent().map(Path::to_path_buf))
    } else {
        // an `epoch-N` (or its `data`) that an interrupted install left only as `epoch-N.replaced`:
        // only when `epoch-N` itself is missing, the test `interrupted_installs` makes. Beside an
        // `epoch-N` that lost its `data` the aside is stale, no command puts it back, and the
        // node's next start removes it.
        let epoch_dir = if path.file_name().is_some_and(|name| name == DATA_NAME) {
            path.parent()
        } else {
            Some(path)
        };
        if let Some((epoch_dir, epoch)) =
            epoch_dir.and_then(|dir| epoch_from_dir_name(dir).map(|epoch| (dir, epoch)))
        {
            let mut aside = epoch_dir.as_os_str().to_owned();
            aside.push(".replaced");
            let aside = PathBuf::from(aside);
            if aside.is_dir() && matches!(epoch_dir.try_exists(), Ok(false)) {
                bail!(
                    "path does not exist: {}. {}. `telcoin-network db repair --force` (node \
                     stopped) puts it back now; to check the copy first, run `telcoin-network db \
                     validate {}`",
                    path.display(),
                    interrupted_install_note(epoch),
                    aside.display(),
                );
            }
        }
        bail!("path does not exist: {}", path.display());
    };

    let epoch = match epoch_opt {
        Some(epoch) => epoch,
        None => dir_for_epoch.as_deref().and_then(epoch_from_dir_name).ok_or_else(|| {
            eyre!(
                "could not determine epoch from {}; pass --epoch <N> \
                 (or point at an `epoch-NN` directory)",
                path.display()
            )
        })?,
    };

    Ok((data_file, epoch))
}

/// Best-effort warning when `data_file` is a pack a running node may still be WRITING — which
/// `db validate` maps read-only, so a concurrent truncate/grow could SIGBUS this process. Past
/// epochs are safe to validate live ONCE SEALED, but there is no single "current epoch" number:
/// just after an epoch transition the previous epoch is briefly padded-and-unsealed while it
/// finishes closing, and a catching-up node holds an older epoch open while newer epoch dirs
/// already exist. So warn on two signals, whatever the epoch number: (a) it is the highest
/// `epoch-NN` dir (the usual live epoch; an interrupted install counts as its epoch), or (b) the
/// pack carries no clean-close sentinel (`opened_unclean` — a writer is still finishing it). Never
/// refuses — validation is read-only and is valid once the node is stopped.
fn warn_if_current_epoch(data_file: &Path, epoch: Epoch) {
    if let Some(why) = live_epoch_reason(data_file, epoch) {
        eprintln!(
            "WARNING: epoch {epoch} may be written by a running node ({why}). `db validate` maps it \
             read-only; if the node truncates or grows the file concurrently this command can crash \
             (SIGBUS). Validate it only with the node STOPPED. (Node data is not modified either way.)"
        );
    }
}

/// Why [`warn_if_current_epoch`] warns on `epoch`'s pack at `data_file`, or `None` when it does
/// not. The highest epoch counts an interrupted install ([`newest_epoch_beside`]).
fn live_epoch_reason(data_file: &Path, epoch: Epoch) -> Option<&'static str> {
    if newest_epoch_beside(data_file) == Some(epoch) {
        return Some("it is the current/latest epoch a running node holds open for append");
    }
    // `None` if the pack cannot be opened — leave that to the classifier/validator below.
    matches!(pack_unsealed_version(data_file, epoch), Some((_, true))).then_some(
        "it has no clean-close sentinel — a writer may still be finishing it (an epoch just \
         transitioned, or a catching-up node holds it open)",
    )
}

/// Parse an epoch out of an `epoch-NN` directory name, or out of an interrupted install's
/// `epoch-NN.replaced`.
fn epoch_from_dir_name(dir: &Path) -> Option<Epoch> {
    dir.file_name()
        .and_then(|name| name.to_str())
        .map(|name| name.strip_suffix(".replaced").unwrap_or(name))
        .and_then(|name| name.strip_prefix("epoch-"))
        .and_then(|num| num.parse::<Epoch>().ok())
}

/// The interrupted installs under `epochs_dir` ([`ConsensusChain::interrupted_installs`]): an
/// `epoch-N.replaced` with no `epoch-N` beside it.
fn interrupted_installs(epochs_dir: &Path) -> eyre::Result<Vec<Epoch>> {
    ConsensusChain::interrupted_installs(epochs_dir).map_err(|e| {
        eyre!("failed to look for interrupted installs under {}: {e}", epochs_dir.display())
    })
}

/// What an interrupted install of `epoch` is, and what the node's next start does with it, for
/// the at-rest commands' reports.
fn interrupted_install_note(epoch: Epoch) -> String {
    format!(
        "INTERRUPTED INSTALL — `epoch-{epoch}` is missing and `epoch-{epoch}.replaced` holds its \
         last good copy (an install or migration stopped between its two renames); the node's \
         next start puts it back before it opens anything (`recover_incomplete_installs`)"
    )
}

/// Select which epochs `db repair` targets, given all `epoch-{N}` dirs (sorted ascending), the
/// interrupted installs (`epoch-{N}.replaced` with no `epoch-{N}`) and an optional `--epoch`. In
/// all-mode (`requested == None`) the current/latest epoch — the one a running node holds open for
/// append — is skipped and returned as the second element; `--epoch N` targets exactly N (no
/// skip). The caller validates that a requested epoch exists, and leaves an interrupted install out
/// of the targets.
///
/// "Current" here is a best-effort heuristic: the highest epoch with an `epoch-{N}` directory or an
/// interrupted install, which the node's next start (and `--force`) puts back as `epoch-{N}`. So a
/// dry run, which leaves an interrupted install in place, skips the epoch `--force` skips once it
/// has put it back. That is the live epoch except in the brief window during an epoch transition
/// when the next epoch's directory already exists on disk before the node has switched to it — the
/// `LatestConsensus` slot, not the directory listing, is the authoritative current epoch. This skip
/// is only a convenience guard against fat-fingering a repair of the live pack; the real safety
/// requirement is that the node is stopped (a running node holds its pack mmap'd for append
/// regardless of which epoch is "current"). Pass `--epoch N` to target an exact epoch when the
/// heuristic would pick wrong.
fn repair_targets(
    all: &[Epoch],
    interrupted: &[Epoch],
    requested: Option<Epoch>,
) -> (Vec<Epoch>, Option<Epoch>) {
    let current = all.iter().chain(interrupted).copied().max();
    match requested {
        Some(e) => (vec![e], None),
        None => (all.iter().copied().filter(|e| Some(*e) != current).collect(), current),
    }
}

/// What recovers an epoch-records DB (`epochs.pack`, `epoch_certs.pack` and their indexes) that
/// will not open, for `db repair`'s report. Nothing fetches its records into an existing datadir
/// again, and a node past epoch 0 refuses to start without them, so the recovery is the disk or a
/// backup of those files. They hold no vote or proposal of the validator's (those are in
/// `consensus-db/tndb`), so putting back only them needs no wait; a whole `consensus-db` does.
fn records_db_recovery() -> &'static str {
    "If the error names a read or I/O failure (the disk, permissions, free space, the open-file \
     limit), fix that and run this again: the open cut nothing. Otherwise records or certificates \
     it had acknowledged are damaged, and nothing fetches them again into this datadir (removing \
     the files does not help: a node past epoch 0 refuses to start without its epoch records). \
     With the node stopped, move `epochs.pack`, `epoch_certs.pack`, `epochs.idx`, `epochs.hash` \
     and `epoch_certs.hash` out of `consensus-db/epochs/` (never delete them) and copy in those \
     five from a backup of `consensus-db/` taken with the node stopped; the node then fetches the \
     certified records after the backup's from peers, checking each against the one before it. \
     They hold none of a validator's votes or proposals, so it needs no wait; a validator whose \
     whole `consensus-db/` is restored instead stays stopped until the network has closed the \
     epoch it was last in. Without a backup, start the node over as a new one (a validator then \
     stays stopped until the network has closed the last epoch it took part in)"
}

/// Repair consensus epoch pack files at rest.
///
/// Truncates a torn `data`-file tail and rebuilds missing/corrupt sidecar indexes from the data log
/// (the source of truth), then re-seals the pack. Damage that truncation cannot fix — a
/// torn/corrupt epoch-meta, or mid-log data corruption — is reported with its recovery (a backup,
/// or starting the node over), never touched.
///
/// The node MUST be stopped: with `--force` this opens packs for append and rewrites them, which
/// would corrupt a running node's memory mapping. It refuses to run while the datadir PID lock
/// (`telcoin.pid`) is held by a live node, and it takes that lock for its own run so a node cannot
/// start mid-repair. It is a dry run by default (read-only classification, no writes) and requires
/// `--force` to apply. In repair-all mode the current/latest epoch (the one a running node holds
/// open for append) is skipped; repair it explicitly with `--epoch N` once the node is confirmed
/// stopped.
///
/// An `--epoch` that names neither an `epoch-N` nor an interrupted install is refused before
/// anything changes. An interrupted install (`epoch-N.replaced` with no `epoch-N`) is reported,
/// whatever epoch `--epoch` names. When there is one, `--force` first runs the node's own
/// start-time step on the epochs directory (`ConsensusChain::recover_incomplete_installs`), which
/// puts each one back (and removes an aside left beside its `epoch-N`), so the restored epoch is
/// then checked like any other, and counted once. Repair-all mode counts an interrupted install as
/// the epoch it puts back when it picks the latest epoch to skip, so the dry run skips the same
/// epochs `--force` does: a restored latest epoch is skipped like any latest epoch. The dry run
/// does not open an interrupted install's copy: it names each one `--force` checks once it has put
/// it back, and `telcoin-network db validate --epoch N` checks that copy now.
#[derive(Debug, Args)]
pub struct DbRepairArgs {
    /// Repair only this epoch. Without it, every epoch except the current/latest is repaired.
    #[arg(long)]
    pub epoch: Option<Epoch>,

    /// Apply repairs. Without this the command is a dry run: it reports what it would repair but
    /// writes nothing. Stop the node before passing `--force`.
    #[arg(long)]
    pub force: bool,
}

impl DbRepairArgs {
    /// Assess (and, with `--force`, repair) the consensus epoch packs under the datadir.
    fn execute(&self, datadir: PathBuf) -> eyre::Result<()> {
        self.run(datadir, &mut std::io::stdout())
    }

    /// [`Self::execute`], printing the report to `out` (the banners stay on stderr).
    fn run(&self, datadir: PathBuf, out: &mut impl std::io::Write) -> eyre::Result<()> {
        let epochs_dir = datadir.epochs_db_path();
        if !epochs_dir.is_dir() {
            bail!("no consensus epochs directory at {}", epochs_dir.display());
        }

        // Loud safety banner in both modes (stderr; the report goes to stdout).
        eprintln!(
            "WARNING: `db repair` rewrites consensus pack files. The node MUST be stopped first — \
             repairing files a running node holds mapped will corrupt them."
        );
        if !self.force {
            eprintln!("(dry run: reporting only; re-run with `--force` to apply)");
        }

        // Refuse to touch pack files a live node holds mapped. Take the datadir PID lock (writing
        // our own PID) so a node cannot start mid-repair either; both are released when
        // this returns. A stale lock from a previous crash is reclaimed. Do this before any
        // read, in both dry-run and apply modes, so operators get a clear error rather than
        // a confusing partial report.
        let _pid_lock = PidLock::acquire(&datadir)?;

        // An interrupted install hides its epoch from the listing below. With `--force`, put each
        // back as the node's next start would, so the restored epoch is checked with the others.
        // An `--epoch` that names neither is refused first, so a mistyped one changes nothing.
        let list_epochs = || {
            ConsensusPack::epoch_dirs(&epochs_dir)
                .map_err(|e| eyre!("failed to list epochs under {}: {e}", epochs_dir.display()))
        };
        let interrupted = interrupted_installs(&epochs_dir)?;
        if let Some(e) = self.epoch {
            if !list_epochs()?.contains(&e) && !interrupted.contains(&e) {
                bail!("epoch {e} not found under {}", epochs_dir.display());
            }
        }
        let (restored, interrupted) = if self.force && !interrupted.is_empty() {
            ConsensusChain::recover_incomplete_installs(&epochs_dir);
            let left = interrupted_installs(&epochs_dir)?;
            (interrupted.into_iter().filter(|e| !left.contains(e)).collect(), left)
        } else {
            (Vec::new(), interrupted)
        };
        let all = list_epochs()?;
        // `interrupted` is what is still to put back (after `--force`'s restore, only what it
        // failed to restore, and `all` holds what it restored), so both modes pick the same latest.
        let (mut targets, skipped_current) = repair_targets(&all, &interrupted, self.epoch);
        // the dry run's interrupted installs that `--force` checks once it has put them back (the
        // one `--epoch` names, or every one but the skipped latest): the dry run does not open
        // their copies
        let checked_once_restored: Vec<Epoch> = interrupted
            .iter()
            .copied()
            .filter(|&e| self.epoch.map_or(Some(e) != skipped_current, |named| named == e))
            .collect();
        targets.retain(|e| !interrupted.contains(e));
        if let Some(cur) = skipped_current {
            writeln!(
                out,
                "epoch {cur}: SKIPPED (current/latest epoch) — repair explicitly with \
                 `--epoch {cur}` once the node is confirmed stopped"
            )?;
        }

        // Both `ConsensusPack::repair_epoch` and `EpochRecordDb::persist` are async; drive them on
        // a dedicated runtime (mirrors the restore path).
        let runtime =
            tokio::runtime::Builder::new_multi_thread().enable_io().enable_time().build()?;
        runtime.block_on(async {
            // Counts both applied repairs (`--force` → `Repaired`) and dry-run findings
            // (`WouldRepair`); the two variants are mutually exclusive per invocation, and the
            // summary verb below reflects which one actually ran.
            let mut actionable = 0usize;
            let mut unrepairable = 0usize;
            let mut errored = 0usize;
            // The dry run found the epoch-records DB to heal: summed apart, as it is no epoch.
            let mut records_db_to_heal = false;
            for epoch in &restored {
                actionable += 1;
                writeln!(
                    out,
                    "epoch {epoch}: RESTORED — `epoch-{epoch}` was missing (an interrupted \
                     install); put back from `epoch-{epoch}.replaced`, as the node's start does"
                )?;
            }
            for epoch in &interrupted {
                let note = interrupted_install_note(*epoch);
                if self.force {
                    errored += 1;
                    writeln!(
                        out,
                        "epoch {epoch}: ERROR — {note}, but putting it back failed: with the node \
                         stopped, rename `epoch-{epoch}.replaced` to `epoch-{epoch}`"
                    )?;
                } else if checked_once_restored.contains(epoch) {
                    actionable += 1;
                    writeln!(
                        out,
                        "epoch {epoch}: would restore, then check — {note}; `--force` puts it \
                         back, then repairs or migrates its copy as it does any epoch's pack (this \
                         dry run does not open the copy: `telcoin-network db validate --epoch \
                         {epoch}` checks it now)"
                    )?;
                } else {
                    actionable += 1;
                    writeln!(
                        out,
                        "epoch {epoch}: would restore — {note}; `--force` puts it back now"
                    )?;
                }
            }
            for epoch in &targets {
                match ConsensusPack::repair_epoch(&epochs_dir, *epoch, self.force).await {
                    Ok(EpochRepair::Healthy) => writeln!(out, "epoch {epoch}: OK")?,
                    Ok(EpochRepair::Repaired(what)) => {
                        // an epoch put back above is counted once
                        if !restored.contains(epoch) {
                            actionable += 1;
                        }
                        writeln!(out, "epoch {epoch}: REPAIRED — {what}")?;
                    }
                    Ok(EpochRepair::WouldRepair(what)) => {
                        actionable += 1;
                        writeln!(out, "epoch {epoch}: would repair — {what}")?;
                    }
                    Ok(EpochRepair::Unrepairable(why)) => {
                        unrepairable += 1;
                        writeln!(out, "epoch {epoch}: UNREPAIRABLE — {why}")?;
                    }
                    Err(e) => {
                        errored += 1;
                        writeln!(out, "epoch {epoch}: ERROR — {e}")?;
                    }
                }
            }

            // The shared epoch-records DB (`epochs.pack`/`epoch_certs.pack`) auto-heals on open;
            // only touch it under --force.
            if self.force {
                match EpochRecordDb::open(epochs_dir.as_path()) {
                    Ok(db) => {
                        db.persist()
                            .await
                            .map_err(|e| eyre!("failed to persist epoch-records DB: {e}"))?;
                        db.close().await;
                        writeln!(
                            out,
                            "epoch-records DB: opened and healed (torn tails truncated; \
                             digest/position indexes rebuilt from the data logs if a prior crash \
                             left them inconsistent)"
                        )?;
                    }
                    Err(e) => {
                        errored += 1;
                        writeln!(
                            out,
                            "epoch-records DB: could not open to heal ({e}). {}",
                            records_db_recovery()
                        )?;
                    }
                }
            } else {
                // Predict, read-only, what the `--force` open would do, so a records DB that would
                // refuse to open (and so block node startup) is reported now, not only on apply.
                match EpochRecordDb::assess(epochs_dir.as_path()) {
                    Ok(None) => writeln!(out, "epoch-records DB: OK")?,
                    Ok(Some(what)) => {
                        records_db_to_heal = true;
                        writeln!(out, "epoch-records DB: would heal with `--force` — {what}")?;
                    }
                    Err(e) => {
                        errored += 1;
                        writeln!(
                            out,
                            "epoch-records DB: would fail to open ({e}), and the node's start \
                             fails the same way. {}",
                            records_db_recovery()
                        )?;
                    }
                }
            }

            let verb = if self.force { "repaired" } else { "to repair (dry run)" };
            let records_db =
                if records_db_to_heal { ", and the epoch-records DB to heal" } else { "" };
            writeln!(
                out,
                "\nsummary: {actionable} epoch(s) {verb}{records_db}, {unrepairable} unrepairable \
                 (see each epoch's reason), {errored} error(s)."
            )?;
            // Non-zero exit when anything could not be made healthy, so automation can distinguish
            // a clean datadir from one needing attention (a dry run that only found
            // `WouldRepair` items is still success — nothing is wrong yet that this
            // tool refused to handle).
            if unrepairable > 0 || errored > 0 {
                bail!(
                    "{unrepairable} epoch(s) unrepairable, {errored} error(s) (see report above)"
                );
            }
            Ok::<(), eyre::Report>(())
        })?;
        Ok(())
    }
}

/// Migrate legacy (pre-v2) consensus epoch pack files up to the current v2 format.
///
/// v2 is the only writable pack format: it carries the clean-close sentinel that lets recovery tell
/// a truncatable unacked tail from at-rest corruption of committed data. A pre-v2 pack (v0
/// batches-first or v1 header-first, from before this format existed) never carried a sentinel, so
/// leaving it in place makes recovery/repair guess at "sealed" and risks truncating committed data.
/// Migration rewrites the data log into a fresh v2 log (reordering a v0 batches-first log
/// header-first), rebuilds the indexes, and installs it atomically. A node reopening its current
/// epoch after an upgrade migrates it automatically; this command lets an operator upgrade every
/// epoch at once (it may become mandatory in a future release).
///
/// The node MUST be stopped: with `--force` this rewrites pack files, which would corrupt a running
/// node's memory mapping. It refuses to run while the datadir PID lock (`telcoin.pid`) is held by a
/// live node (and takes that lock for its own run), and is a dry run by default, requiring
/// `--force` to apply. A legacy pack whose data log is damaged below the acked frontier is reported
/// with its recovery (a backup, or starting the node over), never truncated. An interrupted install
/// (`epoch-N.replaced` with no `epoch-N`) is reported and not migrated: `db repair --force`, or the
/// node's next start, puts it back.
#[derive(Debug, Args)]
pub struct DbMigrateArgs {
    /// Migrate only this epoch. Without it, every legacy epoch is migrated.
    #[arg(long)]
    pub epoch: Option<Epoch>,

    /// Apply migrations. Without this the command is a dry run: it reports what it would migrate
    /// but writes nothing. Stop the node before passing `--force`.
    #[arg(long)]
    pub force: bool,
}

impl DbMigrateArgs {
    /// Assess (and, with `--force`, apply) the v1/v0→v2 migration of consensus epoch packs under
    /// the datadir.
    fn execute(&self, datadir: PathBuf) -> eyre::Result<()> {
        let epochs_dir = datadir.epochs_db_path();
        if !epochs_dir.is_dir() {
            bail!("no consensus epochs directory at {}", epochs_dir.display());
        }

        // Loud safety banner in both modes (stderr; the report goes to stdout).
        eprintln!(
            "WARNING: `db migrate` rewrites consensus pack files. The node MUST be stopped first — \
             rewriting files a running node holds mapped will corrupt them."
        );
        if !self.force {
            eprintln!("(dry run: reporting only; re-run with `--force` to apply)");
        }

        // Refuse to run while a live node holds the datadir PID lock, and take it for our own run
        // so a node cannot start mid-migration; released when this returns. A stale lock is
        // reclaimed.
        let _pid_lock = PidLock::acquire(&datadir)?;

        // An interrupted install hides its epoch from the listing below: report it instead.
        let interrupted = interrupted_installs(&epochs_dir)?;
        let all = ConsensusPack::epoch_dirs(&epochs_dir)
            .map_err(|e| eyre!("failed to list epochs under {}: {e}", epochs_dir.display()))?;
        if let Some(e) = self.epoch {
            if !all.contains(&e) && !interrupted.contains(&e) {
                bail!("epoch {e} not found under {}", epochs_dir.display());
            }
        }
        let targets: Vec<Epoch> = match self.epoch {
            Some(e) if interrupted.contains(&e) => Vec::new(),
            Some(e) => vec![e],
            None => all,
        };
        for epoch in &interrupted {
            println!(
                "epoch {epoch}: NOT MIGRATED — {}; `telcoin-network db repair --force` puts it back \
                 now, then migrate it",
                interrupted_install_note(*epoch)
            );
        }

        let runtime =
            tokio::runtime::Builder::new_multi_thread().enable_io().enable_time().build()?;
        runtime.block_on(async {
            // `actionable` counts applied migrations (`--force` → `Migrated`) or dry-run findings
            // (`WouldMigrate`); the two are mutually exclusive per invocation.
            let mut actionable = 0usize;
            let mut already = 0usize;
            let mut corrupt = 0usize;
            for epoch in &targets {
                match ConsensusPack::migrate_epoch(&epochs_dir, *epoch, self.force).await {
                    Ok(EpochMigrate::AlreadyCurrent) => {
                        already += 1;
                        println!("epoch {epoch}: already v2");
                    }
                    Ok(EpochMigrate::Migrated(what)) => {
                        actionable += 1;
                        println!("epoch {epoch}: MIGRATED — {what}");
                    }
                    Ok(EpochMigrate::WouldMigrate(what)) => {
                        actionable += 1;
                        println!("epoch {epoch}: would migrate — {what}");
                    }
                    Ok(EpochMigrate::Corrupt(why)) => {
                        corrupt += 1;
                        println!("epoch {epoch}: CORRUPT — {why}");
                    }
                    Err(e) => {
                        corrupt += 1;
                        println!("epoch {epoch}: ERROR — {e}");
                    }
                }
            }

            let verb = if self.force { "migrated" } else { "to migrate (dry run)" };
            println!(
                "\nsummary: {actionable} epoch(s) {verb}, {already} already v2, {corrupt} corrupt \
                 or failed (see each epoch's reason), {} interrupted install(s).",
                interrupted.len()
            );
            // Non-zero exit when any pack could not be migrated, so scripts/operators notice.
            if corrupt > 0 {
                bail!("{corrupt} epoch(s) could not be migrated (see report above)");
            }
            Ok::<(), eyre::Report>(())
        })?;
        Ok(())
    }
}

/// Re-import one past epoch's consensus pack from a copy (`db import-epoch`), through
/// [`ConsensusChain::import_epoch_at_rest`].
#[derive(Debug, Args)]
pub struct DbImportEpochArgs {
    /// The past epoch whose pack to put back.
    #[arg(long)]
    pub epoch: Epoch,

    /// The copy: an `epoch-N` directory (this node's backup, or another node's sealed one), or
    /// its `data` file, outside `<datadir>/consensus-db/epochs`. A v1 or v2 pack is read as it
    /// is; a legacy v0 (batches-first) one is refused until `db migrate --force` converts it in a
    /// scratch datadir (the refusal gives the steps).
    #[arg(long, value_name = "PATH")]
    pub from: PathBuf,

    /// Install the verified copy. Without it, verify the copy only and change nothing.
    #[arg(long)]
    pub force: bool,

    /// The node's `--db.growth-step`, when it runs with one (`4GB`, `512MB`, a number of bytes).
    /// The import keeps free what the node keeps free for a peer's import: one growth step of
    /// the execution database plus a margin. Unset, the step is the backend's default, as the
    /// node's is.
    #[arg(long = "db.growth-step", value_name = "SIZE", value_parser = tn_reth::parse_db_growth_step)]
    pub growth_step: Option<u64>,
}

impl DbImportEpochArgs {
    /// The free-space floor the import keeps: the node's own for a peer's import, from its
    /// execution database's growth step (`--db.growth-step`, else the backend's default).
    fn min_free(&self) -> u64 {
        tn_storage::consensus_pack::import_min_free(
            self.growth_step.unwrap_or_else(tn_reth::default_execution_db_growth_step),
        )
    }

    /// Verify (and with `--force` install) the copy into the datadir, and print what it did.
    fn execute(&self, datadir: PathBuf) -> eyre::Result<()> {
        self.run(datadir, &mut std::io::stdout())
    }

    /// [`Self::execute`], printing the report to `out`.
    fn run(&self, datadir: PathBuf, out: &mut impl std::io::Write) -> eyre::Result<()> {
        let epochs_dir = datadir.epochs_db_path();
        if !epochs_dir.is_dir() {
            bail!("no consensus epochs directory at {}", epochs_dir.display());
        }
        if !self.force {
            eprintln!("(dry run: verifying the copy only; re-run with `--force` to install it)");
        }
        // The install replaces files a running node reads: refuse while a node holds the datadir,
        // and hold it so a node cannot start mid-import; released when this returns.
        let _pid_lock = PidLock::acquire(&datadir)?;
        // Epoch 0's pack chains to the stand-in the node opens epoch 0 with, built from the
        // genesis committee; no other epoch reads it.
        let genesis = (self.epoch == 0).then(|| load_genesis_committee(&datadir)).transpose()?;
        let runtime =
            tokio::runtime::Builder::new_multi_thread().enable_io().enable_time().build()?;
        let import = runtime
            .block_on(ConsensusChain::import_epoch_at_rest(
                &epochs_dir,
                self.epoch,
                &self.from,
                self.force,
                STREAM_IMPORT_TIMEOUT,
                self.min_free(),
                genesis.as_ref(),
            ))
            .map_err(|e| eyre!("epoch {}: {e}", self.epoch))?;
        if import.installed {
            writeln!(
                out,
                "epoch {}: installed the copy from {} ({} bytes of data log, verified against the \
                 certified record of epoch {}) in place of {}",
                import.epoch,
                self.from.display(),
                import.bytes,
                import.epoch,
                import.replaces,
            )?;
        } else {
            writeln!(
                out,
                "dry run: epoch {}: the copy at {} ({} bytes of data log) verifies against the \
                 certified record of epoch {}; it would replace {}; pass --force to install it",
                import.epoch,
                self.from.display(),
                import.bytes,
                import.epoch,
                import.replaces,
            )?;
        }
        Ok(())
    }
}

/// Restore an EVM state-export pack into a new reth database under the datadir.
#[derive(Debug, Args)]
pub struct DbLoadStateArgs {
    /// Path to an exec-state pack directory (contains a `state_data` file), e.g. an `epoch-NN`
    /// export produced by `--enable-state-export`.
    ///
    /// The pack's final block must be one that closed an epoch — a restored node seeds its first
    /// epoch entry from a single state read at that block, so restore validates this and refuses
    /// the pack otherwise. Bundles written by `--enable-state-export` always satisfy it: an export
    /// is triggered at epoch close, on the epoch's final block.
    pub pack: PathBuf,

    /// Named chain whose genesis to initialize (bundled). If omitted, genesis is loaded from the
    /// datadir config. Genesis is the trust root and must match the chain the pack came from.
    #[arg(long)]
    pub chain: Option<NamedChain>,

    /// Let a faucet build load state for the loaded chain. Test networks only.
    ///
    /// The same opt-in as `node --allow-faucet-on-chain`: a faucet build refuses every chain but
    /// adiri without it, and refuses mainnet (chain id 731) and the embedded mainnet genesis
    /// with or without it.
    #[arg(
        long,
        env = "TN_ALLOW_FAUCET_ON_CHAIN",
        value_parser = OptInValueParser::default(),
        hide_short_help = true
    )]
    pub allow_faucet_on_chain: bool,

    /// Check the bundle and stop, writing nothing to the datadir: the checks a restore runs before
    /// its first write (the bundle's parts and closed epoch, that the datadir holds no pack of
    /// that epoch and no unfinished `db load-state` the restore would refuse, its whole
    /// certificate chain against the genesis committee, and its state against the last epoch
    /// record), then what the restore checks only as it writes: the state data read whole
    /// (every record's checksum, its footer and counts), its header window (contiguous, linked
    /// to the record's final state, covering the `BLOCKHASH` lookback), and the restore's
    /// import of the consensus pack (`consensus_data`) against the last epoch records. It
    /// exits 0 if all pass. It reads the whole bundle, so it takes time on a large one; only
    /// the restore recomputes the state root from the accounts and checks that the bundle's
    /// block closed its epoch. The consensus pack is imported into a directory under the temp
    /// directory (`$TMPDIR` when set, else the system's: `/tmp` on Linux; an empty `TMPDIR` or
    /// one inside the datadir is refused), which needs the pack's size plus the node's import
    /// floor (one default growth step of the execution database plus a margin) free there,
    /// since a running node may share that filesystem: it refuses to start without that room,
    /// and the import stops before free space drops below the floor. The directory, printed to
    /// stderr, is removed on every normal exit; a killed run leaves
    /// `$TMPDIR/tn-load-state-verify-*` to remove by hand. On many Linux hosts `/tmp` is a
    /// RAM-backed tmpfs or a small root partition: set `TMPDIR` to a directory on a disk with
    /// room.
    ///
    /// With `--chain` the chain's bundled committee is held in memory (one already in the datadir
    /// is used, as a restore would), never written. It takes no datadir lock, so it can vet a
    /// bundle beside a running node, and warns when one holds the datadir: the restore itself
    /// still needs the node stopped and a datadir whose execution database holds no blocks past
    /// genesis, which this does not check.
    #[arg(long)]
    pub verify_only: bool,
}

impl DbLoadStateArgs {
    /// Resolve the genesis chain spec, then restore the pack into a fresh reth DB under `datadir`.
    fn execute(&self, datadir: PathBuf) -> eyre::Result<()> {
        self.execute_with(datadir, tn_reth::FAUCET_ENABLED)
    }

    /// [`Self::execute`] with the faucet guard's input explicit, so a test can exercise the
    /// guard's refusal in a build that does not carry the faucet.
    fn execute_with(&self, datadir: PathBuf, faucet_enabled: bool) -> eyre::Result<()> {
        // This writes chain data into the datadir: refuse to run while a live node holds the
        // datadir PID lock, and take it for our own run so a node cannot start mid-import;
        // released when this returns. Every config load below needs the datadir to exist, and so
        // does the lockfile: say so directly rather than through the lockfile's open error.
        require_datadir(&datadir)?;
        // A verify-only run writes nothing, so it needs no lock and can vet a bundle beside a node;
        // it says when a node is there, since the restore itself cannot run beside one.
        let _pid_lock = (!self.verify_only).then(|| PidLock::acquire(&datadir)).transpose()?;
        if self.verify_only {
            if let Some(warning) = verify_only_lock_warning(&datadir) {
                eprintln!("{warning}");
            }
        }

        // An unfinished `db reset-execution` holds part of the execution database in its staging
        // directory: a restore beside it would leave the datadir holding two, and the reset's rerun
        // would then refuse to finish. Refused before anything is read or written, as the node
        // does.
        refuse_interrupted_reset(&datadir)?;

        // A restore never migrates the reth database. `SnapshotRestorer::open` refuses a datadir
        // holding chain data only once the database is open, and on a build whose open first moves
        // an MDBX database onto tn-lmdb that open would already have migrated it: such a datadir is
        // refused here, before anything opens it.
        refuse_pending_migration(&datadir.reth_db_path()).map_err(|e| {
            e.wrap_err(
                "`db load-state` restores into a fresh datadir and never migrates its reth \
                 database",
            )
        })?;

        // Genesis chain spec: bundled via `--chain`, else from the datadir config (mirrors the node
        // command). Genesis is the trust root, so it must match the chain the pack came from.
        let tn_config = self.chain.map_or_else(
            || Config::load(&datadir, SHORT_VERSION),
            |chain| chain.load_config(&datadir, SHORT_VERSION),
        )?;

        // A faucet-compiled binary must not prepare mainnet chain data either: same guard as
        // the node command, refused before any datadir mutation.
        validate_faucet_build(faucet_enabled, tn_config.genesis(), self.allow_faucet_on_chain)?;

        // Reject a non-resumable bundle BEFORE `restore_pack` mutates the datadir, so a refusal
        // leaves the target untouched.
        let bundle_consensus = self.pack.join("consensus_data");
        let bundle_records = self.pack.join("epoch_records");
        let bundle_certs = self.pack.join("epoch_certs");
        let records =
            reject_non_resumable_bundle(&bundle_consensus, &bundle_records, &bundle_certs)?;

        // The datadir's own refusals, before anything is written (the committee included): an
        // unfinished `db load-state` the rerun cannot clear, and a pack of the bundle's epoch
        // already in `consensus-db`, which the restore would meet only after the state
        // import. `--verify-only` makes them too, so it predicts the restore.
        let bundle_epoch =
            records.last().ok_or_else(|| eyre!("bundle epoch_records contains no records"))?.epoch;
        refuse_restore_datadir(&datadir, bundle_epoch).map_err(|e| {
            if self.verify_only {
                e.wrap_err("the restore will refuse this datadir")
            } else {
                e
            }
        })?;

        // The genesis committee is the trust root for record verification; load it exactly as the
        // node does. With `--chain` the bundled committee yaml is written first, only now that the
        // checks above have passed. This is loaded here, not inside the import closure, because the
        // pre-import chain walk below needs it — and a datadir missing its committee should fail
        // before the import, not after it.
        let genesis_committee = match self.chain {
            // the committee `write_committee` would write, held in memory instead; only when
            // nothing is at its path: `write_committee` keeps one that is there and fails on a
            // dangling link, which `load_genesis_committee` fails on as well
            Some(chain)
                if self.verify_only
                    && matches!(
                        datadir.committee_path().symlink_metadata(),
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound
                    ) =>
            {
                chain.bundled_committee()?
            }
            Some(chain) if !self.verify_only => {
                chain.write_committee(&datadir)?;
                load_genesis_committee(&datadir)?
            }
            _ => load_genesis_committee(&datadir)?,
        };

        // Verify the WHOLE certificate chain before any chain data is created. This is the
        // expensive check in trust terms and the cheap one in wall-clock: one super-quorum BLS
        // verification per epoch record, no database and no writes, against a multi-GB
        // `restore_pack` below. A bundle with a forged certificate, a broken parent link, or a
        // committee that does not anchor to the local genesis is refused in well under a second
        // with no chain data written, instead of after an import that can run for hours has already
        // committed. (The `--chain` committee write above puts the genesis committee yaml into the
        // datadir; that is config, not chain data, and it is what this check reads.)
        let certs = read_bundle_certs(&bundle_certs)?;
        let last_epoch_record =
            verify_record_chain_in_memory(&genesis_committee.bls_keys(), &records, &certs)?;

        // Bind the exec-state pack to the now certificate-verified tip record, still before any
        // datadir mutation (the reth DB is created inside `restore_pack`). A mismatch — e.g.
        // `state_data` and `epoch_records` copied from different exports — is refused while the
        // target is still untouched, instead of after a multi-GB import has already committed.
        check_state_pack_matches_record(&self.pack, last_epoch_record)?;
        if self.verify_only {
            let staging = staging_root(&datadir, &std::env::temp_dir())?;
            // The restore reads the state data and checks the header window only once it writes,
            // and imports the consensus pack only after the state, which can take hours: check
            // them now, as the restore will, outside the datadir.
            let state = verify_bundle_state(&self.pack)?;
            verify_bundle_consensus(&staging, &bundle_consensus, &records)?;
            println!(
                "verified: the bundle at {} for epoch {} (block {}): its certificate chain \
                 verifies against the genesis committee, its state data reads whole ({} accounts, \
                 {} storage slots) and its header window links to the epoch record's final state, \
                 and its consensus pack imports up to the epoch's certified final output; the \
                 restore itself recomputes the state root and checks that the block closed the \
                 epoch; nothing was written to the datadir",
                self.pack.display(),
                last_epoch_record.epoch,
                last_epoch_record.final_state.number,
                state.account_count,
                state.storage_slots,
            );
            return Ok(());
        }

        // `RethConfig::new` is the only public constructor; `RethCommand` has no `Default`, so
        // parse an empty arg list for its defaults (rpc/txpool are irrelevant to a one-shot
        // restore).
        let reth_config = RethConfig::new(
            RethCommand::parse_from(["telcoin-network"]),
            None,
            &datadir,
            false,
            Arc::new(tn_config.chain_spec()),
        );

        // Everything below creates chain data under the datadir (the reth db + its static files,
        // then the consensus db). `db load-state` targets a FRESH node — `SnapshotRestorer::open`
        // refuses a datadir that already holds reth chain data, and `refuse_restore_datadir` one
        // that holds the bundle epoch's pack — so any chain-data dir this import creates is
        // ours to remove if it fails. Snapshot which already exist first, so a failure removes only
        // what we created, never a real node's pre-existing data, and never the operator's
        // keys/config/genesis (which live in sibling subdirectories).
        //
        // A run stopped part-way (killed, out of memory) left its marker and the chain data it
        // created: remove them first, so this run starts on the datadir that one started on.
        if load_state_marker::clear_interrupted_load_state(&datadir, &chain_data_dirs(&datadir))? {
            println!(
                "removed the chain data of an unfinished `db load-state` from {}; restoring again",
                datadir.display()
            );
        }
        let preexisting: HashSet<PathBuf> =
            chain_data_dirs(&datadir).into_iter().filter(|dir| dir.exists()).collect();
        let created: Vec<PathBuf> = chain_data_dirs(&datadir)
            .into_iter()
            .filter(|dir| !preexisting.contains(dir))
            .collect();

        let outcome = (|| -> eyre::Result<(BlockNumHash, B256)> {
            // From the marker's write until its removal below, a node refuses this datadir. In a
            // datadir holding no chain data it goes in before the execution database is created,
            // so a stop at any later point leaves it. Where chain data was there before, it goes in
            // only once the restore has found the execution database at genesis, before it writes
            // any: a marker before the freshness refusal would make the node refuse a datadir this
            // run never wrote into, and the rerun would name that data to move aside.
            let marker_first = preexisting.is_empty();
            let (block, root) = restore_pack(
                &reth_config,
                datadir.reth_db_path(),
                &self.pack,
                marker_first,
                || load_state_marker::write(&datadir, &created),
            )?;

            // Rebuild the consensus + epoch-records packs from the bundle's data-only files. A
            // plain copy would not work: these files have no index sidecars and the
            // packs do not rebuild indexes on open, so we reconstruct fully-indexed,
            // queryable packs at their datadir homes under `consensus-db/epochs/`,
            // verifying each epoch record against its certificate as we go. The bundle
            // was classified complete-and-resumable above, and its record chain was already
            // verified in memory; re-verifying here is what keeps the guarantee attached to the
            // code that persists the records, at a cost that is noise next to the import.
            restore_consensus_and_records(
                &datadir.epochs_db_path(),
                &genesis_committee,
                &bundle_consensus,
                &bundle_records,
                &bundle_certs,
            )?;
            Ok((block, root))
        })();

        let (block, root) = match outcome {
            Ok(ok) => ok,
            Err(e) => {
                // Surgically remove only the chain-data dirs this import created; the operator's
                // keys, node info, and genesis config are left intact so a failed import never
                // costs them irreplaceable material.
                if clean_created_chain_data(&datadir, &preexisting) {
                    return Err(e.wrap_err(format!(
                        "state import failed; removed the chain data it created under {} (node \
                         keys and config left intact) — fix the export bundle and re-run `db \
                         load-state`",
                        datadir.display()
                    )));
                }
                return Err(e.wrap_err(format!(
                    "state import failed; removed what it could of the chain data it created under \
                     {} (node keys and config left intact), but the datadir still holds an \
                     unfinished restore, which a node refuses: re-run `db load-state`, which \
                     removes the rest or names what to remove by hand",
                    datadir.display()
                )));
            }
        };
        load_state_marker::remove(&datadir).map_err(|e| {
            e.wrap_err(format!(
                "the restore into {} is complete, but its marker {} could not be removed, and a \
                 node refuses the datadir while it is there: remove it by hand",
                datadir.display(),
                load_state_marker::marker_path(&datadir).display(),
            ))
        })?;

        println!(
            "restored execution state at block {} (state root {root:#x}) into {}",
            block.number,
            datadir.reth_db_path().display()
        );
        Ok(())
    }
}

/// Load the genesis committee from `datadir`, the trust root `db load-state` verifies a bundle's
/// epoch records against, as the node loads it.
fn load_genesis_committee(datadir: &PathBuf) -> eyre::Result<Committee> {
    Config::load_from_path::<Committee>(datadir.committee_path(), ConfigFmt::YAML).map_err(|e| {
        eyre!(
            "failed to load genesis committee from {} (needed to verify epoch records): {e}",
            datadir.committee_path().display()
        )
    })
}

/// The chain-data directories a state import creates under `datadir`: the reth db, its static
/// files, and the consensus db (which holds `epochs/`). These — and only these — are removed when
/// an import fails. The operator's irreplaceable material (`node-keys/`, `node-info.yaml`,
/// `genesis/`) lives in sibling paths and is deliberately excluded, so a failed import never
/// destroys keys the way a blanket `rm -rf <datadir>` would. Mirrors `TelcoinDirs::reth_db_path` /
/// `consensus_db_path` (plus reth's sibling `static_files` dir, which has no accessor).
fn chain_data_dirs(datadir: &Path) -> [PathBuf; 3] {
    [datadir.join("db"), datadir.join("static_files"), datadir.join("consensus-db")]
}

/// The refusals of `datadir` a restore of the bundle's epoch `epoch` makes before its first write,
/// changing nothing. First those of the rerun of an unfinished `db load-state`
/// ([`load_state_marker::check_interrupted_load_state`]), which the restore clears first. Then a
/// datadir whose `consensus-db/epochs` already holds the pack of `epoch`, or an interrupted install
/// of it (`epoch-N.replaced`): the restore rebuilds that pack and never replaces one, so it would
/// fail on it only after the state import, which can run for hours. Only that epoch is refused: a
/// datadir a node started on once holds an `epoch-0` pack, which the restore leaves. Nor is a pack
/// an unfinished `db load-state` left in a `consensus-db` it created (its marker lists it): the
/// rerun removes it before it restores.
fn refuse_restore_datadir(datadir: &Path, epoch: Epoch) -> eyre::Result<()> {
    let dirs = chain_data_dirs(datadir);
    let [_, _, consensus_db] = &dirs;
    if load_state_marker::check_interrupted_load_state(datadir, &dirs)?
        .is_some_and(|cleared| cleared.contains(&consensus_db))
    {
        return Ok(());
    }
    let epochs = consensus_db.join("epochs");
    for (name, what) in [
        (format!("epoch-{epoch}"), "the consensus pack"),
        (format!("epoch-{epoch}.replaced"), "an interrupted install of the consensus pack"),
    ] {
        let path = epochs.join(name);
        match fs::symlink_metadata(&path) {
            Ok(_) => bail!(
                "`db load-state` restores into a fresh datadir, but {} is there: the datadir \
                 already holds {what} of the bundle's epoch {epoch}, which the restore rebuilds \
                 and does not replace. Move {} aside first (a validator restored that way stays \
                 stopped until the network has closed the last epoch it took part in)",
                path.display(),
                consensus_db.display(),
            ),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => bail!("failed to check for {}: {e}", path.display()),
        }
    }
    Ok(())
}

/// Best-effort removal of the chain data a failed import created — every [`chain_data_dirs`]
/// entry not already present in `preexisting` — then, when the import wrote them, the
/// restored-state floor marker (`import_chain_scaffold` writes it before any chain data commits,
/// so a failed import can leave it orphaned; a stale floor would poison a later normal sync of
/// this datadir by refusing pinned reads it can actually serve) and the restore's own marker
/// (`load_state_marker`). Skipping pre-existing dirs is a safety guard: even if `db load-state`
/// were pointed at a populated datadir, this never deletes data the import did not create.
///
/// The import writes its own marker before the floor marker, so without its own marker a floor
/// marker here is not its own (a restored node's, which the freshness check refused) and stays.
/// With a pre-existing chain-data dir the import may have written into, both markers stay: the
/// datadir holds part of a restore, which a node refuses and a rerun names. The markers go last:
/// removing them before the dirs could leave restored chain data without them if this cleanup
/// itself dies midway. Removal errors are logged, not fatal (the import is already failing).
/// Returns whether the datadir is back as it was.
fn clean_created_chain_data(datadir: &Path, preexisting: &HashSet<PathBuf>) -> bool {
    let mut back = true;
    for dir in chain_data_dirs(datadir) {
        if preexisting.contains(&dir) {
            continue;
        }
        match fs::remove_dir_all(&dir) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                eprintln!("warning: could not remove {} during import cleanup: {e}", dir.display());
                back = false;
            }
        }
    }
    match load_state_marker::present(datadir) {
        Ok(true) => {}
        Ok(false) => return back,
        Err(e) => {
            eprintln!("warning: {e:#}");
            return false;
        }
    }
    if !back || !preexisting.is_empty() {
        return false;
    }
    let floor = tn_reth::RethEnv::restored_state_floor_marker(datadir);
    if let Err(e) = fs::remove_file(&floor)
        .or_else(|e| (e.kind() == std::io::ErrorKind::NotFound).then_some(()).ok_or(e))
    {
        eprintln!("warning: could not remove {} during import cleanup: {e}", floor.display());
        return false;
    }
    if let Err(e) = load_state_marker::remove(datadir) {
        eprintln!("warning: could not remove the restore's marker during import cleanup: {e:#}");
        return false;
    }
    true
}

/// Reject an export bundle that cannot produce a resumable node, returning `Err` before any datadir
/// mutation so a refusal leaves the target untouched.
///
/// A resumable node needs both the consensus side of the bundle (`consensus_data` + `epoch_records`
/// + `epoch_certs`, present together) AND a closed epoch `>= 1`:
///
/// - A state-only pack (none of the three present) carries no consensus, so a node loaded from it
///   would have execution state past genesis with no consensus output that produced it and halt.
/// - A partial bundle (some but not all three present) is a version/corruption mismatch.
/// - An epoch-0 bundle cannot have its consensus pack rebuilt — that needs a pre-epoch-0 genesis
///   descriptor the data-only bundle does not carry — so it too would not resume.
///
/// The epoch check is a lightweight structural read of the records (no index sidecar needed) and
/// says nothing about their cryptography; the returned records are handed to
/// [`verify_record_chain_in_memory`], which verifies the chain — still before any datadir mutation.
/// `restore_consensus_and_records` re-reads and re-verifies them while persisting.
fn reject_non_resumable_bundle(
    bundle_consensus: &Path,
    bundle_records: &Path,
    bundle_certs: &Path,
) -> eyre::Result<Vec<EpochRecord>> {
    match (bundle_consensus.exists(), bundle_records.exists(), bundle_certs.exists()) {
        (true, true, true) => {
            let records = EpochRecordDb::read_records_from_pack(bundle_records).map_err(|e| {
                eyre!("failed to read epoch records from {}: {e}", bundle_records.display())
            })?;
            let last_epoch = records
                .last()
                .ok_or_else(|| eyre!("bundle epoch_records contains no records"))?
                .epoch;
            if last_epoch == 0 {
                bail!(
                    "epoch-0 bundle cannot produce a resumable node (rebuilding the epoch-0 \
                     consensus pack requires a pre-epoch-0 genesis descriptor the bundle does not \
                     carry); bootstrap from a later epoch's complete bundle instead"
                );
            }
            Ok(records)
        }
        (false, false, false) => bail!(
            "state-only pack cannot produce a resumable node; re-export a complete bundle with \
             consensus_data, epoch_records, and epoch_certs"
        ),
        _ => bail!(
            "incomplete export bundle: expected consensus_data, epoch_records, and epoch_certs \
             together (re-export with the current version)"
        ),
    }
}

/// Read an export bundle's bare `epoch_certs` pack and index it by the record digest each
/// certificate covers (`cert.epoch_hash == record.digest()`), which is how records and certificates
/// are paired everywhere below.
fn read_bundle_certs(bundle_certs: &Path) -> eyre::Result<HashMap<EpochDigest, EpochCertificate>> {
    let certs = EpochRecordDb::read_certs_from_pack(bundle_certs).map_err(|e| {
        eyre!("failed to read epoch certificates from {}: {e}", bundle_certs.display())
    })?;
    Ok(certs.into_iter().map(|cert| (cert.epoch_hash, cert)).collect())
}

/// Reject a bundle whose records are not a contiguous run starting at epoch 0.
///
/// `save_record` appends in order from epoch 0, so a gap cannot be rebuilt at all. Checking it up
/// front turns a mid-loop `EpochOutOfOrder` into a message that names the offending position.
fn reject_non_contiguous_records(records: &[EpochRecord]) -> eyre::Result<()> {
    records.iter().enumerate().try_for_each(|(position, record)| {
        let slot = Epoch::try_from(position).map_err(|_| {
            eyre!("bundle holds more epoch records than an epoch number can address")
        })?;
        (record.epoch == slot).then_some(()).ok_or_else(|| {
            eyre!(
                "bundle epoch records are not contiguous from epoch 0 (position {position} is \
                 epoch {})",
                record.epoch
            )
        })
    })
}

/// Verify the bundle's entire epoch-record chain against the local genesis committee, in memory,
/// returning the verified tip record.
///
/// This is the pre-import trust gate. It opens no database and writes nothing, so it can run before
/// any chain data exists: a bundle carrying a forged certificate, a broken parent link, a committee
/// that does not anchor to the local genesis, or a missing certificate is refused before
/// [`chain_data_dirs`] hold anything, rather than after `restore_pack` has committed a multi-GB
/// import. The work is one super-quorum BLS verification per epoch record.
///
/// [`EpochRecordDb::validate_downloaded_record`] cannot be used here: it anchors epoch `k` to
/// record `k - 1` *as already stored in a database*, which is exactly the interleaving of verifying
/// and saving that forces verification to wait for the import. So the walk carries the previous
/// record as the accumulator instead and calls the shared [`validate_record_against_anchor`]
/// predicate — the same four checks the database path applies, so the two cannot drift apart.
///
/// Each record is anchored at its *position* in the bundle rather than its self-declared
/// `record.epoch`, so a record for the wrong slot cannot satisfy the walk.
fn verify_record_chain_in_memory<'records>(
    genesis_keys: &BTreeSet<BlsPublicKey>,
    records: &'records [EpochRecord],
    cert_by_hash: &HashMap<EpochDigest, EpochCertificate>,
) -> eyre::Result<&'records EpochRecord> {
    reject_non_contiguous_records(records)?;

    records
        .iter()
        .enumerate()
        .try_fold(None::<&'records EpochRecord>, |previous, (position, record)| {
            let slot = Epoch::try_from(position).map_err(|_| {
                eyre!("bundle holds more epoch records than an epoch number can address")
            })?;
            // Epoch 0 anchors to the local genesis committee with the null parent digest (mirroring
            // the dummy record the node seeds); every later epoch anchors to the record the walk
            // just verified.
            let (parent_hash, committee): (EpochDigest, BTreeSet<BlsPublicKey>) = previous
                .map_or_else(
                    || (EpochDigest::default(), genesis_keys.clone()),
                    |prev| (prev.digest(), prev.next_committee.iter().copied().collect()),
                );
            let cert = cert_by_hash.get(&record.digest()).ok_or_else(|| {
                eyre!(
                    "epoch {} record has no certificate in the bundle; a complete bundle must \
                     carry a cert for every epoch through N — re-export with the current version",
                    record.epoch
                )
            })?;

            // every record this walk anchors on has passed this check itself
            match validate_record_against_anchor(slot, record, cert, parent_hash, &committee, true)
            {
                EpochRecordValidation::Valid => Ok(Some(record)),
                EpochRecordValidation::Invalid {
                    epoch_matches,
                    parents_match,
                    committee_valid,
                    cert_valid,
                    ..
                } => Err(eyre!(
                    "epoch {slot} record failed certificate verification (slot: {epoch_matches}, \
                     parent link: {parents_match}, committee anchored to local genesis: \
                     {committee_valid}, super-quorum certificate: {cert_valid}); the bundle's \
                     record chain does not verify against this node's genesis committee — check \
                     that --chain matches the network the bundle came from, then re-export"
                )),
                // Unreachable: the anchor is supplied by this walk, never looked up.
                EpochRecordValidation::NoAnchor { .. } => Err(eyre!(
                    "epoch {slot} record could not be anchored while verifying the bundle's \
                     record chain"
                )),
            }
        })?
        .ok_or_else(|| eyre!("bundle epoch_records contains no records"))
}

/// Bind the exec-state pack to the certificate-verified tip record's `final_state`, returning `Err`
/// on any mismatch. Opening the pack reads only its meta + headers (cheap), so this runs as a
/// pre-flight check before any datadir mutation: a mismatch means the pack's `state_data` and
/// `epoch_records` came from different exports, and refusing here leaves the target untouched.
///
/// `record` has already been verified against its certificate by
/// [`verify_record_chain_in_memory`], so pinning the exec pack to it here makes the super-quorum
/// certificate over the record transitively cover the exec pack's identity. That coverage reaches
/// the pack's ancestor headers too, not just its tip: `SnapshotRestorer::import_chain_scaffold`
/// walks the parent-hash links across the whole window, and a header hash commits to every field
/// of its header, so the certified tip hash pins each ancestor in turn.
fn check_state_pack_matches_record(pack: &Path, record: &EpochRecord) -> eyre::Result<()> {
    let reader = ExecStatePackReader::open(pack)
        .map_err(|e| eyre!("failed to open state pack {}: {e}", pack.display()))?;
    let state_final = BlockNumHash::new(reader.meta().block_number, reader.meta().block_hash);
    if state_final != record.final_state {
        bail!(
            "state pack final state {}:{:#x} does not match certified epoch-{} record final_state \
             {}:{:#x}; the pack's state_data and epoch_records appear to come from different \
             exports — re-export a single complete bundle",
            state_final.number,
            state_final.hash,
            record.epoch,
            record.final_state.number,
            record.final_state.hash,
        );
    }
    Ok(())
}

/// `db load-state --verify-only`'s check of the bundle's state data at `pack`, which the restore
/// makes only once it writes: the header window it scaffolds (`check_scaffold_window`, on the
/// window [`restore_pack`] builds), then every record read with its CRC, the footer and its counts,
/// and the snapshot header against the meta (`ExecStatePackReader::verify`). The state root is
/// recomputed by the restore alone.
fn verify_bundle_state(pack: &Path) -> eyre::Result<VerifyReport> {
    let checked = (|| {
        let reader =
            ExecStatePackReader::open(pack).map_err(|e| eyre!("failed to open it: {e}"))?;
        let final_state = BlockNumHash::new(reader.meta().block_number, reader.meta().block_hash);
        check_scaffold_window(&scaffold_window(reader.headers()), final_state)?;
        ExecStatePackReader::verify(pack).map_err(|e| eyre!("failed to read it whole: {e}"))
    })();
    checked.map_err(|e| {
        e.wrap_err(format!("the bundle's state data in {} does not restore", pack.display()))
    })
}

/// Build a fresh reth DB from `reth_config` and restore the exec-state pack at `pack` into it,
/// returning the snapshot block and its recomputed state root. `write_marker` runs before the
/// database is opened (created) when `marker_first`, else once `SnapshotRestorer::open` has found
/// the database free of chain data, before the restore writes anything into it.
///
/// Runs inside a one-shot tokio runtime because `SnapshotRestorer::open` (reth provider setup)
/// requires a runtime context; the restore steps themselves are synchronous.
fn restore_pack(
    reth_config: &RethConfig,
    db_path: PathBuf,
    pack: &Path,
    marker_first: bool,
    write_marker: impl FnOnce() -> eyre::Result<()>,
) -> eyre::Result<(BlockNumHash, B256)> {
    // The reth provider setup (`RethEnv::new` inside `SnapshotRestorer::open`) captures the current
    // tokio handle, so establish a runtime context. The restore steps are otherwise synchronous;
    // any tasks the provider spawns run on the multi-thread runtime's workers.
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_io().enable_time().build()?;
    let _guard = runtime.enter();

    let write_marker = if marker_first {
        write_marker()?;
        None
    } else {
        Some(write_marker)
    };
    let db = RethEnv::new_database(reth_config, db_path)?;
    let task_manager = TaskManager::new("db-load-state");

    let mut reader = ExecStatePackReader::open(pack)
        .map_err(|e| eyre!("failed to open state pack {}: {e}", pack.display()))?;
    let final_state = BlockNumHash::new(reader.meta().block_number, reader.meta().block_hash);
    let window = scaffold_window(reader.headers());

    // `open` refuses a datadir that already holds chain data, so this only lands in a fresh one.
    let restorer = SnapshotRestorer::open(reth_config, db, &task_manager)?;
    if let Some(write_marker) = write_marker {
        write_marker()?;
    }
    restorer.import_chain_scaffold(&window, final_state)?;
    let root = restorer.import_state(&mut reader)?;
    // Reject a bundle the node could not resume from BEFORE declaring the import complete. The
    // restored node seeds its first epoch entry from ONE pinned read at the snapshot's final block,
    // so that block must be the one that closed an epoch and its `WorkerConfigs` rows must all read
    // back as fees. Fail here with a clear, block- and worker-naming message instead of letting
    // that surface as a cryptic runtime crash at the node's first epoch entry.
    restorer
        .entry_readiness_precondition(final_state)
        .map_err(|e| eyre!("{e}; bootstrap from a later epoch's bundle instead"))?;
    restorer.finish(final_state)?;
    Ok((final_state, root))
}

/// Per-record read timeout for the consensus stream import. The source is a local file so reads are
/// fast; this is a generous ceiling that fails cleanly on a truncated/corrupt pack instead of
/// hanging.
const STREAM_IMPORT_TIMEOUT: Duration = Duration::from_secs(60);

/// Rebuild fully-indexed, verified consensus + epoch-records packs under `epochs_dir` from an
/// export bundle's data-only files.
///
/// The bundle's `epoch_records` / `epoch_certs` / `consensus_data` are bare pack `data` streams
/// with no index sidecars, and the packs do not rebuild indexes on open, so we reconstruct them:
/// every epoch record is verified against its certificate (anchored to `genesis_committee`, then
/// chained forward) and re-saved with its cert — rebuilding `epochs.pack` + its indexes — and the
/// closed epoch's consensus pack is stream-imported (rebuilding `epoch-{N}/` + its idx/hash/bhash).
///
/// A complete bundle carries a certificate for every record through the tip epoch N (the exporter
/// waits for N's cert before writing the bundle), so every epoch — including the epoch-0 genesis
/// anchor — is fully verified against its cert. Epoch 0 is additionally checked for committee
/// compatibility with the seeded genesis committee, binding the bundle to the local chain.
fn restore_consensus_and_records(
    epochs_dir: &Path,
    genesis_committee: &Committee,
    bundle_consensus: &Path,
    bundle_records: &Path,
    bundle_certs: &Path,
) -> eyre::Result<()> {
    fs::create_dir_all(epochs_dir)?;

    // Read the records straight from the bare bundle pack (no index needed). They drive the
    // records-DB rebuild, the per-record verification, and the consensus stream import (previous
    // epoch + final consensus number).
    let records = EpochRecordDb::read_records_from_pack(bundle_records).map_err(|e| {
        eyre!("failed to read epoch records from {}: {e}", bundle_records.display())
    })?;
    // Certificates are matched to records by digest (`cert.epoch_hash == record.digest()`). A
    // complete bundle carries one for every record through the tip epoch N, including the epoch-0
    // genesis anchor.
    let cert_by_hash = read_bundle_certs(bundle_certs)?;
    reject_non_contiguous_records(&records)?;
    let n = records.last().ok_or_else(|| eyre!("bundle epoch_records contains no records"))?.epoch;

    // Both `save_record` and `stream_import` are async; the exec-state restore already built and
    // dropped its own runtime, so drive the rebuild to completion on a fresh one here.
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_io().enable_time().build()?;
    runtime.block_on(async {
        // 1. Rebuild the indexed epoch-records DB, verifying each record against its certificate as
        //    we go.
        let db = EpochRecordDb::open(epochs_dir)
            .map_err(|e| eyre!("failed to open epoch records db: {e}"))?;
        verify_and_save_epoch_records(&db, genesis_committee.bls_keys(), &records, &cert_by_hash)
            .await?;
        db.persist().await.map_err(|e| eyre!("failed to persist epoch records: {e}"))?;
        db.close().await;

        // 2. Rebuild the closed epoch's consensus pack. Epoch 0 would need a pre-epoch-0 genesis
        //    descriptor that a data-only bundle doesn't carry, so the pack cannot be rebuilt and a
        //    node loaded from it would not resume; every later epoch uses the previous record as
        //    its genesis link. The caller rejects epoch-0 bundles up front (before mutating the
        //    datadir); bail here too so there is no silent-success path if this is reached
        //    directly.
        if n == 0 {
            bail!(
                "epoch-0 bundle cannot produce a resumable node (rebuilding the epoch-0 consensus \
                 pack requires a pre-epoch-0 genesis descriptor not present in the bundle); \
                 bootstrap from a later epoch's complete bundle instead"
            );
        }
        let final_record = &records[n as usize];
        // Landing directly at `epochs_dir` (not a temp) is safe here: this is an offline, single
        // writer restore into a datadir that holds no pack of this epoch (refused up front), so the
        // online rename/install-lock dance is unneeded.
        import_bundle_consensus(
            epochs_dir,
            bundle_consensus,
            &records[(n - 1) as usize],
            final_record,
            0,
        )
        .await?;

        // Point the consensus "latest" slot hint at this epoch's final consensus so a node started
        // on this datadir resumes syncing from here instead of from genesis.
        ConsensusChain::write_latest_consensus_hint(
            epochs_dir,
            n,
            final_record.final_consensus.number,
        )
        .map_err(|e| eyre!("failed to write consensus slot hint: {e}"))?;
        Ok(())
    })?;

    println!(
        "restored and verified epoch records 0..={n} and consensus pack for epoch {n} into {}; \
         a node started here will resume syncing from epoch {n}",
        epochs_dir.display()
    );
    Ok(())
}

/// Import the bundle's `consensus_data` at `bundle_consensus` as the pack of the bundle's last
/// epoch N (`final_record.epoch`) under `epochs_dir`, verified as it streams against `previous`
/// (the record of epoch N - 1) up to `final_record`'s certified final output, and confirm that the
/// pack's tip reads back as that output. A failed import or check removes the `epoch-N` directory
/// when this call created it, and leaves one that was there before (the restore refuses such a
/// datadir up front: `refuse_restore_datadir`). The import stops before free space under
/// `epochs_dir` drops below `min_free`. The restore and `--verify-only` both run this, so the check
/// a verify-only run makes is the restore's own.
async fn import_bundle_consensus(
    epochs_dir: &Path,
    bundle_consensus: &Path,
    previous: &EpochRecord,
    final_record: &EpochRecord,
    min_free: u64,
) -> eyre::Result<()> {
    let n = final_record.epoch;
    let epoch_dir = epochs_dir.join(format!("epoch-{n}"));
    // a directory that was there (or that cannot be checked) is not this call's to remove
    let absent_before = matches!(
        fs::symlink_metadata(&epoch_dir),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound
    );
    let remove_own = || {
        if absent_before {
            let _ = fs::remove_dir_all(&epoch_dir);
        }
    };
    let file = tokio::fs::File::open(bundle_consensus)
        .await
        .map_err(|e| eyre!("failed to open consensus data {}: {e}", bundle_consensus.display()))?;
    // The caller picks the floor: `0` for the offline restore, whose datadir no node is using (a
    // real shortage surfaces as the write error), and the node's import floor for `--verify-only`,
    // which may run beside a node whose stores share the staging root's filesystem.
    let pack = ConsensusPack::stream_import_with_floor(
        epochs_dir,
        file,
        n,
        previous,
        final_record.final_consensus,
        STREAM_IMPORT_TIMEOUT,
        min_free,
    )
    .await
    .map_err(|e| {
        remove_own();
        eyre!("consensus stream import for epoch {n} failed: {e}")
    })?;
    pack.persist().await.map_err(|e| eyre!("failed to persist consensus pack: {e}"))?;
    // The chain was verified as it streamed; confirm the rebuilt tip is exactly the epoch's
    // final consensus header before declaring success.
    let tip = pack.latest_consensus_header().await;
    pack.close().await;
    // Read-back failure and tip mismatch are different diagnoses and get different messages: a
    // mismatch means the bundle rebuilt into the wrong chain, whereas an `Err` means the pack
    // could not be read at all. Both remove the epoch dir, as the import error path above does,
    // only when this call created it.
    let tip = tip.map_err(|e| {
        remove_own();
        eyre!("failed to read back the rebuilt consensus pack tip for epoch {n}: {e}")
    })?;
    let tip_ok = matches!(
        &tip,
        Some(header)
            if header.number == final_record.final_consensus.number
                && header.digest() == final_record.final_consensus.hash
    );
    if !tip_ok {
        remove_own();
        bail!("rebuilt consensus pack tip does not match epoch {n} final consensus: {tip:?}");
    }
    Ok(())
}

/// `db load-state --verify-only`'s note that a process holds the datadir lock (a running node):
/// the check goes on beside it, but the restore itself refuses while it runs. `None` when nobody
/// holds the lock; a lock that cannot be probed is said so, and the check goes on.
fn verify_only_lock_warning(datadir: &impl TelcoinDirs) -> Option<String> {
    match PidLock::holder(datadir) {
        Ok(None) => None,
        Ok(Some(pid)) => {
            let who = if pid.is_empty() { String::new() } else { format!(" (pid {pid})") };
            Some(format!(
                "warning: a running telcoin process{who} holds this data directory ({}); the \
                 bundle is checked beside it, but the restore itself needs that process stopped \
                 and a datadir whose execution database holds no blocks past genesis",
                datadir.node_pid_path().display()
            ))
        }
        Err(e) => {
            Some(format!("warning: could not tell whether a node holds this data directory: {e:#}"))
        }
    }
}

/// `db load-state --verify-only`'s check of the bundle's consensus pack: the restore's own import
/// ([`import_bundle_consensus`]) of `bundle_consensus` against the last two of the verified
/// `records`, run in a new staging directory under `staging_root` (the temp directory, `$TMPDIR`
/// when set, outside the datadir), which is removed on every normal exit; a killed run leaves
/// `$TMPDIR/tn-load-state-verify-*`, which is why its path is printed. A running node may share
/// that filesystem, so the check keeps the node's own import floor there
/// ([`verify_only_import_floor`]): it refuses to start without room for the pack plus the floor,
/// and the import stops before free space drops below the floor. A failure names where it staged
/// and that `TMPDIR` moves it.
fn verify_bundle_consensus(
    staging_root: &Path,
    bundle_consensus: &Path,
    records: &[EpochRecord],
) -> eyre::Result<()> {
    let [.., previous, final_record] = records else {
        bail!("the bundle's consensus pack needs the records of its epoch and the one before it");
    };
    let floor = verify_only_import_floor();
    let pack_len = fs::metadata(bundle_consensus)
        .map_err(|e| eyre!("failed to read {}: {e}", bundle_consensus.display()))?
        .len();
    let free = tn_storage::disk::available_bytes(staging_root).map_err(|e| {
        eyre!(
            "cannot read the free space under the staging root {} (set TMPDIR to stage the \
             bundle's consensus pack elsewhere): {e}",
            staging_root.display()
        )
    })?;
    staging_has_room(staging_root, free, pack_len, floor)?;
    let staging = tempfile::Builder::new()
        .prefix("tn-load-state-verify-")
        .tempdir_in(staging_root)
        .map_err(|e| {
            eyre!(
                "cannot create a staging directory under {} to check the bundle's consensus \
                 pack (set TMPDIR to stage it elsewhere): {e}",
                staging_root.display()
            )
        })?;
    // no signal handler removes it, so say where it is
    eprintln!(
        "checking the consensus pack in {} (removed when this run ends; a killed run leaves it to \
         remove by hand)",
        staging.path().display()
    );
    // The runtime is dropped, and with it every blocking task the import ran, before the staging
    // directory is removed.
    let checked = tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()
        .map_err(eyre::Report::from)
        .and_then(|runtime| {
            runtime.block_on(import_bundle_consensus(
                staging.path(),
                bundle_consensus,
                previous,
                final_record,
                floor,
            ))
        });
    let staged = staging.path().to_path_buf();
    if let Err(e) = staging.close() {
        eprintln!(
            "warning: could not remove the staging directory {} of the consensus pack check: {e}",
            staged.display()
        );
    }
    // A shortage of space in the staging directory fails the import as a bad pack would, so the
    // error says where it staged.
    checked.map_err(|e| {
        e.wrap_err(format!(
            "the bundle's consensus pack {} does not restore (imported in a staging directory \
             under {}, which needs the pack's size plus the node's import floor of {floor} bytes \
             free; set TMPDIR to stage it elsewhere)",
            bundle_consensus.display(),
            staging_root.display()
        ))
    })
}

/// The staging root `--verify-only` imports the bundle's consensus pack under: `temp` (the temp
/// directory, `$TMPDIR` when set) made absolute. Refused when empty (it would stage in the current
/// directory) or inside `datadir`, which the check must not write to (a relative `TMPDIR` resolves
/// against the current directory, which may be there).
fn staging_root(datadir: &Path, temp: &Path) -> eyre::Result<PathBuf> {
    if temp.as_os_str().is_empty() {
        bail!("TMPDIR is empty: set it to a directory outside the datadir");
    }
    let root = std::path::absolute(temp)
        .map_err(|e| eyre!("cannot resolve the staging root {}: {e}", temp.display()))?;
    let resolved = root.canonicalize().map_err(|e| {
        eyre!(
            "cannot resolve the staging root {} (set TMPDIR to a directory outside the datadir): \
             {e}",
            root.display()
        )
    })?;
    let datadir_resolved = datadir
        .canonicalize()
        .map_err(|e| eyre!("cannot resolve the datadir {}: {e}", datadir.display()))?;
    if resolved.starts_with(&datadir_resolved) {
        bail!(
            "the staging root {} is inside the datadir {}: set TMPDIR to a directory outside it",
            root.display(),
            datadir.display()
        );
    }
    Ok(root)
}

/// The free-space floor `--verify-only` keeps under its staging root: the node's own for a peer's
/// import, from its execution database's default growth step (`db import-epoch` computes it the
/// same way when `--db.growth-step` is unset).
fn verify_only_import_floor() -> u64 {
    tn_storage::consensus_pack::import_min_free(tn_reth::default_execution_db_growth_step())
}

/// Refuse to stage the bundle's consensus pack (`pack_len` bytes) under `staging_root` unless its
/// `free` bytes hold the pack plus the node's import `floor`: a running node may share that
/// filesystem, and a write or growth step of its own stores that fails stops it.
fn staging_has_room(staging_root: &Path, free: u64, pack_len: u64, floor: u64) -> eyre::Result<()> {
    if free < pack_len.saturating_add(floor) {
        bail!(
            "the staging root {} has {free} bytes free; checking this bundle needs its consensus \
             pack's {pack_len} bytes plus the node's import floor of {floor} bytes, since a running \
             node may share this filesystem: set TMPDIR to a directory with room",
            staging_root.display()
        );
    }
    Ok(())
}

/// Verify each bundle record against its certificate and save it into `db`, rebuilding the indexed
/// epoch-records DB from the trusted genesis committee forward.
///
/// A dummy epoch-0 record carrying `genesis_keys` is seeded first (mirroring the node's genesis
/// bootstrap): it is the trusted anchor for verifying epoch 0 and is only consulted while the real
/// record index is still empty. Records are then verified BEFORE being saved so
/// `validate_downloaded_record` anchors epoch 0 to the seeded committee and epoch k to the
/// already-saved record k-1.
///
/// Every epoch — including epoch 0 — must carry a certificate in `cert_by_hash`; a missing one is a
/// hard error, because a complete bundle exports a cert for every record through the tip epoch N
/// and a record cannot be trusted without one. Epoch 0 is verified against the seeded genesis
/// committee (its cert plus committee compatibility with `genesis_keys`); every later epoch k is
/// verified against the already-saved record k-1.
async fn verify_and_save_epoch_records(
    db: &EpochRecordDb,
    genesis_keys: std::collections::BTreeSet<BlsPublicKey>,
    records: &[EpochRecord],
    cert_by_hash: &HashMap<EpochDigest, EpochCertificate>,
) -> eyre::Result<()> {
    // Seed the dummy epoch-0 anchor with the genesis committee.
    let genesis_keys_vec: Vec<_> = genesis_keys.iter().copied().collect();
    db.save_dummy_epoch0(EpochRecord {
        epoch: 0,
        committee: genesis_keys_vec.clone(),
        next_committee: genesis_keys_vec,
        ..Default::default()
    })
    .await
    .map_err(|e| eyre!("failed to seed genesis committee: {e}"))?;

    for record in records.iter() {
        // Every epoch must carry a certificate: a complete bundle exports one for every record
        // through the tip epoch N, so a missing cert means the bundle is incomplete or stale. Fully
        // verify each record against its cert, anchored to the trusted chain (the sequential loop
        // saved k-1 before verifying k, so once N's cert is present it verifies against N-1).
        let Some(cert) = cert_by_hash.get(&record.digest()) else {
            bail!(
                "epoch {} record has no certificate in the bundle; a complete bundle must carry a \
                 cert for every epoch through N — re-export with the current version",
                record.epoch
            );
        };

        // A single path validates every epoch: epoch 0 anchors to the seeded dummy (the local
        // genesis committee), every later epoch to the already-saved previous record.
        match db.validate_downloaded_record(record.epoch, record, cert).await {
            EpochRecordValidation::Valid => {}
            other => {
                bail!("epoch {} record failed certificate verification: {other:?}", record.epoch)
            }
        }
        db.save(record.clone(), cert.clone())
            .await
            .map_err(|e| eyre!("failed to save epoch record {}: {e}", record.epoch))?;
    }
    Ok(())
}

/// Turn a pack's embedded headers (snapshot header first, then ancestors) into the ascending,
/// genesis-excluded window `SnapshotRestorer::import_chain_scaffold` expects.
fn scaffold_window(headers: &[ExecHeader]) -> Vec<SealedHeader> {
    let mut window: Vec<SealedHeader> =
        headers.iter().cloned().map(SealedHeader::seal_slow).collect();
    window.sort_by_key(|h| h.number);
    window.retain(|h| h.number != 0);
    window
}

#[derive(Debug, Clone)]
struct StaticFileSegmentStats {
    segment: String,
    block_range: String,
    tx_range: String,
    total_size: u64,
}

/// `db check`'s summary line: the state checked and the file's page accounting, which the check
/// found exact.
fn check_summary(report: &DbCheckReport) -> String {
    format!(
        "check passed at txn {}: {} pages (catalog {}, tables {}, free tree {}, free {}, metas 2)",
        report.txn_id,
        report.page_count,
        report.catalog_pages,
        report.table_pages,
        report.free_tree_pages,
        report.free_pages,
    )
}

/// `db check`'s per-table figures.
fn check_table(report: &DbCheckReport) -> ComfyTable {
    let mut table = ComfyTable::new();
    table.load_preset(comfy_table::presets::ASCII_MARKDOWN);
    table.set_header(["Table Name", "# Entries", "Pages", "Height"]);
    for checked in &report.tables {
        let mut row = Row::new();
        row.add_cell(Cell::new(&checked.name))
            .add_cell(Cell::new(checked.entries))
            .add_cell(Cell::new(checked.pages))
            .add_cell(Cell::new(checked.height));
        table.add_row(row);
    }
    table
}

fn stats_table(stats: &[DbTableStat]) -> ComfyTable {
    let mut table = ComfyTable::new();
    table.load_preset(comfy_table::presets::ASCII_MARKDOWN);
    table.set_header([
        "Table Name",
        "# Entries",
        "Branch Pages",
        "Leaf Pages",
        "Overflow Pages",
        "Total Size",
    ]);

    let mut total_size = 0_u64;
    for stat in stats {
        total_size = total_size.saturating_add(stat.total_size);

        let mut row = Row::new();
        row.add_cell(Cell::new(stat.name))
            .add_cell(Cell::new(stat.entries))
            .add_cell(Cell::new(stat.branch_pages))
            .add_cell(Cell::new(stat.leaf_pages))
            .add_cell(Cell::new(stat.overflow_pages))
            .add_cell(Cell::new(human_bytes(stat.total_size as f64)));
        table.add_row(row);
    }

    let max_widths = table.column_max_content_widths();
    let mut separator = Row::new();
    for width in max_widths {
        separator.add_cell(Cell::new("-".repeat(width as usize)));
    }
    table.add_row(separator);

    let mut row = Row::new();
    row.add_cell(Cell::new("Tables"))
        .add_cell(Cell::new(""))
        .add_cell(Cell::new(""))
        .add_cell(Cell::new(""))
        .add_cell(Cell::new(""))
        .add_cell(Cell::new(human_bytes(total_size as f64)));
    table.add_row(row);

    table
}

fn file_len_if_exists(path: &Path) -> eyre::Result<u64> {
    match fs::metadata(path) {
        Ok(metadata) => Ok(metadata.len()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(err) => Err(err.into()),
    }
}

fn static_files_summary_table_for_datadir(datadir: &Path) -> eyre::Result<Option<ComfyTable>> {
    let static_files_dir = datadir.join("static_files");
    if !static_files_dir.exists() {
        return Ok(None);
    }
    let static_file_provider =
        StaticFileProvider::<TNPrimitives>::read_only(&static_files_dir, false)?;

    let mut stats = Vec::new();
    for (segment, ranges) in iter_static_files(&static_files_dir)?.into_iter() {
        let mut segment_size = 0_u64;

        for (block_range, _header) in &ranges {
            let fixed_block_range =
                static_file_provider.find_fixed_range(segment, block_range.start());
            let jar_provider = static_file_provider
                .get_segment_provider_for_range(segment, || Some(fixed_block_range), None)?
                .ok_or_else(|| eyre::eyre!("Failed to get static file provider for {segment:?}"))?;

            segment_size = segment_size.saturating_add(
                file_len_if_exists(jar_provider.data_path())?
                    + file_len_if_exists(&jar_provider.index_path())?
                    + file_len_if_exists(&jar_provider.offsets_path())?
                    + file_len_if_exists(&jar_provider.config_path())?,
            );

            drop(jar_provider);
            static_file_provider.remove_cached_provider(segment, fixed_block_range.end());
        }

        stats.push(StaticFileSegmentStats {
            segment: segment.to_string(),
            // `ranges` is sorted ascending by block end, so span the first jar's start to the last
            // jar's end to report the full block range a segment covers (not just its first jar).
            block_range: match (ranges.first(), ranges.last()) {
                (Some((first, _)), Some((last, _))) => {
                    format!("{}..={}", first.start(), last.end())
                }
                _ => String::new(),
            },
            // Tx ranges can be empty (e.g. the Headers segment), so span the first non-empty
            // jar's start to the last non-empty jar's end — mirroring `block_range` above, not
            // just the first jar's range.
            tx_range: {
                let start =
                    ranges.iter().find_map(|(_, header)| header.tx_range().map(|r| r.start()));
                let end =
                    ranges.iter().rev().find_map(|(_, header)| header.tx_range().map(|r| r.end()));
                match (start, end) {
                    (Some(start), Some(end)) => format!("{start}..={end}"),
                    _ => "N/A".to_string(),
                }
            },
            total_size: segment_size,
        });
    }

    Ok(Some(static_files_summary_table(&stats)))
}

fn static_files_summary_table(stats: &[StaticFileSegmentStats]) -> ComfyTable {
    let mut table = ComfyTable::new();
    table.load_preset(comfy_table::presets::ASCII_MARKDOWN);
    table.set_header(["Segment", "Block Range", "Transaction Range", "Size"]);

    let mut total_size = 0_u64;
    for stat in stats {
        total_size = total_size.saturating_add(stat.total_size);
        let mut row = Row::new();
        row.add_cell(Cell::new(&stat.segment))
            .add_cell(Cell::new(&stat.block_range))
            .add_cell(Cell::new(&stat.tx_range))
            .add_cell(Cell::new(human_bytes(stat.total_size as f64)));
        table.add_row(row);
    }

    let max_widths = table.column_max_content_widths();
    let mut separator = Row::new();
    for width in max_widths {
        separator.add_cell(Cell::new("-".repeat(width as usize)));
    }
    table.add_row(separator);

    let mut total_row = Row::new();
    total_row
        .add_cell(Cell::new("Total"))
        .add_cell(Cell::new(""))
        .add_cell(Cell::new(""))
        .add_cell(Cell::new(human_bytes(total_size as f64)));
    table.add_row(total_row);

    table
}

/// `db tndb-stat`: print the report of the node's tndb database (see
/// [`tn_storage::tndb::inspect_split`]), failing if an environment could not be read.
fn tndb_stat(datadir: &PathBuf) -> eyre::Result<()> {
    // Held for the whole report, as the other at-rest tools hold it: a node starting meanwhile is
    // refused at its datadir lock with a clear error, instead of panicking when it finds its
    // databases locked.
    let _pid_lock = PidLock::acquire(datadir)?;
    let root = datadir.consensus_db_path().join(tn_storage::tndb::TNDB_DIR);
    if !root.is_dir() {
        println!("(no tndb database at {})", root.display());
        return Ok(());
    }
    let report = tn_storage::tndb::inspect_split(&root);
    let migrated = if report.migrated { " (the MDBX consensus tables were copied in)" } else { "" };
    println!("tndb database at {}{migrated}", root.display());
    let mut unreadable = 0;
    for (env, result) in &report.envs {
        println!();
        match result {
            Ok(env_report) => {
                println!("{}", tndb_env_summary(env, env_report));
                println!("{}", tndb_tables_table(env_report));
            }
            Err(e) => {
                unreadable += 1;
                println!("{env}: ERROR {e:#}");
            }
        }
    }
    if unreadable > 0 {
        bail!("{unreadable} tndb environment(s) could not be read");
    }
    Ok(())
}

/// One environment's summary line(s): generation, log and live/dead bytes, leftovers.
fn tndb_env_summary(env: &str, report: &tn_storage::tndb::EnvReport) -> String {
    let bytes = |n: u64| human_bytes(n as f64);
    let data = report.live_bytes + report.dead_bytes;
    let dead_pct = if data == 0 { 0.0 } else { 100.0 * report.dead_bytes as f64 / data as f64 };
    let mut summary = format!(
        "{env}: generation {}, {}; log {} on disk, data {} (live {}, dead {}, {dead_pct:.0}% dead); \
         compacted base {}",
        report.generation,
        if report.clean { "closed cleanly" } else { "NOT closed cleanly (replayed at open)" },
        bytes(report.file_bytes),
        bytes(report.data_end),
        bytes(report.live_bytes),
        bytes(report.dead_bytes),
        bytes(report.base),
    );
    if !report.older_generations.is_empty() {
        summary.push_str(&format!(
            "\n  older generations on disk: {:?} (deleted at the next open)",
            report.older_generations
        ));
    }
    if report.unfinished_builds > 0 {
        summary.push_str(&format!(
            "\n  unfinished compaction builds: {} (deleted at the next open)",
            report.unfinished_builds
        ));
    }
    if !report.orphan_indexes.is_empty() {
        summary.push_str(&format!(
            "\n  orphan index directories: {:?} (force a full replay at the next open; deleted once it passes)",
            report.orphan_indexes
        ));
    }
    summary
}

/// One environment's tables: rows, live bytes and index state.
fn tndb_tables_table(report: &tn_storage::tndb::EnvReport) -> ComfyTable {
    let mut table = ComfyTable::new();
    table.load_preset(comfy_table::presets::ASCII_MARKDOWN);
    table.set_header(["Table", "Id", "Key bytes", "Rows", "Live", "Index"]);
    for t in &report.tables {
        table.add_row(Row::from(vec![
            Cell::new(&t.name),
            Cell::new(t.id),
            Cell::new(t.key_size),
            Cell::new(t.rows),
            Cell::new(human_bytes(t.live_bytes as f64)),
            Cell::new(t.index.label()),
        ]));
    }
    table
}

#[cfg(test)]
mod tests {
    use super::{
        check_summary, check_table, file_len_if_exists, repair_targets, static_files_summary_table,
    };
    use crate::{
        cli::{Cli, Commands},
        NoArgs,
    };
    use std::{collections::HashMap, fs, path::Path};

    #[test]
    fn repair_targets_skips_current_epoch_in_all_mode() {
        // All-mode: every epoch except the current/latest, which is returned as skipped.
        assert_eq!(repair_targets(&[0, 1, 2], &[], None), (vec![0, 1], Some(2)));
        // Single epoch is the current one: skipped, nothing to repair.
        assert_eq!(repair_targets(&[5], &[], None), (vec![], Some(5)));
        // No epochs on disk.
        assert_eq!(repair_targets(&[], &[], None), (vec![], None));
        // Explicit --epoch targets exactly that epoch (including the current one), no skip.
        assert_eq!(repair_targets(&[0, 1, 2], &[], Some(2)), (vec![2], None));
        assert_eq!(repair_targets(&[0, 1, 2], &[], Some(0)), (vec![0], None));
        // An interrupted install above every `epoch-N` is the latest epoch (the start puts it
        // back), so the highest `epoch-N` is a target; one below them changes nothing.
        assert_eq!(repair_targets(&[0, 1, 2], &[3], None), (vec![0, 1, 2], Some(3)));
        assert_eq!(repair_targets(&[0, 2], &[1], None), (vec![0], Some(2)));
        assert_eq!(repair_targets(&[], &[4], None), (vec![], Some(4)));
    }

    /// Repair-all mode skips the same latest epoch in the dry run as with `--force` when that epoch
    /// is an interrupted install: the dry run leaves `epoch-2.replaced` in place, `--force` puts it
    /// back as `epoch-2` first, and both skip epoch 2 and check epoch 1, so the dry run previews
    /// what `--force` does. The dry run does not open an interrupted install's copy, so it says
    /// which ones `--force` checks once it has put them back (and how to check one now), and a
    /// restored epoch that is then repaired counts once.
    #[test]
    fn db_repair_skips_the_same_latest_epoch_in_both_modes_beside_an_interrupted_install() {
        use tn_config::TelcoinDirs as _;
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let epochs = datadir.epochs_db_path();
        fs::create_dir_all(epochs.join("epoch-0")).unwrap();
        fs::create_dir_all(epochs.join("epoch-1")).unwrap();
        fs::create_dir_all(epochs.join("epoch-2.replaced")).unwrap();
        for force in [false, true] {
            let mut out = Vec::new();
            // the bare directories hold no pack, so the checks of epochs 0 and 1 report errors;
            // only which epochs are checked and skipped matters here
            let _ = super::DbRepairArgs { epoch: None, force }.run(datadir.clone(), &mut out);
            let report = String::from_utf8(out).unwrap();
            assert!(report.contains("epoch 2: SKIPPED (current/latest epoch)"), "{report}");
            assert!(!report.contains("epoch 1: SKIPPED"), "{report}");
            for epoch in [0, 1] {
                assert!(
                    report.lines().any(|line| line.starts_with(&format!("epoch {epoch}: "))),
                    "force {force}: epoch {epoch} is checked: {report}"
                );
            }
            if !force {
                // the skipped latest epoch is put back, not checked
                assert!(report.contains("epoch 2: would restore — "), "{report}");
                assert!(!report.contains("then check"), "{report}");
                // named, it is checked once put back
                let mut out = Vec::new();
                let _ =
                    super::DbRepairArgs { epoch: Some(2), force }.run(datadir.clone(), &mut out);
                let report = String::from_utf8(out).unwrap();
                assert!(report.contains("epoch 2: would restore, then check — "), "{report}");
                assert!(report.contains("`telcoin-network db validate --epoch 2`"), "{report}");
            }
        }
        assert!(epochs.join("epoch-2").is_dir(), "--force put the interrupted install back");

        // an interrupted install below the latest epoch is checked once put back, and counted once
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let epochs = datadir.epochs_db_path();
        // meta-only packs with no indexes: `db repair` rebuilds the indexes
        for epoch in [1, 2] {
            write_meta_only_pack(&epochs, epoch);
        }
        fs::rename(epochs.join("epoch-1"), epochs.join("epoch-1.replaced")).unwrap();
        let mut out = Vec::new();
        super::DbRepairArgs { epoch: None, force: false }
            .run(datadir.clone(), &mut out)
            .expect("the dry run finds only what --force does");
        let report = String::from_utf8(out).unwrap();
        assert!(report.contains("epoch 1: would restore, then check — "), "{report}");
        assert!(report.contains("epoch 2: SKIPPED"), "{report}");
        let mut out = Vec::new();
        super::DbRepairArgs { epoch: None, force: true }
            .run(datadir.clone(), &mut out)
            .expect("--force puts epoch 1 back and repairs it");
        let report = String::from_utf8(out).unwrap();
        assert!(report.contains("epoch 1: RESTORED"), "{report}");
        assert!(report.contains("epoch 1: REPAIRED"), "{report}");
        assert!(report.contains("summary: 1 epoch(s) repaired"), "counted once: {report}");
    }

    /// `db repair --force` with an `--epoch` that names no epoch refuses before it puts back an
    /// interrupted install, so a mistyped epoch changes nothing.
    #[test]
    fn db_repair_refuses_an_unknown_epoch_before_it_restores() {
        use tn_config::TelcoinDirs as _;
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let epochs = datadir.epochs_db_path();
        let aside = epochs.join("epoch-2.replaced");
        fs::create_dir_all(&aside).unwrap();
        let err = super::DbRepairArgs { epoch: Some(9), force: true }
            .run(datadir, &mut Vec::new())
            .expect_err("there is no epoch 9");
        assert!(format!("{err:#}").contains("epoch 9 not found"), "{err:#}");
        assert!(aside.is_dir(), "the interrupted install is left as it was");
        assert!(!epochs.join("epoch-2").exists(), "nothing was put back");
    }

    #[cfg(unix)]
    #[test]
    fn db_repair_refuses_while_a_live_node_holds_the_datadir_lock() {
        use tn_config::{PidLock, TelcoinDirs as _};
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        // `db repair` reaches the datadir lock only after the epochs dir exists.
        fs::create_dir_all(datadir.epochs_db_path()).unwrap();

        // A held advisory lock stands in for a running node holding the datadir.
        let held = PidLock::acquire(&datadir).expect("acquire datadir lock");
        let err = super::DbRepairArgs { epoch: None, force: true }
            .execute(datadir.clone())
            .expect_err("repair must refuse while a node holds the lock");
        assert!(err.to_string().contains("another telcoin process"), "unexpected error: {err}");
        // The refusal must not disturb the running node's lockfile.
        assert_eq!(
            fs::read_to_string(datadir.node_pid_path()).unwrap().trim().parse::<u32>().unwrap(),
            std::process::id(),
            "the held lock's PID must be left intact"
        );

        // Once the node releases the lock (drop clears the file), a dry-run repair takes the lock
        // and releases it on exit.
        drop(held);
        super::DbRepairArgs { epoch: None, force: false }
            .execute(datadir.clone())
            .expect("dry-run repair should succeed on an empty epochs dir with no lock held");
        // Released: the lockfile stays (it is never unlinked) but no longer records a holder, and a
        // fresh acquire succeeds.
        assert!(
            fs::read_to_string(datadir.node_pid_path()).unwrap().is_empty(),
            "repair must clear its PID on exit"
        );
        drop(PidLock::acquire(&datadir).expect("repair must release its lock on exit"));
    }

    /// An interrupted install (`epoch-N.replaced`, no `epoch-N`) is not hidden from the at-rest
    /// commands: `repair` and `migrate` take `--epoch N` for it instead of answering "not found",
    /// their dry runs leave it as it is, `repair --force` puts it back with the node's own
    /// start-time step, and `validate` of the missing `epoch-N` says what it is.
    #[cfg(unix)]
    #[test]
    fn db_commands_report_an_interrupted_install() {
        use tn_config::TelcoinDirs as _;
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let epochs = datadir.epochs_db_path();
        let aside = epochs.join("epoch-2.replaced");
        fs::create_dir_all(&aside).unwrap();
        fs::write(aside.join("marker"), b"last good copy").unwrap();
        let untouched = || {
            assert!(aside.join("marker").is_file(), "the aside stays");
            assert!(!epochs.join("epoch-2").exists(), "nothing put back");
        };

        let err =
            super::DbValidateArgs { path: Some(epochs.join("epoch-2")), epoch: None, all: false }
                .execute(&datadir)
                .expect_err("the epoch's directory is missing");
        let err = format!("{err:#}");
        assert!(err.contains("INTERRUPTED INSTALL"), "{err}");
        assert!(err.contains("the node's next start puts it back"), "{err}");
        assert!(err.contains("db repair --force"), "{err}");
        assert!(err.contains("epoch-2.replaced"), "{err}");
        assert_eq!(super::epoch_from_dir_name(&aside), Some(2), "the aside validates by its path");

        super::DbMigrateArgs { epoch: Some(2), force: false }
            .execute(datadir.clone())
            .expect("migrate reports the interrupted install, not \"not found\"");
        super::DbMigrateArgs { epoch: Some(2), force: true }
            .execute(datadir.clone())
            .expect("migrate reports the interrupted install");
        untouched();
        super::DbRepairArgs { epoch: Some(2), force: false }
            .execute(datadir.clone())
            .expect("a dry run reports the interrupted install, not \"not found\"");
        super::DbRepairArgs { epoch: None, force: false }
            .execute(datadir.clone())
            .expect("a dry run reports the interrupted install");
        untouched();

        super::DbRepairArgs { epoch: None, force: true }
            .execute(datadir.clone())
            .expect("--force puts the interrupted install back");
        assert_eq!(fs::read(epochs.join("epoch-2").join("marker")).unwrap(), b"last good copy");
        assert!(!aside.exists(), "the aside is consumed");
    }

    /// `db repair`'s summary counts the epoch-records DB apart from the epochs: a dry run over an
    /// epochs directory with no pack and no records DB finds no epoch to repair, and the records
    /// DB to create.
    #[test]
    fn db_repair_counts_the_records_db_apart_from_the_epochs() {
        use tn_config::TelcoinDirs as _;
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        fs::create_dir_all(datadir.epochs_db_path()).unwrap();
        let mut out = Vec::new();
        super::DbRepairArgs { epoch: None, force: false }
            .run(datadir, &mut out)
            .expect("a dry run that finds only what --force heals succeeds");
        let report = String::from_utf8(out).unwrap();
        assert!(report.contains("epoch-records DB: would heal with `--force`"), "{report}");
        assert!(
            report.contains(
                "summary: 0 epoch(s) to repair (dry run), and the epoch-records DB to heal, 0 \
                 unrepairable"
            ),
            "{report}"
        );
    }

    /// `validate` of an `epoch-N/data` that is missing from an `epoch-N/` that is there gives no
    /// interrupted-install hint for a stale `epoch-N.replaced` beside it: no command puts that
    /// aside back (it is no interrupted install), and the node's next start removes it.
    #[test]
    fn db_validate_gives_no_interrupted_install_hint_beside_a_live_epoch() {
        use tn_config::TelcoinDirs as _;
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let epochs = datadir.epochs_db_path();
        fs::create_dir_all(epochs.join("epoch-2")).unwrap();
        let aside = epochs.join("epoch-2.replaced");
        fs::create_dir_all(&aside).unwrap();
        fs::write(aside.join(tn_storage::consensus_pack::DATA_NAME), b"stale copy").unwrap();

        let data = epochs.join("epoch-2").join(tn_storage::consensus_pack::DATA_NAME);
        let err = super::DbValidateArgs { path: Some(data.clone()), epoch: None, all: false }
            .execute(&datadir)
            .expect_err("the epoch's data log is missing");
        let err = format!("{err:#}");
        assert!(err.contains("path does not exist"), "{err}");
        assert!(!err.contains("INTERRUPTED INSTALL"), "{err}");
        assert!(!err.contains("db repair --force"), "{err}");

        // with `epoch-2` itself missing, the aside is an interrupted install and the hint is given
        fs::remove_dir(epochs.join("epoch-2")).unwrap();
        let err = super::DbValidateArgs { path: Some(data), epoch: None, all: false }
            .execute(&datadir)
            .expect_err("the epoch's directory is missing");
        assert!(format!("{err:#}").contains("INTERRUPTED INSTALL"), "{err:#}");
    }

    /// A torn epoch meta's report gives only the action for where the epoch stands: beside an
    /// interrupted install of a later epoch (which the node's next start puts back) it is a past
    /// epoch, whose outputs are lost, so `db validate --epoch N` neither advises removing it nor
    /// warns that it is the latest epoch; with no later epoch it is the newest, which may be
    /// removed.
    #[test]
    fn db_validate_counts_an_interrupted_install_as_a_later_epoch_for_a_torn_meta() {
        use tn_config::TelcoinDirs as _;
        use tn_storage::{
            archive::pack::{Pack, PackCompression, DATA_HEADER_BYTES},
            consensus_pack::{PackRecord, PACK_VERSION},
        };
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let epochs = datadir.epochs_db_path();
        let epoch_dir = epochs.join("epoch-1");
        fs::create_dir_all(&epoch_dir).unwrap();
        let data_file = epoch_dir.join(super::DATA_NAME);
        // a header, then a meta size prefix claiming more bytes than follow it
        drop(
            Pack::<PackRecord>::open(&data_file, 1, false, PackCompression::ZStd, PACK_VERSION)
                .expect("create pack"),
        );
        let mut bytes = fs::read(&data_file).unwrap();
        bytes.truncate(DATA_HEADER_BYTES);
        bytes.extend_from_slice(&100u32.to_le_bytes());
        bytes.extend_from_slice(&[0xAB; 10]);
        fs::write(&data_file, &bytes).unwrap();
        fs::create_dir_all(epochs.join("epoch-2.replaced")).unwrap();

        let validate = || {
            let mut out = Vec::new();
            let args = super::DbValidateArgs { path: None, epoch: Some(1), all: false };
            let result = args.run(&datadir, &mut out);
            (result, String::from_utf8(out).unwrap())
        };
        let (result, report) = validate();
        assert!(result.is_err(), "a torn epoch meta fails validation");
        assert!(report.contains("torn epoch-meta record"), "{report}");
        assert!(report.contains("This is a past epoch"), "{report}");
        assert!(!report.contains("remove this `epoch-N` directory"), "{report}");
        assert!(
            !super::live_epoch_reason(&data_file, 1).is_some_and(|why| why.contains("latest")),
            "epoch 1 is not the latest epoch beside epoch 2's install"
        );

        // with no later epoch, it is the newest: only the removal branch is given
        fs::remove_dir(epochs.join("epoch-2.replaced")).unwrap();
        let (result, report) = validate();
        assert!(result.is_err(), "a torn epoch meta fails validation");
        assert!(report.contains("This is the node's newest epoch"), "{report}");
        assert!(report.contains("remove this `epoch-N` directory"), "{report}");
        assert!(!report.contains("past epoch"), "{report}");
    }

    /// `db --help` lists each command on one line, with the details in the command's own help,
    /// and names both databases; `validate` says itself when the node must be stopped.
    #[test]
    fn db_help_gives_each_command_a_one_line_summary() {
        use clap::CommandFactory as _;
        let cli = Cli::<NoArgs>::command();
        let db = cli.find_subcommand("db").expect("the db command");
        let about = db.get_about().expect("db's summary").to_string();
        assert!(about.contains("execution") && about.contains("consensus"), "{about}");
        let mut names = Vec::new();
        for command in db.get_subcommands() {
            let name = command.get_name();
            names.push(name.to_string());
            let about = command.get_about().map(ToString::to_string).unwrap_or_default();
            assert!(!about.is_empty() && !about.contains('\n'), "{name}: {about:?}");
            assert!(about.len() <= 80, "{name}'s summary fits one line: {about:?}");
            assert!(command.get_long_about().is_some(), "{name} has details");
        }
        assert_eq!(names.len(), 10, "{names:?}");
        let validate = db.find_subcommand("validate").unwrap();
        let details = validate.get_long_about().unwrap().to_string();
        assert!(details.contains("only with the node STOPPED"), "{details}");
        assert!(!details.contains("see the arg help"), "{details}");
    }

    /// Every command names what it acts on, made absolute: the datadir, or for `validate`, which
    /// ignores `--datadir`, the pack's path.
    #[cfg(unix)]
    #[test]
    fn every_db_command_names_what_it_acts_on() {
        let cwd = std::env::current_dir().unwrap();
        let datadir = Path::new("relative-datadir");
        let commands = [
            super::DbSubcommand::Stats,
            super::DbSubcommand::Check,
            super::DbSubcommand::MigrateExecution(super::DbMigrateExecutionArgs {
                db: Default::default(),
            }),
            super::DbSubcommand::Repair(super::DbRepairArgs { epoch: None, force: false }),
            super::DbSubcommand::Migrate(super::DbMigrateArgs { epoch: None, force: false }),
            super::DbSubcommand::ImportEpoch(super::DbImportEpochArgs {
                epoch: 1,
                from: "copy".into(),
                force: false,
                growth_step: None,
            }),
            super::DbSubcommand::LoadState(super::DbLoadStateArgs {
                pack: "bundle".into(),
                chain: None,
                allow_faucet_on_chain: false,
                verify_only: false,
            }),
            super::DbSubcommand::TndbStat,
            super::DbSubcommand::ResetExecution(super::DbResetExecutionArgs {
                force: false,
                for_swap: false,
            }),
        ];
        for command in commands {
            assert_eq!(
                command.target(datadir),
                format!("datadir: {}", cwd.join(datadir).display()),
                "{command:?}"
            );
        }
        let validate = super::DbSubcommand::Validate(super::DbValidateArgs {
            path: Some("/packs/epoch-3".into()),
            epoch: None,
            all: false,
        });
        assert_eq!(validate.target(datadir), "pack: /packs/epoch-3");
        // without a path it validates under the datadir, and names that
        let validate = super::DbSubcommand::Validate(super::DbValidateArgs {
            path: None,
            epoch: Some(3),
            all: false,
        });
        assert_eq!(validate.target(datadir), format!("datadir: {}", cwd.join(datadir).display()));
    }

    /// A datadir that does not exist is refused by name before the datadir lock (whose lockfile
    /// could not be created there), and nothing is created.
    #[test]
    fn db_commands_refuse_a_missing_datadir_before_the_lock() {
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().join("no-such-datadir");
        let commands = [
            super::DbSubcommand::Stats,
            super::DbSubcommand::Check,
            super::DbSubcommand::MigrateExecution(super::DbMigrateExecutionArgs {
                db: Default::default(),
            }),
            super::DbSubcommand::TndbStat,
            super::DbSubcommand::Repair(super::DbRepairArgs { epoch: None, force: false }),
            super::DbSubcommand::Migrate(super::DbMigrateArgs { epoch: None, force: false }),
            super::DbSubcommand::ImportEpoch(super::DbImportEpochArgs {
                epoch: 1,
                from: dir.path().join("copy"),
                force: true,
                growth_step: None,
            }),
            super::DbSubcommand::LoadState(super::DbLoadStateArgs {
                pack: dir.path().join("bundle"),
                chain: None,
                allow_faucet_on_chain: false,
                verify_only: false,
            }),
            super::DbSubcommand::ResetExecution(super::DbResetExecutionArgs {
                force: true,
                for_swap: false,
            }),
        ];
        for command in commands {
            let name = format!("{command:?}");
            let err =
                super::DbCommand { command }.execute(datadir.clone()).expect_err("no datadir");
            assert_eq!(
                format!("{err:#}"),
                format!("datadir {} does not exist", datadir.display()),
                "{name}"
            );
            assert!(!datadir.exists(), "{name} created nothing");
        }
    }

    /// A torn tail is only self-healing in the current epoch; whether a pack is a past epoch is
    /// read from the epochs directory beside it.
    #[test]
    fn later_epoch_beside_reads_the_epochs_directory() {
        let dir = tempfile::tempdir().unwrap();
        for epoch in [3, 4] {
            fs::create_dir_all(dir.path().join(format!("epoch-{epoch}"))).unwrap();
        }
        let data = |epoch: u32| dir.path().join(format!("epoch-{epoch}")).join(super::DATA_NAME);
        assert_eq!(super::later_epoch_beside(&data(3), 3), Some(true), "epoch 4 follows epoch 3");
        assert_eq!(super::later_epoch_beside(&data(4), 4), Some(false), "epoch 4 is the latest");
        // an interrupted install of epoch 5 is a later epoch: the node's next start puts it back
        fs::create_dir_all(dir.path().join("epoch-5.replaced")).unwrap();
        assert_eq!(
            super::later_epoch_beside(&data(4), 4),
            Some(true),
            "epoch 5's install follows epoch 4"
        );
        let bare = tempfile::tempdir().unwrap();
        assert!(
            super::later_epoch_beside(&bare.path().join(super::DATA_NAME), 0).is_none(),
            "a bare data file has no epochs beside it"
        );
    }

    /// An interrupted install (`epoch-N.replaced` with no `epoch-N`) is the epoch the node's next
    /// start puts back, so it counts as the newest epoch: the epoch before it is past (its tail
    /// needs `db repair`, the node never truncates it), and the live-epoch warning names the
    /// install's epoch, not the one before it.
    #[test]
    fn an_interrupted_install_counts_as_the_newest_epoch() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["epoch-2", "epoch-3", "epoch-4.replaced"] {
            fs::create_dir_all(dir.path().join(name)).unwrap();
        }
        let data = |name: &str| dir.path().join(name).join(super::DATA_NAME);
        assert_eq!(super::newest_epoch_beside(&data("epoch-3")), Some(4));
        assert!(
            super::later_epoch_beside(&data("epoch-3"), 3) == Some(true),
            "epoch 4's install follows epoch 3"
        );
        assert_eq!(
            super::later_epoch_beside(&data("epoch-4.replaced"), 4),
            Some(false),
            "epoch 4 is the newest"
        );
        assert!(
            super::require_current_epoch_for_tail(&data("epoch-3"), 3, &mut std::io::sink())
                .is_err(),
            "without a hint, epoch 3 is past once epoch 4 is put back"
        );
        assert_eq!(super::live_epoch_reason(&data("epoch-3"), 3), None, "epoch 3 is not live");
        assert!(
            super::live_epoch_reason(&data("epoch-4.replaced"), 4).is_some(),
            "the install's epoch is the one a running node writes"
        );

        fs::remove_dir(dir.path().join("epoch-4.replaced")).unwrap();
        assert_eq!(super::newest_epoch_beside(&data("epoch-3")), Some(3));
        assert_eq!(
            super::later_epoch_beside(&data("epoch-3"), 3),
            Some(false),
            "epoch 3 is the newest again"
        );
    }

    /// Whether a pack is a past epoch comes from the latest-consensus hint the node resumes from,
    /// not the directory listing: a later `epoch-{N}` can exist before the node switches to it (an
    /// epoch handoff interrupted after creating the next epoch's directory, or an epoch imported
    /// ahead while catching up), and the node still opens the hinted epoch for append, healing its
    /// tail.
    #[test]
    fn past_epoch_follows_the_latest_consensus_hint() {
        let dir = tempfile::tempdir().unwrap();
        for epoch in [3, 4] {
            fs::create_dir_all(dir.path().join(format!("epoch-{epoch}"))).unwrap();
        }
        let data = |epoch: u32| dir.path().join(format!("epoch-{epoch}")).join(super::DATA_NAME);
        // The slot format: epoch (u32 LE), number (u64 LE), crc32 (LE) over the two. The other
        // slot is empty, which reads as (0, 0).
        let write_hint = |epoch: u32| {
            let mut slot = Vec::with_capacity(16);
            slot.extend_from_slice(&epoch.to_le_bytes());
            slot.extend_from_slice(&100u64.to_le_bytes());
            let crc = crc32fast::hash(&slot);
            slot.extend_from_slice(&crc.to_le_bytes());
            fs::write(dir.path().join("consensus_slot1"), &slot).unwrap();
            fs::write(dir.path().join("consensus_slot2"), []).unwrap();
        };
        let past = |epoch: u32| {
            super::require_current_epoch_for_tail(&data(epoch), epoch, &mut std::io::sink())
                .is_err()
        };

        assert!(past(3), "without a hint the directory listing decides: epoch 4 follows epoch 3");
        write_hint(3);
        assert!(!past(3), "the node resumes epoch 3 for append");
        assert!(!past(4), "epoch 4 is ahead of the node, opened for append when it gets there");
        write_hint(4);
        assert!(past(3), "the node resumes epoch 4, so epoch 3 is past");
    }

    /// `db load-state` writes chain data into the datadir, so like repair and migrate it must
    /// refuse to run while a live node holds the datadir lock, before touching anything.
    #[cfg(unix)]
    #[test]
    fn db_load_state_refuses_while_a_live_node_holds_the_datadir_lock() {
        use tn_config::PidLock;
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let _held = PidLock::acquire(&datadir).expect("acquire datadir lock");
        let err = super::DbLoadStateArgs {
            pack: dir.path().join("bundle"),
            chain: None,
            allow_faucet_on_chain: false,
            verify_only: false,
        }
        .execute(datadir)
        .expect_err("load-state must refuse while a node holds the lock");
        assert!(err.to_string().contains("another telcoin process"), "unexpected error: {err}");
    }

    /// `db stats`, `db check` and `db migrate-execution` refuse a datadir holding an unfinished
    /// `db reset-execution`, rather than report on (or migrate) a datadir whose `db/` the reset may
    /// have moved into its staging directory.
    #[test]
    fn db_execution_commands_refuse_an_interrupted_reset() {
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let partial = datadir.join("execution-reset-20261109T000000Z.partial");
        fs::create_dir_all(partial.join("db")).unwrap();
        for command in [
            super::DbSubcommand::Stats,
            super::DbSubcommand::Check,
            super::DbSubcommand::MigrateExecution(super::DbMigrateExecutionArgs {
                db: Default::default(),
            }),
        ] {
            let name = format!("{command:?}");
            let err = super::DbCommand { command }
                .execute(datadir.clone())
                .expect_err("an unfinished reset");
            assert!(format!("{err:#}").contains("did not finish"), "{name}: {err:#}");
            // a swap's reset is finished by a swap's rerun, which skips the pack check
            assert!(
                format!("{err:#}").contains("with `--for-swap` if it was the side-observer swap's"),
                "{name}: {err:#}"
            );
        }
    }

    /// `db load-state` refuses a datadir holding an unfinished `db reset-execution` (an
    /// `execution-reset-*.partial` directory), before it reads the config or creates anything.
    #[test]
    fn db_load_state_refuses_an_interrupted_reset() {
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let partial = datadir.join("execution-reset-20261109T000000Z.partial");
        fs::create_dir_all(partial.join("db")).unwrap();

        let err = super::DbLoadStateArgs {
            pack: dir.path().join("bundle"),
            chain: None,
            allow_faucet_on_chain: false,
            verify_only: false,
        }
        .execute(datadir.clone())
        .expect_err("an unfinished reset");
        assert!(err.to_string().contains("did not finish"), "the reset's refusal: {err:#}");
        let mut entries: Vec<_> =
            fs::read_dir(&datadir).unwrap().map(|e| e.unwrap().file_name()).collect();
        entries.retain(|name| name != "telcoin.pid" && name != partial.file_name().unwrap());
        assert!(entries.is_empty(), "nothing else is made in the datadir: {entries:?}");
    }

    /// `db load-state` never migrates the reth database: on a build whose open first moves an MDBX
    /// database onto tn-lmdb, a datadir holding `db/mdbx.dat` is refused before anything opens it
    /// (`tn_reth::refuse_pending_migration`, the first check after the datadir lock), and the file
    /// is left as it was. The MDBX build's open never migrates, so there the run fails later (here
    /// on the absent config) and nothing opens the planted file either.
    #[test]
    fn db_load_state_never_migrates_the_reth_database() {
        use tn_config::TelcoinDirs as _;
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let db = datadir.reth_db_path();
        fs::create_dir_all(&db).unwrap();
        fs::write(db.join("mdbx.dat"), b"an MDBX database").unwrap();

        let load = || {
            super::DbLoadStateArgs {
                pack: dir.path().join("bundle"),
                chain: None,
                allow_faucet_on_chain: false,
                verify_only: false,
            }
            .execute(datadir.clone())
        };
        let err = load().expect_err("no bundle, and on tn-lmdb an MDBX database");
        let msg = format!("{err:#}");
        let migrating_build = tn_reth::refuse_pending_migration(&db).is_err();
        assert_eq!(msg.contains("never migrates its reth database"), migrating_build, "{msg}");
        assert_eq!(fs::read(db.join("mdbx.dat")).unwrap(), b"an MDBX database", "mdbx.dat kept");
        let entries: Vec<_> = fs::read_dir(&db).unwrap().map(|e| e.unwrap().file_name()).collect();
        assert_eq!(entries, ["mdbx.dat"], "nothing else is made in the reth database directory");

        // A migration stopped after it removed MDBX's files, before its marker: the emptied temp
        // directory beside `tn-lmdb.dat`. The node's next start finishes it, so a migrating
        // build refuses it the same way, and leaves it as it is.
        fs::remove_file(db.join("mdbx.dat")).unwrap();
        fs::write(db.join("tn-lmdb.dat"), b"a tn-lmdb database").unwrap();
        fs::create_dir(db.join("tn-lmdb-migrating")).unwrap();
        let err = load().expect_err("no bundle, and on tn-lmdb an unfinished migration");
        let msg = format!("{err:#}");
        assert_eq!(msg.contains("never migrates its reth database"), migrating_build, "{msg}");
        assert_eq!(msg.contains("unfinished MDBX to tn-lmdb migration"), migrating_build, "{msg}");
        let mut entries: Vec<_> =
            fs::read_dir(&db).unwrap().map(|e| e.unwrap().file_name()).collect();
        entries.sort();
        assert_eq!(entries, ["tn-lmdb-migrating", "tn-lmdb.dat"], "left as it was");
    }

    /// `db migrate-execution` refuses while a node holds the datadir lock, and releases the lock
    /// on exit. A build that runs reth on MDBX refuses before it opens anything; the tn-lmdb build
    /// finds nothing to migrate in a datadir without a reth database, and creates none.
    #[test]
    fn db_migrate_execution_takes_the_datadir_lock_and_refuses_on_the_mdbx_build() {
        use tn_config::{PidLock, TelcoinDirs as _};
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let migrate =
            || super::DbMigrateExecutionArgs { db: Default::default() }.execute(datadir.clone());

        let held = PidLock::acquire(&datadir).expect("acquire datadir lock");
        let err = format!("{:#}", migrate().expect_err("a node holds the datadir"));
        assert!(err.contains("another telcoin process"), "unexpected error: {err}");

        drop(held);
        let run = migrate();
        if tn_reth::BACKEND == "MDBX" {
            let err = format!("{:#}", run.expect_err("the MDBX build never migrates"));
            assert!(err.contains("build without the `mdbx` feature"), "unexpected error: {err}");
        } else {
            run.expect("nothing to migrate");
        }
        assert!(!datadir.reth_db_path().exists(), "no reth database is created");
        drop(PidLock::acquire(&datadir).expect("migrate-execution must release the lock on exit"));
    }

    /// `db migrate-execution` refuses a datadir an unfinished `db load-state` left, with the node's
    /// own message, and leaves the marker; once the restore is finished it runs.
    #[test]
    fn db_migrate_execution_refuses_an_unfinished_load_state() {
        use tn_config::TelcoinDirs as _;
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        super::load_state_marker::write(&datadir, &[]).unwrap();
        let node = format!("{:#}", super::refuse_interrupted_load_state(&datadir).unwrap_err());
        let migrate =
            || super::DbMigrateExecutionArgs { db: Default::default() }.execute(datadir.clone());

        let err = format!("{:#}", migrate().expect_err("an unfinished load-state"));
        assert_eq!(err, node, "the node's refusal");
        assert!(super::load_state_marker::present(&datadir).unwrap(), "the marker stays");
        assert!(!datadir.reth_db_path().exists(), "nothing is migrated or created");

        super::load_state_marker::remove(&datadir).unwrap();
        let run = migrate();
        if tn_reth::BACKEND == "MDBX" {
            let err = format!("{:#}", run.expect_err("the MDBX build never migrates"));
            assert!(err.contains("build without the `mdbx` feature"), "unexpected error: {err}");
        } else {
            run.expect("nothing to migrate");
        }
    }

    /// `db reset-execution` prints its report on stdout and its warnings (a linked entry, too
    /// little free space) on stderr, as the other `db` commands do.
    #[test]
    fn db_reset_execution_warns_on_stderr() {
        use std::path::PathBuf;
        let plan = super::reset_execution::ResetPlan {
            moves: vec![PathBuf::from("db"), PathBuf::from("static_files")],
            target: PathBuf::from("/datadir/execution-reset-20261114T000000Z"),
            resumes: None,
            moved_bytes: 2 << 30,
            available_bytes: Some(1 << 30),
            links: vec![(PathBuf::from("db"), PathBuf::from("/elsewhere/db"))],
            unchecked: vec![(2, "this node holds no record of epoch 2".to_owned())],
        };
        for force in [false, true] {
            let args = super::DbResetExecutionArgs { force, for_swap: false };
            let (mut out, mut warn) = (Vec::new(), Vec::new());
            args.report(Path::new("/datadir"), &plan, &mut out, &mut warn).unwrap();
            let (out, warn) = (String::from_utf8(out).unwrap(), String::from_utf8(warn).unwrap());
            assert!(!out.contains("warning"), "the report holds no warning: {out}");
            assert!(out.contains("db, static_files") && out.contains("free"), "{out}");
            let warnings: Vec<_> = warn.lines().collect();
            assert_eq!(warnings.len(), 3, "{warn}");
            assert!(warnings[0].starts_with("warning: db is a link to /elsewhere/db"), "{warn}");
            assert!(
                warnings[1].starts_with("warning: the pack of epoch 2 was not checked"),
                "{warn}"
            );
            assert!(warnings[2].starts_with("warning: less is free"), "{warn}");
        }
    }

    /// `db migrate-execution` takes the node's `--db.*` flags.
    #[test]
    fn parse_db_migrate_execution_subcommand() {
        let cli = Cli::<NoArgs>::try_parse_args_from([
            "tn",
            "db",
            "migrate-execution",
            "--db.page-size",
            "8192",
        ])
        .expect("parsed");
        let Commands::Db(db) = cli.command else {
            panic!("expected the db subcommand");
        };
        let super::DbSubcommand::MigrateExecution(args) = db.command else {
            panic!("expected migrate-execution");
        };
        assert_eq!(args.db.page_size, Some(8192));
    }

    /// `db stats` prints the static files before it reads the tables: a datadir whose tables
    /// cannot be read (here there is no reth database) still reports them.
    #[test]
    fn db_stats_prints_the_static_files_before_the_tables() {
        let dir = tempfile::tempdir().unwrap();
        let mut out = Vec::new();
        let datadir = dir.path().to_path_buf();
        let err = super::print_stats(&datadir, &mut out).expect_err("no reth database");
        let printed = String::from_utf8(out).unwrap();
        assert!(printed.contains("(no static files directory found at"), "{printed}");
        assert!(!format!("{err:#}").contains("static files"), "fails on the tables: {err:#}");
    }

    /// `db stats` prints the datadir's storage format, as its reth database's marker records it:
    /// its layout and whether it stores each transaction inline or as a position in the consensus
    /// packs, the start log line's `tx_bodies`; a datadir from before the marker is named so.
    #[test]
    fn db_stats_prints_the_storage_format() {
        use tn_config::TelcoinDirs as _;
        use tn_reth::{DatadirFormat, RethChainSpec, StorageLayout, TxBodies};
        let chain: std::sync::Arc<RethChainSpec> =
            std::sync::Arc::new(tn_types::test_genesis().into());
        let mut formats =
            vec![DatadirFormat { layout: StorageLayout::V1, tx_bodies: TxBodies::Inline }];
        if StorageLayout::V2.is_supported() {
            formats.push(DatadirFormat { layout: StorageLayout::V2, tx_bodies: TxBodies::Inline });
            formats
                .push(DatadirFormat { layout: StorageLayout::V2, tx_bodies: TxBodies::Pointers });
        }
        for format in formats {
            let dir = tempfile::tempdir().unwrap();
            let datadir = dir.path().to_path_buf();
            {
                // the env's tasks run on this runtime, which its end stops with them
                let runtime = tokio::runtime::Runtime::new().unwrap();
                let _entered = runtime.enter();
                let task_manager = tn_types::TaskManager::new("db stats test");
                let _env = tn_reth::RethEnv::new_for_temp_chain_with_format(
                    chain.clone(),
                    datadir.reth_db_path(),
                    &task_manager,
                    format,
                )
                .unwrap();
            }
            let mut out = Vec::new();
            super::print_stats(&datadir, &mut out).unwrap();
            let printed = String::from_utf8(out).unwrap();
            let line = match format.tx_bodies {
                TxBodies::Pointers => format!(
                    "storage format: layout {}, transactions by position (tx_bodies=pointers)",
                    format.layout
                ),
                TxBodies::Inline => format!(
                    "storage format: layout {}, transactions inline (tx_bodies=inline)",
                    format.layout
                ),
            };
            assert!(printed.contains(&line), "{format}: {printed}");
        }
        assert!(super::storage_format_line(None).contains("no marker"));
    }

    /// `db stats` holds the datadir lock only when the reth database cannot be read beside a
    /// running node: then it refuses while a node holds the lock, and releases the lock on exit.
    /// Otherwise it reads without the lock (here it fails on the absent database instead).
    #[test]
    fn db_stats_takes_the_datadir_lock_only_when_the_node_must_be_stopped() {
        use tn_config::PidLock;
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let stats =
            || super::DbCommand { command: super::DbSubcommand::Stats }.execute(datadir.clone());

        let held = PidLock::acquire(&datadir).expect("acquire datadir lock");
        let err = format!("{:#}", stats().expect_err("no reth database"));
        let refused = err.contains("another telcoin process");
        assert_eq!(refused, tn_reth::DB_TABLE_STATS_NEEDS_STOPPED_NODE, "unexpected error: {err}");

        drop(held);
        let err = format!("{:#}", stats().expect_err("no reth database"));
        assert!(!err.contains("another telcoin process"), "unexpected error: {err}");
        drop(PidLock::acquire(&datadir).expect("stats must release the lock on exit"));
    }

    /// `db check` holds the datadir lock as `db stats` does, and renders a report's figures.
    #[test]
    fn db_check_takes_the_datadir_lock_only_when_the_node_must_be_stopped() {
        use tn_config::PidLock;
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let check =
            || super::DbCommand { command: super::DbSubcommand::Check }.execute(datadir.clone());

        let held = PidLock::acquire(&datadir).expect("acquire datadir lock");
        let err = format!("{:#}", check().expect_err("no reth database"));
        let refused = err.contains("another telcoin process");
        assert_eq!(refused, tn_reth::DB_CHECK_NEEDS_STOPPED_NODE, "unexpected error: {err}");

        drop(held);
        let err = format!("{:#}", check().expect_err("no reth database"));
        assert!(!err.contains("another telcoin process"), "unexpected error: {err}");
        drop(PidLock::acquire(&datadir).expect("check must release the lock on exit"));

        let report = tn_reth::DbCheckReport {
            txn_id: 7,
            page_count: 12,
            catalog_pages: 1,
            table_pages: 6,
            free_tree_pages: 1,
            free_pages: 2,
            tables: vec![tn_reth::DbTableCheck {
                name: "Headers".to_string(),
                entries: 500,
                pages: 6,
                height: 2,
            }],
        };
        let summary = check_summary(&report);
        assert!(summary.contains("txn 7") && summary.contains("12 pages"), "{summary}");
        let table = check_table(&report).to_string();
        assert!(table.contains("Headers") && table.contains("500"), "{table}");
    }

    #[test]
    fn static_files_summary_table_renders_segment_breakdown() {
        let table = static_files_summary_table(&[super::StaticFileSegmentStats {
            segment: "headers".to_string(),
            block_range: "0..=9".to_string(),
            tx_range: "N/A".to_string(),
            total_size: 10,
        }]);

        let rendered = table.to_string();
        assert!(rendered.contains("Segment"), "missing segment header: {rendered}");
        assert!(rendered.contains("headers"), "missing segment name: {rendered}");
        assert!(rendered.contains("0..=9"), "missing block range: {rendered}");
        assert!(rendered.contains("Total"), "missing total row: {rendered}");
    }

    #[test]
    fn global_datadir_parses_between_db_and_stats() {
        // `--datadir` is a global flag, so clap accepts it between `db` and the subcommand (the
        // reth-style invocation) and captures it on the top-level Cli — no per-subcommand flag
        // is needed.
        let cli = Cli::<NoArgs>::try_parse_args_from(["tn", "db", "--datadir", "/tmp/x", "stats"])
            .expect("cli parsed");
        assert_eq!(cli.datadir.as_deref(), Some(Path::new("/tmp/x")));
        let Commands::Db(_) = cli.command else {
            panic!("expected the db subcommand");
        };
    }

    #[test]
    fn file_len_if_exists_returns_zero_for_missing_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let existing_path = temp_dir.path().join("present.bin");
        fs::write(&existing_path, [1_u8, 2, 3, 4]).unwrap();

        assert_eq!(file_len_if_exists(&existing_path).unwrap(), 4);
        assert_eq!(file_len_if_exists(&temp_dir.path().join("missing.bin")).unwrap(), 0);
    }

    #[test]
    fn parse_db_validate_subcommand() {
        let cli = Cli::<NoArgs>::try_parse_args_from(["tn", "db", "validate", "/tmp/epoch-3"])
            .expect("cli parsed");
        let Commands::Db(_) = cli.command else {
            panic!("expected the db subcommand");
        };
    }

    /// A pack whose epoch meta is torn with nothing behind it holds no committed data, but both
    /// open doors refuse it and `db repair` reports it unrepairable, so `db validate` must fail
    /// (exit non-zero) rather than report a self-healing shape.
    #[test]
    fn db_validate_fails_on_a_torn_epoch_meta() {
        use tn_storage::{
            archive::pack::{Pack, PackCompression, DATA_HEADER_BYTES},
            consensus_pack::{PackRecord, PACK_VERSION},
        };
        let dir = tempfile::tempdir().unwrap();
        let epoch_dir = dir.path().join("epoch-0");
        fs::create_dir_all(&epoch_dir).unwrap();
        let data_file = epoch_dir.join(super::DATA_NAME);
        // A header-only pack, then an unclean tail: a meta size prefix claiming more bytes than
        // follow it.
        drop(
            Pack::<PackRecord>::open(&data_file, 0, false, PackCompression::ZStd, PACK_VERSION)
                .expect("create pack"),
        );
        let mut bytes = fs::read(&data_file).unwrap();
        bytes.truncate(DATA_HEADER_BYTES);
        bytes.extend_from_slice(&100u32.to_le_bytes());
        bytes.extend_from_slice(&[0xAB; 10]);
        fs::write(&data_file, &bytes).unwrap();

        let args = super::DbValidateArgs { path: Some(epoch_dir), epoch: None, all: false };
        assert!(
            args.execute(&dir.path().to_path_buf()).is_err(),
            "a torn epoch meta must fail validation"
        );
    }

    /// A legacy v0 (batches-first) pack is only ever read by its migration to v2, so `db validate`
    /// reports a dry run of that migration: success for one that migrates, failure (exit non-zero)
    /// for one the migration refuses.
    #[test]
    fn db_validate_judges_a_v0_pack_by_its_migration() {
        use tn_storage::{
            archive::pack::{Pack, PackCompression},
            consensus_pack::{EpochMeta, PackRecord},
        };
        let dir = tempfile::tempdir().unwrap();
        let epoch_dir = dir.path().join("epoch-0");
        fs::create_dir_all(&epoch_dir).unwrap();
        let data_file = epoch_dir.join(super::DATA_NAME);
        let write_v0 = |records: &[PackRecord]| {
            let _ = fs::remove_file(&data_file);
            let mut pack =
                Pack::<PackRecord>::open(&data_file, 0, false, PackCompression::ZStd, 0).unwrap();
            for record in records {
                pack.append(record).unwrap();
            }
            pack.commit().unwrap();
        };
        let validate = || {
            let mut out = Vec::new();
            let result =
                super::DbValidateArgs { path: Some(epoch_dir.clone()), epoch: None, all: false }
                    .run(&dir.path().to_path_buf(), &mut out);
            (result, String::from_utf8(out).unwrap())
        };

        // The meta's committee must decode (a real committee of more than one authority).
        let mut committee = tn_types::CommitteeBuilder::new(0);
        for (i, signer) in test_signers(40, 4).iter().enumerate() {
            committee.add_authority(signer.public_key(), tn_types::Address::repeat_byte(i as u8));
        }
        let meta =
            PackRecord::EpochMeta(EpochMeta { committee: committee.build(), ..Default::default() });
        write_v0(std::slice::from_ref(&meta));
        assert_eq!(super::legacy_migration_dry_run(&data_file, 0), Ok(0));
        let (result, report) = validate();
        assert!(result.is_ok(), "a v0 pack that migrates cleanly validates: {report}");
        // only `db migrate` converts it: the node's transaction reads of it fail until then
        assert!(report.contains("`telcoin-network db migrate --force` converts it"), "{report}");
        assert!(report.contains("reads of its transactions by position fail"), "{report}");
        assert!(!report.contains("when it opens or reads"), "{report}");

        // A batch with no consensus header after it belongs to no output: the migration refuses.
        write_v0(&[meta, PackRecord::Batch(tn_types::Batch::default())]);
        assert!(super::legacy_migration_dry_run(&data_file, 0).is_err());
        assert!(validate().0.is_err(), "a v0 pack the migration refuses fails validation");
    }

    #[test]
    fn parse_db_load_state_subcommand() {
        let cli = Cli::<NoArgs>::try_parse_args_from(["tn", "db", "load-state", "/tmp/epoch-3"])
            .expect("cli parsed");
        let Commands::Db(_) = cli.command else {
            panic!("expected the db subcommand");
        };
    }

    #[test]
    fn scaffold_window_orders_and_drops_genesis() {
        use tn_types::ExecHeader;
        let header = |number| ExecHeader { number, ..Default::default() };
        // out of order and including genesis (block 0)
        let headers = vec![header(3), header(1), header(0), header(2)];
        let numbers: Vec<u64> = super::scaffold_window(&headers).iter().map(|h| h.number).collect();
        assert_eq!(numbers, vec![1, 2, 3], "ascending, contiguous, genesis dropped");
    }

    /// Write a bare `epoch_records` pack file (an `epochs.pack`, no sidecar index) holding a
    /// contiguous run of records `0..=last_epoch`, mirroring the file an export bundle carries.
    /// Returns the path to that file.
    fn write_records_bundle(dir: &Path, last_epoch: u32) -> std::path::PathBuf {
        use tn_storage::epoch_records::{EpochRecordDb, RECORDS_NAME};
        use tn_types::EpochRecord;
        let rt = tokio::runtime::Builder::new_current_thread().build().expect("runtime");
        rt.block_on(async {
            let db = EpochRecordDb::open(dir).expect("open epoch records db");
            for epoch in 0..=last_epoch {
                db.save_record(EpochRecord { epoch, ..Default::default() })
                    .await
                    .expect("save record");
            }
            db.persist().await.expect("persist records");
        });
        dir.join(RECORDS_NAME)
    }

    #[test]
    fn reject_state_only_bundle() {
        // A state-only pack carries none of the three consensus files, so it cannot resume.
        let dir = tempfile::tempdir().unwrap();
        let err = super::reject_non_resumable_bundle(
            &dir.path().join("consensus_data"),
            &dir.path().join("epoch_records"),
            &dir.path().join("epoch_certs"),
        )
        .expect_err("state-only pack must be refused");
        assert!(
            err.to_string().contains("state-only pack cannot produce a resumable node"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn reject_partial_bundle() {
        // Some-but-not-all of the three consensus files present is a version/corruption mismatch.
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("consensus_data"), b"x").unwrap();
        fs::write(dir.path().join("epoch_records"), b"x").unwrap();
        // epoch_certs intentionally absent
        let err = super::reject_non_resumable_bundle(
            &dir.path().join("consensus_data"),
            &dir.path().join("epoch_records"),
            &dir.path().join("epoch_certs"),
        )
        .expect_err("partial bundle must be refused");
        assert!(err.to_string().contains("incomplete export bundle"), "unexpected error: {err}");
    }

    #[test]
    fn reject_epoch_0_bundle() {
        // A complete bundle whose latest record is epoch 0 cannot rebuild its consensus pack, so it
        // is refused even though all three files are present.
        let bundle = tempfile::tempdir().unwrap();
        let records_src = tempfile::tempdir().unwrap();
        let records_file = write_records_bundle(records_src.path(), 0);
        fs::copy(&records_file, bundle.path().join("epoch_records")).unwrap();
        fs::write(bundle.path().join("consensus_data"), b"x").unwrap();
        fs::write(bundle.path().join("epoch_certs"), b"x").unwrap();

        let err = super::reject_non_resumable_bundle(
            &bundle.path().join("consensus_data"),
            &bundle.path().join("epoch_records"),
            &bundle.path().join("epoch_certs"),
        )
        .expect_err("epoch-0 bundle must be refused");
        assert!(
            err.to_string().contains("epoch-0 bundle cannot produce a resumable node"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn accept_complete_resumable_bundle() {
        // Positive control: a complete bundle whose records end at epoch >= 1 passes the up-front
        // classification, proving the refusal is specific rather than a blanket reject.
        let bundle = tempfile::tempdir().unwrap();
        let records_src = tempfile::tempdir().unwrap();
        let records_file = write_records_bundle(records_src.path(), 2);
        fs::copy(&records_file, bundle.path().join("epoch_records")).unwrap();
        fs::write(bundle.path().join("consensus_data"), b"x").unwrap();
        fs::write(bundle.path().join("epoch_certs"), b"x").unwrap();

        super::reject_non_resumable_bundle(
            &bundle.path().join("consensus_data"),
            &bundle.path().join("epoch_records"),
            &bundle.path().join("epoch_certs"),
        )
        .expect("complete epoch>=1 bundle must be accepted");
    }

    #[test]
    fn reject_state_pack_final_state_mismatch() {
        // The exec-state pack must name the same final state as the certified tip record. A pack
        // whose meta disagrees (e.g. state_data and epoch_records copied from different exports) is
        // refused before any datadir write.
        use tn_storage::exec_state_pack::ExecStatePackWriter;
        use tn_types::{BlockNumHash, EpochRecord, ExecHeader, B256};
        let dir = tempfile::tempdir().unwrap();
        let root = B256::from([7u8; 32]);
        let snapshot = ExecHeader { number: 1, state_root: root, ..Default::default() };
        ExecStatePackWriter::create(dir.path(), root, std::slice::from_ref(&snapshot))
            .expect("create pack")
            .finish()
            .expect("finish pack");
        // Record names a different block number than the pack's meta (block 1), so it cannot match
        // regardless of hash.
        let record = EpochRecord {
            epoch: 3,
            final_state: BlockNumHash::new(6, B256::from([1u8; 32])),
            ..Default::default()
        };
        let err = super::check_state_pack_matches_record(dir.path(), &record)
            .expect_err("mismatched final state must be refused");
        assert!(
            err.to_string().contains("does not match certified epoch-3 record final_state"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn accept_state_pack_final_state_match() {
        // Positive control: when the pack's meta equals the record's final_state the binding check
        // passes, proving the refusal above is specific rather than a blanket reject.
        use tn_storage::exec_state_pack::{ExecStatePackReader, ExecStatePackWriter};
        use tn_types::{BlockNumHash, EpochRecord, ExecHeader, B256};
        let dir = tempfile::tempdir().unwrap();
        let root = B256::from([7u8; 32]);
        let snapshot = ExecHeader { number: 1, state_root: root, ..Default::default() };
        ExecStatePackWriter::create(dir.path(), root, std::slice::from_ref(&snapshot))
            .expect("create pack")
            .finish()
            .expect("finish pack");
        // Read the pack's own meta so the record's final_state matches it exactly.
        let meta_final = {
            let reader = ExecStatePackReader::open(dir.path()).expect("open pack");
            BlockNumHash::new(reader.meta().block_number, reader.meta().block_hash)
        };
        let record = EpochRecord { epoch: 3, final_state: meta_final, ..Default::default() };
        super::check_state_pack_matches_record(dir.path(), &record)
            .expect("matching final state must be accepted");
    }

    #[test]
    fn clean_created_chain_data_removes_only_created_chain_dirs() {
        // A failed import must remove only the chain-data dirs it created — never a pre-existing
        // node's data, and never the operator's irreplaceable keys/config (finding #7).
        use std::{collections::HashSet, path::PathBuf};
        let datadir = tempfile::tempdir().unwrap();
        let d = datadir.path();
        for sub in ["db", "static_files", "consensus-db", "node-keys", "genesis"] {
            fs::create_dir_all(d.join(sub)).unwrap();
        }
        fs::write(d.join("node-info.yaml"), b"identity").unwrap();
        fs::write(d.join("node-keys").join("bls.key"), b"secret").unwrap();

        // `db` was present before the import (simulating a real node's data), so it must survive;
        // the import created `static_files` and `consensus-db`.
        let preexisting: HashSet<PathBuf> = [d.join("db")].into_iter().collect();
        assert!(super::clean_created_chain_data(d, &preexisting), "no restore marker: back");

        // Chain-data dirs the import created are removed:
        assert!(!d.join("static_files").exists(), "created static_files must be removed");
        assert!(!d.join("consensus-db").exists(), "created consensus-db must be removed");
        // Pre-existing data is never removed:
        assert!(d.join("db").exists(), "pre-existing db must be preserved");
        // Keys and config are never touched:
        assert!(d.join("node-keys").join("bls.key").exists(), "node keys must be preserved");
        assert!(d.join("node-info.yaml").exists(), "node-info.yaml must be preserved");
        assert!(d.join("genesis").exists(), "genesis dir must be preserved");
    }

    /// The failed import's cleanup removes the floor marker and the restore's marker only when the
    /// import wrote them (its marker is there) and created every chain-data dir. Without its
    /// marker the import stopped at the freshness check, and a floor marker is a restored node's.
    /// Beside a pre-existing chain-data dir it may have written into, both markers stay, so a node
    /// refuses the datadir and a rerun names what to remove.
    #[test]
    fn clean_created_chain_data_removes_the_markers_only_when_they_are_its_own() {
        use std::{collections::HashSet, path::PathBuf};
        let floor = |d: &Path| tn_reth::RethEnv::restored_state_floor_marker(d);

        // refused at the freshness check: a restored node's db, static files and floor
        let datadir = tempfile::tempdir().unwrap();
        let d = datadir.path();
        for dir in super::chain_data_dirs(d) {
            fs::create_dir_all(dir).unwrap();
        }
        fs::write(floor(d), b"42\n").unwrap();
        let preexisting: HashSet<PathBuf> = super::chain_data_dirs(d).into_iter().collect();
        assert!(super::clean_created_chain_data(d, &preexisting));
        assert!(floor(d).exists(), "a restored node's floor marker stays");

        // failed after the freshness check, in a datadir it created all chain data in
        let datadir = tempfile::tempdir().unwrap();
        let d = datadir.path();
        let created = super::chain_data_dirs(d);
        for dir in &created {
            fs::create_dir_all(dir).unwrap();
        }
        super::load_state_marker::write(d, &created).unwrap();
        fs::write(floor(d), b"42\n").unwrap();
        assert!(super::clean_created_chain_data(d, &HashSet::new()));
        assert!(!floor(d).exists(), "its floor marker goes");
        assert!(!super::load_state_marker::present(d).unwrap(), "its marker goes");
        super::refuse_interrupted_load_state(d).unwrap();

        // failed after the freshness check, beside a db that was there before it
        let datadir = tempfile::tempdir().unwrap();
        let d = datadir.path();
        for dir in super::chain_data_dirs(d) {
            fs::create_dir_all(dir).unwrap();
        }
        let [db, static_files, consensus] = super::chain_data_dirs(d);
        super::load_state_marker::write(d, &[static_files.clone(), consensus.clone()]).unwrap();
        fs::write(floor(d), b"42\n").unwrap();
        let preexisting: HashSet<PathBuf> = [db.clone()].into_iter().collect();
        assert!(!super::clean_created_chain_data(d, &preexisting));
        assert!(db.exists() && !static_files.exists() && !consensus.exists());
        assert!(floor(d).exists(), "the floor marker stays beside the restored db");
        let err = super::refuse_interrupted_load_state(d).expect_err("a node refuses the datadir");
        assert!(err.to_string().contains("did not finish"), "{err}");
    }

    // --- import verification (`verify_and_save_epoch_records`) ---
    //
    // These drive the per-record verify/save loop directly (skipping the consensus-pack stream
    // import, which needs a real `consensus_data` file), exercising the change that a tip epoch >=
    // 1 without a cert is now rejected rather than stored unverified.

    use rand::{rngs::StdRng, SeedableRng as _};
    use roaring::RoaringBitmap;
    use tempfile::TempDir;
    use tn_storage::epoch_records::EpochRecordDb;
    use tn_types::{
        BlsAggregateSignature, BlsKeypair, BlsPublicKey, BlsSignature, BlsSigner, EpochCertificate,
        EpochDigest, EpochRecord, Signer as _,
    };

    /// Minimal [`BlsSigner`] wrapper around a keypair for building test certs.
    #[derive(Clone)]
    struct TestSigner(std::sync::Arc<BlsKeypair>);

    impl BlsSigner for TestSigner {
        fn request_signature_direct(&self, msg: &[u8]) -> BlsSignature {
            self.0.sign(msg)
        }
        fn public_key(&self) -> BlsPublicKey {
            *self.0.public()
        }
    }

    /// Build a record for `epoch` (committee = `next_committee` = the signers' keys) and a
    /// super-quorum certificate over it, chaining to `parent_hash`.
    fn signed_pair(
        epoch: u32,
        signers: &[TestSigner],
        parent_hash: EpochDigest,
    ) -> (EpochRecord, EpochCertificate) {
        let committee: Vec<BlsPublicKey> = signers.iter().map(|s| s.public_key()).collect();
        let record = EpochRecord {
            epoch,
            committee: committee.clone(),
            next_committee: committee,
            parent_hash,
            ..Default::default()
        };
        let sigs: Vec<BlsSignature> =
            signers.iter().map(|s| record.sign_vote(s).signature).collect();
        let signature =
            BlsAggregateSignature::aggregate(&sigs, true).expect("aggregate").to_signature();
        let mut signed_authorities = RoaringBitmap::new();
        for i in 0..signers.len() as u32 {
            signed_authorities.push(i);
        }
        let cert = EpochCertificate { epoch_hash: record.digest(), signature, signed_authorities };
        (record, cert)
    }

    /// A complete bundle (a cert for every epoch through the tip) is verified and saved end to end.
    #[tokio::test]
    async fn verify_and_save_accepts_complete_bundle() {
        let dir = TempDir::with_prefix("verify_complete").expect("temp dir");
        let mut rng = StdRng::seed_from_u64(1);
        let signers: Vec<TestSigner> = (0..4)
            .map(|_| TestSigner(std::sync::Arc::new(BlsKeypair::generate(&mut rng))))
            .collect();
        let genesis_keys: std::collections::BTreeSet<BlsPublicKey> =
            signers.iter().map(|s| s.public_key()).collect();

        // Records 0..=2, each with a cert, chained by parent hash.
        let mut records = Vec::new();
        let mut cert_by_hash = HashMap::new();
        let mut parent = EpochDigest::default();
        for epoch in 0..=2u32 {
            let (record, cert) = signed_pair(epoch, &signers, parent);
            parent = record.digest();
            cert_by_hash.insert(cert.epoch_hash, cert);
            records.push(record);
        }

        let db = EpochRecordDb::open(dir.path()).expect("open db");
        super::verify_and_save_epoch_records(&db, genesis_keys, &records, &cert_by_hash)
            .await
            .expect("a complete bundle must verify and save");

        // Every record is stored with its cert.
        for record in &records {
            let cert = db.cert_by_digest(record.digest()).await;
            assert!(cert.is_some(), "epoch {} should have a stored cert", record.epoch);
        }
    }

    /// A tip epoch >= 1 whose cert is absent is now rejected (previously it was stored unverified).
    #[tokio::test]
    async fn verify_and_save_rejects_tip_without_cert() {
        let dir = TempDir::with_prefix("verify_missing_tip").expect("temp dir");
        let mut rng = StdRng::seed_from_u64(2);
        let signers: Vec<TestSigner> = (0..4)
            .map(|_| TestSigner(std::sync::Arc::new(BlsKeypair::generate(&mut rng))))
            .collect();
        let genesis_keys: std::collections::BTreeSet<BlsPublicKey> =
            signers.iter().map(|s| s.public_key()).collect();

        // Records 0..=2, but drop the tip (epoch 2) cert to model a stale/incomplete bundle.
        let mut records = Vec::new();
        let mut cert_by_hash = HashMap::new();
        let mut parent = EpochDigest::default();
        for epoch in 0..=2u32 {
            let (record, cert) = signed_pair(epoch, &signers, parent);
            parent = record.digest();
            if epoch != 2 {
                cert_by_hash.insert(cert.epoch_hash, cert);
            }
            records.push(record);
        }

        let db = EpochRecordDb::open(dir.path()).expect("open db");
        let err = super::verify_and_save_epoch_records(&db, genesis_keys, &records, &cert_by_hash)
            .await
            .expect_err("a tip epoch without a cert must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("epoch 2 record has no certificate in the bundle"),
            "unexpected error: {msg}"
        );
    }

    /// Epoch 0 must carry a cert like every other epoch: a bundle whose epoch-0 record has no cert
    /// is rejected, even when every later epoch carries one.
    #[tokio::test]
    async fn verify_and_save_rejects_genesis_without_cert() {
        let dir = TempDir::with_prefix("verify_genesis_no_cert").expect("temp dir");
        let mut rng = StdRng::seed_from_u64(3);
        let signers: Vec<TestSigner> = (0..4)
            .map(|_| TestSigner(std::sync::Arc::new(BlsKeypair::generate(&mut rng))))
            .collect();
        let genesis_keys: std::collections::BTreeSet<BlsPublicKey> =
            signers.iter().map(|s| s.public_key()).collect();

        // Epoch 0 without a cert; epochs 1 and 2 with certs.
        let mut records = Vec::new();
        let mut cert_by_hash = HashMap::new();
        let mut parent = EpochDigest::default();
        for epoch in 0..=2u32 {
            let (record, cert) = signed_pair(epoch, &signers, parent);
            parent = record.digest();
            if epoch != 0 {
                cert_by_hash.insert(cert.epoch_hash, cert);
            }
            records.push(record);
        }

        let db = EpochRecordDb::open(dir.path()).expect("open db");
        let err = super::verify_and_save_epoch_records(&db, genesis_keys, &records, &cert_by_hash)
            .await
            .expect_err("epoch 0 without a cert must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("epoch 0 record has no certificate in the bundle"),
            "unexpected error: {msg}"
        );
    }

    /// A bundle whose records chain from a DIFFERENT genesis committee than the local one (the
    /// trust root loaded from `--chain`) is rejected: a bundle from the wrong chain cannot be
    /// imported. Epoch 0 carries a cert (real bundles do — it is aggregated at epoch 1's
    /// start), so it goes through the with-cert path and `validate_downloaded_record` finds its
    /// committee incompatible with the seeded local genesis committee.
    #[tokio::test]
    async fn verify_and_save_rejects_wrong_genesis_committee() {
        let dir = TempDir::with_prefix("verify_wrong_genesis").expect("temp dir");
        let mut rng = StdRng::seed_from_u64(4);
        // The bundle's records are chained from committee A...
        let signers_a: Vec<TestSigner> = (0..4)
            .map(|_| TestSigner(std::sync::Arc::new(BlsKeypair::generate(&mut rng))))
            .collect();
        // ...but the local genesis committee (the trust root) is a different set B.
        let signers_b: Vec<TestSigner> = (0..4)
            .map(|_| TestSigner(std::sync::Arc::new(BlsKeypair::generate(&mut rng))))
            .collect();
        let genesis_keys_b: std::collections::BTreeSet<BlsPublicKey> =
            signers_b.iter().map(|s| s.public_key()).collect();

        // Records 0..=2 chained from committee A, each with a cert.
        let mut records = Vec::new();
        let mut cert_by_hash = HashMap::new();
        let mut parent = EpochDigest::default();
        for epoch in 0..=2u32 {
            let (record, cert) = signed_pair(epoch, &signers_a, parent);
            parent = record.digest();
            cert_by_hash.insert(cert.epoch_hash, cert);
            records.push(record);
        }

        let db = EpochRecordDb::open(dir.path()).expect("open db");
        let err =
            super::verify_and_save_epoch_records(&db, genesis_keys_b, &records, &cert_by_hash)
                .await
                .expect_err("a bundle from a different genesis committee must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("epoch 0 record failed certificate verification"),
            "unexpected error: {msg}"
        );
    }

    // --- pre-import chain verification (`verify_record_chain_in_memory`) ---
    //
    // These pin the ordering: the whole certificate chain is walked before the datadir is touched,
    // so a bad bundle is refused without first paying for the multi-GB state import. The walk takes
    // no path and opens no database, which is what lets it run that early.

    /// `count` deterministic test signers derived from `seed`.
    fn test_signers(seed: u64, count: usize) -> Vec<TestSigner> {
        let mut rng = StdRng::seed_from_u64(seed);
        (0..count)
            .map(|_| TestSigner(std::sync::Arc::new(BlsKeypair::generate(&mut rng))))
            .collect()
    }

    /// The BLS keys of `signers`, in the shape a genesis committee reaches the walk.
    fn keys_of(signers: &[TestSigner]) -> std::collections::BTreeSet<BlsPublicKey> {
        signers.iter().map(|s| s.public_key()).collect()
    }

    /// A super-quorum certificate over `record`'s digest produced by `signers` — which need not be
    /// the record's own committee, so this doubles as the forged-certificate builder.
    fn cert_over(record: &EpochRecord, signers: &[TestSigner]) -> EpochCertificate {
        let sigs: Vec<BlsSignature> =
            signers.iter().map(|s| record.sign_vote(s).signature).collect();
        let signature =
            BlsAggregateSignature::aggregate(&sigs, true).expect("aggregate").to_signature();
        let signed_authorities: RoaringBitmap =
            (0..signers.len()).filter_map(|i| u32::try_from(i).ok()).collect();
        EpochCertificate { epoch_hash: record.digest(), signature, signed_authorities }
    }

    /// [`signed_pair`] with an explicit `final_state` — the field that binds a bundle's tip record
    /// to its exec-state pack.
    fn signed_pair_with_final_state(
        epoch: u32,
        signers: &[TestSigner],
        parent_hash: EpochDigest,
        final_state: tn_types::BlockNumHash,
    ) -> (EpochRecord, EpochCertificate) {
        let committee: Vec<BlsPublicKey> = signers.iter().map(|s| s.public_key()).collect();
        let record = EpochRecord {
            epoch,
            committee: committee.clone(),
            next_committee: committee,
            parent_hash,
            final_state,
            ..Default::default()
        };
        let cert = cert_over(&record, signers);
        (record, cert)
    }

    /// A correctly chained, fully certified run of records `0..=last_epoch` signed by `signers`,
    /// with the digest-keyed certificate index the walk consumes. Only the tip carries
    /// `tip_final_state`; the earlier records keep the default.
    fn signed_chain(
        last_epoch: u32,
        signers: &[TestSigner],
        tip_final_state: tn_types::BlockNumHash,
    ) -> (Vec<EpochRecord>, HashMap<EpochDigest, EpochCertificate>) {
        let (records, certs, _) = (0..=last_epoch).fold(
            (Vec::new(), HashMap::new(), EpochDigest::default()),
            |(mut records, mut certs, parent), epoch| {
                let final_state = if epoch == last_epoch {
                    tip_final_state
                } else {
                    tn_types::BlockNumHash::default()
                };
                let (record, cert) =
                    signed_pair_with_final_state(epoch, signers, parent, final_state);
                let next_parent = record.digest();
                certs.insert(cert.epoch_hash, cert);
                records.push(record);
                (records, certs, next_parent)
            },
        );
        (records, certs)
    }

    /// A chain whose committee genuinely rotates: record k is signed by, and declares, committee k,
    /// and hands committee k+1 forward as its `next_committee` (the tip hands its own forward).
    ///
    /// Every other fixture here sets `committee` and `next_committee` to the same value, which
    /// makes the epoch-to-epoch anchor unobservable: a walk that threaded a record's own
    /// committee forward instead of the one it handed on would satisfy all of them. This is the
    /// fixture that tells those two apart.
    fn rotating_chain(
        committees: &[Vec<TestSigner>],
    ) -> (Vec<EpochRecord>, HashMap<EpochDigest, EpochCertificate>) {
        let (records, certs, _) = committees.iter().enumerate().fold(
            (Vec::new(), HashMap::new(), EpochDigest::default()),
            |(mut records, mut certs, parent), (position, signers)| {
                let successors = committees.get(position + 1).unwrap_or(signers);
                let record = EpochRecord {
                    epoch: u32::try_from(position).expect("epoch fits in u32"),
                    committee: signers.iter().map(|s| s.public_key()).collect(),
                    next_committee: successors.iter().map(|s| s.public_key()).collect(),
                    parent_hash: parent,
                    ..Default::default()
                };
                let cert = cert_over(&record, signers);
                let next_parent = record.digest();
                certs.insert(cert.epoch_hash, cert);
                records.push(record);
                (records, certs, next_parent)
            },
        );
        (records, certs)
    }

    /// Write an export bundle's `epoch_records` + `epoch_certs` packs into `dir` through the
    /// records DB — the same writer an export uses — so the files under test have the real
    /// on-disk shape.
    fn write_signed_bundle(
        dir: &Path,
        records: &[EpochRecord],
        certs: &HashMap<EpochDigest, EpochCertificate>,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().build().expect("runtime");
        let db = rt.block_on(async { EpochRecordDb::open(dir).expect("open epoch records db") });
        // One `block_on` per record: the pack appends in epoch order, so these saves must land
        // sequentially rather than being driven concurrently.
        records.iter().for_each(|record| {
            let cert = certs.get(&record.digest()).expect("cert for record").clone();
            rt.block_on(db.save(record.clone(), cert)).expect("save record and cert");
        });
        rt.block_on(db.persist()).expect("persist bundle");
    }

    /// Positive control: a complete, correctly chained bundle verifies and yields its tip record,
    /// proving the refusals below are specific rather than a blanket reject.
    #[test]
    fn verify_chain_accepts_complete_bundle() {
        let signers = test_signers(11, 4);
        let (records, certs) = signed_chain(2, &signers, tn_types::BlockNumHash::default());

        let tip = super::verify_record_chain_in_memory(&keys_of(&signers), &records, &certs)
            .expect("a complete, correctly chained bundle must verify");
        assert_eq!(tip.epoch, 2, "the verified tip must be the bundle's last record");
    }

    /// A forged tip certificate — a super-quorum from a committee that is not the record's — is
    /// refused. Under the old ordering this was caught only after the state import had committed.
    #[test]
    fn verify_chain_rejects_forged_tip_certificate() {
        let signers = test_signers(12, 4);
        let impostors = test_signers(13, 4);
        let (records, certs) = signed_chain(2, &signers, tn_types::BlockNumHash::default());

        // Same digest, so this replaces the tip's real certificate in the index.
        let tip = records.last().expect("chain is non-empty");
        let forged = cert_over(tip, &impostors);
        let certs: HashMap<EpochDigest, EpochCertificate> =
            certs.into_iter().chain(std::iter::once((forged.epoch_hash, forged))).collect();

        let err = super::verify_record_chain_in_memory(&keys_of(&signers), &records, &certs)
            .expect_err("a forged tip certificate must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains("epoch 2 record failed certificate verification"),
            "unexpected: {msg}"
        );
        assert!(msg.contains("super-quorum certificate: false"), "unexpected: {msg}");
    }

    /// A chain whose committee actually rotates verifies: epoch k + 1 is anchored to the committee
    /// epoch k handed forward, not to epoch k's own. Without this the two are the same value in
    /// every fixture, so a walk threading the wrong one would go unnoticed.
    #[test]
    fn verify_chain_accepts_a_rotating_committee() {
        let committees = vec![test_signers(31, 4), test_signers(32, 4), test_signers(33, 4)];
        let (records, certs) = rotating_chain(&committees);
        let genesis_keys = keys_of(committees.first().expect("at least one committee"));

        let tip = super::verify_record_chain_in_memory(&genesis_keys, &records, &certs)
            .expect("a genuinely rotating committee chain must verify");
        assert_eq!(tip.epoch, 2, "the verified tip must be the bundle's last record");
    }

    /// The negative control for rotation: a successor whose committee is not the one its
    /// predecessor handed forward is refused, so the accept above is not just accepting
    /// anything.
    #[test]
    fn verify_chain_rejects_a_successor_outside_the_handed_forward_committee() {
        let committees = vec![test_signers(34, 4), test_signers(35, 4)];
        let (records, certs) = rotating_chain(&committees);
        // Epoch 1 hands its own committee forward, so an epoch-2 record from an unrelated committee
        // is exactly the successor the handoff does not authorise. Its parent link and its own
        // certificate are genuine, so only the committee anchor can refuse it.
        let usurpers = test_signers(36, 4);
        let parent = records.last().expect("chain is non-empty").digest();
        let (spliced, spliced_cert) = signed_pair(2, &usurpers, parent);
        let records: Vec<EpochRecord> =
            records.into_iter().chain(std::iter::once(spliced)).collect();
        let certs: HashMap<EpochDigest, EpochCertificate> = certs
            .into_iter()
            .chain(std::iter::once((spliced_cert.epoch_hash, spliced_cert)))
            .collect();
        let genesis_keys = keys_of(committees.first().expect("at least one committee"));

        let err = super::verify_record_chain_in_memory(&genesis_keys, &records, &certs)
            .expect_err("a successor outside the handed-forward committee must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains("epoch 2 record failed certificate verification"),
            "unexpected: {msg}"
        );
        assert!(msg.contains("committee anchored to local genesis: false"), "unexpected: {msg}");
    }

    /// A bundle chained from a different genesis committee than the local one is refused at epoch
    /// 0 — the trust-root check, now applied before the import rather than after it.
    #[test]
    fn verify_chain_rejects_wrong_genesis_committee() {
        let bundle_signers = test_signers(14, 4);
        let local_signers = test_signers(15, 4);
        let (records, certs) = signed_chain(2, &bundle_signers, tn_types::BlockNumHash::default());

        let err = super::verify_record_chain_in_memory(&keys_of(&local_signers), &records, &certs)
            .expect_err("a bundle from another genesis committee must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains("epoch 0 record failed certificate verification"),
            "unexpected: {msg}"
        );
        assert!(msg.contains("committee anchored to local genesis: false"), "unexpected: {msg}");
    }

    /// Every epoch must carry a certificate; a bundle missing one is refused before the import.
    #[test]
    fn verify_chain_rejects_missing_certificate() {
        let signers = test_signers(16, 4);
        let (records, certs) = signed_chain(2, &signers, tn_types::BlockNumHash::default());
        let tip_digest = records.last().expect("chain is non-empty").digest();
        let certs: HashMap<EpochDigest, EpochCertificate> =
            certs.into_iter().filter(|(digest, _)| *digest != tip_digest).collect();

        let err = super::verify_record_chain_in_memory(&keys_of(&signers), &records, &certs)
            .expect_err("a bundle missing the tip certificate must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains("epoch 2 record has no certificate in the bundle"),
            "unexpected: {msg}"
        );
    }

    /// A record spliced in with a genuine certificate but the wrong parent digest is refused: the
    /// chain link is checked, not just each record in isolation.
    #[test]
    fn verify_chain_rejects_broken_parent_link() {
        let signers = test_signers(17, 4);
        let (records, certs) = signed_chain(1, &signers, tn_types::BlockNumHash::default());
        // Epoch 2 must chain to epoch 1; point it at epoch 0's digest instead. Everything else
        // about the record — its committee, its certificate — is genuine.
        let wrong_parent = records.first().expect("chain is non-empty").digest();
        let (spliced, spliced_cert) = signed_pair(2, &signers, wrong_parent);
        let records: Vec<EpochRecord> =
            records.into_iter().chain(std::iter::once(spliced)).collect();
        let certs: HashMap<EpochDigest, EpochCertificate> = certs
            .into_iter()
            .chain(std::iter::once((spliced_cert.epoch_hash, spliced_cert)))
            .collect();

        let err = super::verify_record_chain_in_memory(&keys_of(&signers), &records, &certs)
            .expect_err("a broken parent link must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains("epoch 2 record failed certificate verification"),
            "unexpected: {msg}"
        );
        assert!(msg.contains("parent link: false"), "unexpected: {msg}");
    }

    /// A gap in the record run is refused with the offending position named, before the import.
    #[test]
    fn verify_chain_rejects_non_contiguous_records() {
        let signers = test_signers(18, 4);
        let (records, certs) = signed_chain(2, &signers, tn_types::BlockNumHash::default());
        let records: Vec<EpochRecord> =
            records.into_iter().filter(|record| record.epoch != 1).collect();

        let err = super::verify_record_chain_in_memory(&keys_of(&signers), &records, &certs)
            .expect_err("a non-contiguous record run must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains("not contiguous from epoch 0 (position 1 is epoch 2)"),
            "unexpected: {msg}"
        );
    }

    /// The hoisted check is not a weaker check: a bundle the pre-import walk refuses is one the
    /// persisting path refuses too. Moving verification earlier changes *when* the refusal arrives,
    /// never *whether* it does.
    #[tokio::test]
    async fn preflight_refuses_exactly_what_the_persisting_path_refuses() {
        let bundle_signers = test_signers(19, 4);
        let local_signers = test_signers(20, 4);
        let local_keys = keys_of(&local_signers);
        let (records, certs) = signed_chain(2, &bundle_signers, tn_types::BlockNumHash::default());

        let preflight = super::verify_record_chain_in_memory(&local_keys, &records, &certs);
        assert!(preflight.is_err(), "the pre-import walk must refuse this bundle");

        let dir = TempDir::with_prefix("preflight_agreement").expect("temp dir");
        let db = EpochRecordDb::open(dir.path()).expect("open db");
        let persisting =
            super::verify_and_save_epoch_records(&db, local_keys, &records, &certs).await;
        assert!(persisting.is_err(), "the persisting path must refuse the same bundle");
    }

    /// `db load-state --chain mainnet` writes the bundled committee only after the faucet guard
    /// and the bundle-shape check pass: a faucet build refused on mainnet, or a bundle refused as
    /// non-resumable, leaves no `genesis/` directory behind. Both refusals run here whatever the
    /// build's features, through the guard's explicit `faucet_enabled` input.
    #[test]
    fn load_state_refusal_writes_no_committee() {
        use tn_config::{Config, ConfigFmt, ConfigTrait as _, NodeInfo, TelcoinDirs as _};

        let datadir = tempfile::tempdir().expect("datadir");
        let datadir_path = datadir.path().to_path_buf();
        Config::write_to_path(datadir_path.node_info_path(), NodeInfo::default(), ConfigFmt::YAML)
            .expect("seed node info");
        let bundle = tempfile::tempdir().expect("empty bundle");
        let args = super::DbLoadStateArgs {
            pack: bundle.path().to_path_buf(),
            chain: Some(super::NamedChain::Mainnet),
            allow_faucet_on_chain: false,
            verify_only: false,
        };
        // a faucet build stops at the mainnet refusal, any other build at the bundle check
        for (faucet_enabled, expected) in [(true, "refuses mainnet"), (false, "state-only pack")] {
            let err = args
                .execute_with(datadir_path.clone(), faucet_enabled)
                .expect_err("an empty bundle on mainnet must be refused");
            let msg = format!("{err:#}");
            assert!(msg.contains(expected), "faucet_enabled={faucet_enabled}: {msg}");
            assert!(!datadir_path.genesis_path().exists(), "a refused load-state wrote genesis/");
        }
    }

    /// The ordering, end to end: `db load-state` refuses a bundle whose record chain does not
    /// verify against the local genesis committee *before* it creates any chain data.
    ///
    /// The discriminating assertion is the absence of the import's cleanup wrapper. Every failure
    /// raised inside the import closure is wrapped with "state import failed; removed the chain
    /// data it created", so a bare verification error proves `restore_pack` never ran. Asserting
    /// only that the chain-data dirs are absent would not tell the two orderings apart, because the
    /// failure path deletes them either way.
    #[test]
    fn load_state_refuses_a_bad_chain_before_creating_chain_data() {
        use tn_config::{Config, ConfigFmt, ConfigTrait as _, NodeInfo, TelcoinDirs as _};
        use tn_storage::{
            epoch_records::{CERTS_NAME, RECORDS_NAME},
            exec_state_pack::{ExecStatePackReader, ExecStatePackWriter},
        };
        use tn_types::{BlockNumHash, ExecHeader, B256};

        let datadir = tempfile::tempdir().expect("datadir");
        let datadir_path = datadir.path().to_path_buf();
        // `--chain adiri` reads node-info.yaml and writes genesis/committee.yaml; the adiri
        // genesis itself is compiled in, so this needs no network, no keys, no passphrase.
        Config::write_to_path(datadir_path.node_info_path(), NodeInfo::default(), ConfigFmt::YAML)
            .expect("seed node info");

        // A real exec-state pack, so the bundle clears `check_state_pack_matches_record` and the
        // only thing left that can refuse it is the certificate chain.
        let bundle = tempfile::tempdir().expect("bundle");
        let root = B256::from([7u8; 32]);
        let snapshot = ExecHeader { number: 1, state_root: root, ..Default::default() };
        ExecStatePackWriter::create(bundle.path(), root, std::slice::from_ref(&snapshot))
            .expect("create pack")
            .finish()
            .expect("finish pack");
        let pack_final_state = {
            let reader = ExecStatePackReader::open(bundle.path()).expect("open pack");
            BlockNumHash::new(reader.meta().block_number, reader.meta().block_hash)
        };

        // Records signed by a committee that is not adiri's genesis committee: a well-formed
        // bundle from the wrong chain.
        let signers = test_signers(21, 4);
        let (records, certs) = signed_chain(1, &signers, pack_final_state);
        let records_src = tempfile::tempdir().expect("records src");
        write_signed_bundle(records_src.path(), &records, &certs);
        fs::copy(records_src.path().join(RECORDS_NAME), bundle.path().join("epoch_records"))
            .expect("copy records");
        fs::copy(records_src.path().join(CERTS_NAME), bundle.path().join("epoch_certs"))
            .expect("copy certs");
        fs::write(bundle.path().join("consensus_data"), b"x").expect("write consensus data");

        let args = super::DbLoadStateArgs {
            pack: bundle.path().to_path_buf(),
            chain: Some(super::NamedChain::Adiri),
            allow_faucet_on_chain: false,
            verify_only: false,
        };
        let err = args
            .execute(datadir_path.clone())
            .expect_err("a bundle from another chain's committee must be refused");
        let msg = format!("{err:#}");

        assert!(msg.contains("failed certificate verification"), "unexpected error: {msg}");
        assert!(
            !msg.contains("state import failed"),
            "the refusal must arrive before the state import, not after it: {msg}"
        );
        super::chain_data_dirs(&datadir_path).iter().for_each(|dir| {
            assert!(!dir.exists(), "{} must not exist after a pre-import refusal", dir.display());
        });
    }

    #[test]
    fn parse_db_reset_execution_subcommand() {
        for (args, force, for_swap) in [
            (&["tn", "db", "reset-execution"][..], false, false),
            (&["tn", "db", "reset-execution", "--force"][..], true, false),
            (&["tn", "db", "reset-execution", "--force", "--for-swap"][..], true, true),
        ] {
            let cli = Cli::<NoArgs>::try_parse_args_from(args.iter().copied()).expect("parsed");
            let Commands::Db(db) = cli.command else {
                panic!("expected the db subcommand");
            };
            let super::DbSubcommand::ResetExecution(reset) = db.command else {
                panic!("expected reset-execution");
            };
            assert_eq!(reset.force, force, "{args:?}");
            assert_eq!(reset.for_swap, for_swap, "{args:?}");
        }
    }

    /// `db reset-execution`'s help, which sends a node that lost a past pack to start over with
    /// `consensus-db` moved aside, says a validator then stays stopped.
    #[test]
    fn db_reset_execution_help_keeps_a_validator_that_starts_over_stopped() {
        use clap::CommandFactory as _;
        let cli = Cli::<NoArgs>::command();
        let help = cli
            .find_subcommand("db")
            .and_then(|db| db.find_subcommand("reset-execution"))
            .and_then(|command| command.get_long_about())
            .expect("reset-execution's details")
            .to_string();
        assert!(
            help.contains(
                "start over as a new node with `consensus-db` moved aside as well (a validator \
                 then stays stopped until the network has closed the last epoch it took part in)"
            ),
            "{help}"
        );
    }

    #[test]
    fn parse_db_tndb_stat_subcommand() {
        let cli = Cli::<NoArgs>::try_parse_args_from(["tn", "db", "tndb-stat"]).expect("parsed");
        let Commands::Db(_) = cli.command else {
            panic!("expected the db subcommand");
        };
    }

    /// `db tndb-stat` reports a closed tndb database, succeeds with none at all, and refuses one
    /// the node has open.
    #[test]
    fn db_tndb_stat_reads_a_closed_database_and_refuses_an_open_one() {
        use tn_config::TelcoinDirs as _;
        let datadir = tempfile::tempdir().unwrap().keep();
        let stat = super::DbCommand { command: super::DbSubcommand::TndbStat };
        stat.execute(datadir.clone()).expect("no tndb database: nothing to report");
        let root = datadir.consensus_db_path().join(tn_storage::tndb::TNDB_DIR);
        let open =
            || tn_storage::tndb::SplitDatabase::open_with(&root, Default::default()).expect("open");
        drop(open());
        stat.execute(datadir.clone()).expect("a closed database is reported");
        let db = open();
        assert!(stat.execute(datadir.clone()).is_err(), "the node has it open");
        drop(db);
        let _ = fs::remove_dir_all(&datadir);
    }

    /// Every file under `dir` with its size and a CRC of its bytes (a link: of its target's name,
    /// unfollowed), for the tests that prove a command left a datadir as it found it.
    fn tree_listing(dir: &Path) -> std::collections::BTreeMap<std::path::PathBuf, (u64, u32)> {
        let mut listing = std::collections::BTreeMap::new();
        let mut pending = vec![dir.to_path_buf()];
        while let Some(at) = pending.pop() {
            for entry in fs::read_dir(&at).expect("read dir") {
                let path = entry.expect("dir entry").path();
                let relative = path.strip_prefix(dir).expect("under dir").to_path_buf();
                if path.is_symlink() {
                    let target = fs::read_link(&path).expect("read link");
                    let name = target.as_os_str().as_encoded_bytes();
                    listing.insert(relative, (name.len() as u64, crc32fast::hash(name)));
                } else if path.is_dir() {
                    listing.insert(relative, (u64::MAX, 0));
                    pending.push(path);
                } else {
                    let bytes = fs::read(&path).expect("read file");
                    listing.insert(relative, (bytes.len() as u64, crc32fast::hash(&bytes)));
                }
            }
        }
        listing
    }

    /// The consensus pack of `epoch` under a committee of `signers`, as an export's
    /// `consensus_data` holds it (the data log up to its last complete output): three outputs
    /// chained to a record of `epoch - 1` whose final state and consensus are the defaults, as
    /// [`signed_chain`] gives every record before its tip. Returns the bytes and the final output.
    fn bundle_consensus_data(
        signers: &[TestSigner],
        epoch: u32,
    ) -> (Vec<u8>, tn_types::ConsensusNumHash) {
        use tn_types::{
            Certificate, CommittedSubDag, ConsensusHeaderDigest, ConsensusNumHash, ConsensusOutput,
            EpochSeedChainValue, ReputationScores,
        };
        let mut committee = tn_types::CommitteeBuilder::new(epoch);
        for (i, signer) in signers.iter().enumerate() {
            committee.add_authority(signer.public_key(), tn_types::Address::repeat_byte(i as u8));
        }
        let committee = committee.build();
        let dir = tempfile::tempdir().expect("pack dir");
        let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let final_consensus = runtime.block_on(async {
            let chain = super::ConsensusChain::new_for_test(dir.path().to_path_buf(), committee)
                .await
                .expect("open the epoch's pack");
            let mut parent = ConsensusHeaderDigest::default();
            for number in 1..=3_u64 {
                let mut leader = Certificate::default();
                leader.update_header_epoch_for_test(epoch);
                leader.update_header_round_for_test(number as u32);
                let sub_dag = CommittedSubDag::new(
                    vec![leader.clone()],
                    leader,
                    number,
                    ReputationScores::default(),
                    None,
                    EpochSeedChainValue::genesis_placeholder(),
                );
                let output = ConsensusOutput::new_with_subdag(sub_dag, parent, number);
                parent = output.consensus_header_hash();
                chain.save_consensus_output(output).await.expect("save output");
            }
            chain.persist_current().await.expect("persist");
            chain.close().await;
            ConsensusNumHash::new(3, parent)
        });
        let data = dir.path().join(format!("epoch-{epoch}")).join(super::DATA_NAME);
        let end = tn_storage::consensus_pack::wal_consistent_end(&data, epoch).expect("pack end");
        let mut bytes = fs::read(&data).expect("read pack");
        bytes.truncate(usize::try_from(end).expect("pack end fits"));
        (bytes, final_consensus)
    }

    /// A bundle of epoch `last_epoch` (1 or more) signed by `signers`, whose state pack and
    /// consensus pack are bound to its tip record: one every check of `db load-state
    /// --verify-only` accepts against a genesis committee of `signers` (the restore itself
    /// refuses its state root). Its state data holds a few accounts with storage after the
    /// headers.
    fn write_verifiable_bundle(bundle: &Path, signers: &[TestSigner], last_epoch: u32) {
        use tn_storage::{
            epoch_records::{CERTS_NAME, RECORDS_NAME},
            exec_state_pack::{ExecStateAccount, ExecStatePackReader, ExecStatePackWriter},
        };
        use tn_types::{Address, BlockNumHash, ExecHeader, GenesisAccount, B256, U256};
        let root = B256::from([7u8; 32]);
        let snapshot = ExecHeader { number: 1, state_root: root, ..Default::default() };
        let mut state = ExecStatePackWriter::create(bundle, root, std::slice::from_ref(&snapshot))
            .expect("create pack");
        for seed in 1..=8_u8 {
            let storage = (1..=4_u8).map(|slot| (B256::repeat_byte(slot), B256::repeat_byte(seed)));
            let account = GenesisAccount::default()
                .with_balance(U256::from(seed))
                .with_storage(Some(storage.collect()));
            state
                .append_account(&ExecStateAccount { address: Address::repeat_byte(seed), account })
                .expect("append account");
        }
        state.finish().expect("finish pack");
        let pack_final_state = {
            let reader = ExecStatePackReader::open(bundle).expect("open pack");
            BlockNumHash::new(reader.meta().block_number, reader.meta().block_hash)
        };
        let (consensus_data, final_consensus) = bundle_consensus_data(signers, last_epoch);
        let (mut records, mut certs) =
            signed_chain(last_epoch - 1, signers, BlockNumHash::default());
        let (mut tip, _) = signed_pair_with_final_state(
            last_epoch,
            signers,
            records.last().expect("the record before the tip").digest(),
            pack_final_state,
        );
        tip.final_consensus = final_consensus;
        let cert = cert_over(&tip, signers);
        certs.insert(cert.epoch_hash, cert);
        records.push(tip);
        let records_src = tempfile::tempdir().expect("records src");
        write_signed_bundle(records_src.path(), &records, &certs);
        fs::copy(records_src.path().join(RECORDS_NAME), bundle.join("epoch_records"))
            .expect("copy records");
        fs::copy(records_src.path().join(CERTS_NAME), bundle.join("epoch_certs"))
            .expect("copy certs");
        fs::write(bundle.join("consensus_data"), consensus_data).expect("write consensus data");
    }

    /// `db load-state --verify-only` runs the restore's checks on a bundle and writes nothing to
    /// the datadir: a bundle that passes them is reported and leaves the datadir byte-identical,
    /// beside a node holding the datadir (it takes no lock, and warns that the node is there); its
    /// consensus pack is imported as the restore imports it, in a staging directory removed
    /// whatever the outcome, so a bundle whose `consensus_data` would fail the restore fails here;
    /// with `--chain` and no committee in the datadir it verifies against the chain's bundled
    /// committee held in memory, writing no `genesis/`.
    #[cfg(unix)]
    #[test]
    fn load_state_verify_only_checks_the_bundle_and_writes_nothing() {
        use tn_config::{Config, ConfigFmt, ConfigTrait as _, NodeInfo, PidLock, TelcoinDirs as _};

        let signers = test_signers(31, 4);
        let bundle = tempfile::tempdir().expect("bundle");
        write_verifiable_bundle(bundle.path(), &signers, 2);
        let args = |chain| super::DbLoadStateArgs {
            pack: bundle.path().to_path_buf(),
            chain,
            allow_faucet_on_chain: false,
            verify_only: true,
        };

        // a datadir whose genesis committee is the bundle's signers, held by a running node
        let datadir = tempfile::tempdir().expect("datadir");
        let datadir_path = datadir.path().to_path_buf();
        Config::write_to_path(datadir_path.node_info_path(), NodeInfo::default(), ConfigFmt::YAML)
            .expect("seed node info");
        let mut committee = tn_types::CommitteeBuilder::new(0);
        for (i, signer) in signers.iter().enumerate() {
            committee.add_authority(signer.public_key(), tn_types::Address::repeat_byte(i as u8));
        }
        Config::write_to_path(datadir_path.committee_path(), committee.build(), ConfigFmt::YAML)
            .expect("seed genesis committee");
        let _node = PidLock::acquire(&datadir_path).expect("a node holds the datadir");
        let before = tree_listing(&datadir_path);
        // the datadir's committee is used, as a restore with `--chain` keeps one already there
        args(Some(super::NamedChain::Adiri))
            .execute(datadir_path.clone())
            .expect("a bundle that passes every check verifies");
        assert_eq!(tree_listing(&datadir_path), before, "a verify-only run changed the datadir");
        // and it says a node holds the datadir, which the restore itself needs stopped
        let warning = super::verify_only_lock_warning(&datadir_path).expect("a held lock warns");
        assert!(
            warning.contains(&format!("(pid {})", std::process::id()))
                && warning.contains("needs that process stopped"),
            "{warning}"
        );

        // the consensus pack is imported as the restore imports it, in a staging directory that
        // is removed whatever the outcome
        let consensus_data = bundle.path().join("consensus_data");
        let records = EpochRecordDb::read_records_from_pack(bundle.path().join("epoch_records"))
            .expect("bundle records");
        let staging = tempfile::tempdir().expect("staging root");
        super::verify_bundle_consensus(staging.path(), &consensus_data, &records)
            .expect("the bundle's pack imports");
        assert_eq!(tree_listing(staging.path()), Default::default(), "staging left behind");
        // a pack that is not one, and one cut short before the tip's final output
        let real = fs::read(&consensus_data).expect("read consensus data");
        let cut_short = &real[..real.len() - 1];
        for (bytes, what) in [(&b"x"[..], "not a pack"), (cut_short, "cut short")] {
            fs::write(&consensus_data, bytes).expect("write consensus data");
            let err = super::verify_bundle_consensus(staging.path(), &consensus_data, &records)
                .expect_err(what);
            assert!(format!("{err:#}").contains("consensus stream import"), "{what}: {err:#}");
            assert_eq!(tree_listing(staging.path()), Default::default(), "{what}: staging left");
            let err =
                args(Some(super::NamedChain::Adiri)).execute(datadir_path.clone()).expect_err(what);
            assert!(format!("{err:#}").contains("consensus pack"), "{what}: {err:#}");
            assert_eq!(tree_listing(&datadir_path), before, "{what}: the datadir changed");
        }
        fs::write(&consensus_data, &real).expect("restore consensus data");

        // state data cut short after its headers: the restore would fail only inside its import
        let state_data = bundle.path().join("state_data");
        let real = fs::read(&state_data).expect("read state data");
        fs::write(&state_data, &real[..real.len() - 100]).expect("cut the state data");
        let err = args(Some(super::NamedChain::Adiri))
            .execute(datadir_path.clone())
            .expect_err("a cut state data");
        assert!(format!("{err:#}").contains("state data in"), "{err:#}");
        assert_eq!(tree_listing(&datadir_path), before, "cut state data: the datadir changed");
        fs::write(&state_data, &real).expect("restore state data");

        // no committee in the datadir: the bundled one, held in memory, refuses another chain's
        // bundle, and no committee is written
        let fresh = tempfile::tempdir().expect("fresh datadir");
        let fresh_path = fresh.path().to_path_buf();
        Config::write_to_path(fresh_path.node_info_path(), NodeInfo::default(), ConfigFmt::YAML)
            .expect("seed node info");
        let err = args(Some(super::NamedChain::Adiri))
            .execute(fresh_path.clone())
            .expect_err("a bundle of another committee must be refused");
        assert!(format!("{err:#}").contains("failed certificate verification"), "{err:#}");
        assert!(!fresh_path.genesis_path().exists(), "a verify-only run wrote genesis/");
        assert_eq!(super::verify_only_lock_warning(&fresh_path), None, "no lock, no warning");
    }

    /// `--verify-only` stages the bundle's consensus pack only where the free space holds the pack
    /// plus the node's import floor: one byte short refuses, naming `TMPDIR`; exactly enough
    /// passes.
    #[test]
    fn verify_only_staging_needs_room_for_the_pack_and_the_import_floor() {
        let root = Path::new("/staging");
        let (pack, floor) = (1_000, 1 << 30);
        let err = super::staging_has_room(root, pack + floor - 1, pack, floor)
            .expect_err("one byte short");
        let msg = format!("{err:#}");
        assert!(msg.contains("TMPDIR") && msg.contains("/staging"), "{msg}");
        assert!(msg.contains(&format!("import floor of {floor} bytes")), "{msg}");
        super::staging_has_room(root, pack + floor, pack, floor).expect("exactly enough");
        let saturated = super::staging_has_room(root, u64::MAX, u64::MAX, floor);
        assert!(saturated.is_ok(), "no overflow: {saturated:?}");
    }

    /// `--verify-only`'s staging root is the temp directory made absolute, never empty and never
    /// inside the datadir (where a relative `TMPDIR` can land it), through a link as well.
    #[cfg(unix)]
    #[test]
    fn verify_only_staging_root_is_outside_the_datadir() {
        let datadir = tempfile::tempdir().expect("datadir");
        let inside = datadir.path().join("tmp");
        fs::create_dir(&inside).expect("create tmp");
        let err = super::staging_root(datadir.path(), &inside).expect_err("inside the datadir");
        assert!(format!("{err:#}").contains("is inside the datadir"), "{err:#}");
        let elsewhere = tempfile::tempdir().expect("elsewhere");
        let link = elsewhere.path().join("link");
        std::os::unix::fs::symlink(&inside, &link).expect("link into the datadir");
        let err = super::staging_root(datadir.path(), &link).expect_err("a link into it");
        assert!(format!("{err:#}").contains("is inside the datadir"), "{err:#}");
        let err = super::staging_root(datadir.path(), Path::new("")).expect_err("empty");
        assert!(format!("{err:#}").contains("TMPDIR is empty"), "{err:#}");
        assert_eq!(
            super::staging_root(datadir.path(), elsewhere.path()).expect("outside"),
            elsewhere.path(),
            "an absolute root outside the datadir is used as given"
        );
    }

    /// A datadir for `db load-state` whose genesis committee is `signers`, with node info, no chain
    /// data and the (empty) lockfile a run leaves, so a run that changes nothing else leaves it
    /// byte-identical.
    fn load_state_datadir(signers: &[TestSigner]) -> tempfile::TempDir {
        use tn_config::{Config, ConfigFmt, ConfigTrait as _, NodeInfo, PidLock, TelcoinDirs as _};
        let datadir = tempfile::tempdir().expect("datadir");
        let path = datadir.path().to_path_buf();
        Config::write_to_path(path.node_info_path(), NodeInfo::default(), ConfigFmt::YAML)
            .expect("seed node info");
        let mut committee = tn_types::CommitteeBuilder::new(0);
        for (i, signer) in signers.iter().enumerate() {
            committee.add_authority(signer.public_key(), tn_types::Address::repeat_byte(i as u8));
        }
        Config::write_to_path(path.committee_path(), committee.build(), ConfigFmt::YAML)
            .expect("seed genesis committee");
        drop(PidLock::acquire(&path).expect("create the lockfile"));
        datadir
    }

    /// `db load-state` refuses, before it writes anything, a datadir whose `consensus-db/epochs`
    /// holds the bundle epoch's pack or an interrupted install of it (`epoch-N.replaced`), saying
    /// to move `consensus-db` aside and that a validator then stays stopped; `--verify-only`
    /// refuses it the same way, as the restore will. A failed import of the bundle's pack leaves an
    /// `epoch-N` that was there. Another epoch's pack is not refused, nor one an unfinished `db
    /// load-state` left in the `consensus-db` it created: the rerun removes that one.
    #[test]
    fn load_state_refuses_a_datadir_holding_the_bundle_epochs_pack() {
        use tn_config::TelcoinDirs as _;
        let signers = test_signers(32, 4);
        let bundle = tempfile::tempdir().expect("bundle");
        write_verifiable_bundle(bundle.path(), &signers, 2);
        let args = |verify_only| super::DbLoadStateArgs {
            pack: bundle.path().to_path_buf(),
            chain: Some(super::NamedChain::Adiri),
            allow_faucet_on_chain: false,
            verify_only,
        };
        let datadir = load_state_datadir(&signers);
        let datadir_path = datadir.path().to_path_buf();
        let epochs = datadir_path.epochs_db_path();

        for name in ["epoch-2", "epoch-2.replaced"] {
            let pack = epochs.join(name);
            fs::create_dir_all(&pack).expect("create the pack dir");
            fs::write(pack.join(super::DATA_NAME), b"the node's own pack").expect("write pack");
            let before = tree_listing(&datadir_path);
            for verify_only in [true, false] {
                let err = args(verify_only).execute(datadir_path.clone()).expect_err(name);
                let msg = format!("{err:#}");
                assert!(msg.contains("restores into a fresh datadir"), "{name}: {msg}");
                assert!(msg.contains(&pack.display().to_string()), "{name}: {msg}");
                assert!(msg.contains("stays stopped until the network has closed"), "{msg}");
                assert_eq!(
                    msg.contains("the restore will refuse this datadir"),
                    verify_only,
                    "{name}: {msg}"
                );
                assert_eq!(tree_listing(&datadir_path), before, "{name}: the datadir changed");
            }
            fs::remove_dir_all(&pack).expect("remove the pack dir");
        }

        // a failed import of the bundle's pack over an `epoch-2` that was there leaves it
        let pack = epochs.join("epoch-2");
        fs::create_dir_all(&pack).expect("create the pack dir");
        fs::write(pack.join(super::DATA_NAME), b"the node's own pack").expect("write pack");
        let before = tree_listing(&datadir_path);
        let records = EpochRecordDb::read_records_from_pack(bundle.path().join("epoch_records"))
            .expect("bundle records");
        let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let err = runtime
            .block_on(super::import_bundle_consensus(
                &epochs,
                &bundle.path().join("consensus_data"),
                &records[1],
                &records[2],
                0,
            ))
            .expect_err("the import does not replace a pack in place");
        assert!(format!("{err:#}").contains("consensus stream import"), "{err:#}");
        assert_eq!(tree_listing(&datadir_path), before, "a failed import removed the pack");
        fs::remove_dir_all(&pack).expect("remove the pack dir");

        // another epoch's pack (a node started once holds `epoch-0`) is not refused
        fs::create_dir_all(epochs.join("epoch-0")).expect("create epoch-0");
        args(true).execute(datadir_path.clone()).expect("another epoch's pack is kept");
        fs::remove_dir_all(datadir_path.consensus_db_path()).expect("remove consensus-db");

        // an unfinished `db load-state` that created `consensus-db` left `epoch-2`: the rerun
        // removes it before it restores, so neither form refuses it
        fs::create_dir_all(&pack).expect("create the pack dir");
        fs::write(pack.join(super::DATA_NAME), b"the stopped run's pack").expect("write pack");
        super::load_state_marker::write(&datadir_path, &[datadir_path.consensus_db_path()])
            .expect("the stopped run's marker");
        args(true).execute(datadir_path.clone()).expect("the rerun removes this pack");
        let err = args(false).execute(datadir_path.clone()).expect_err("this bundle's state");
        let msg = format!("{err:#}");
        assert!(msg.contains("state import failed"), "it restored past the pack: {msg}");
        assert!(!pack.exists(), "the rerun removed the stopped run's pack");
    }

    /// `db load-state` writes its marker before it creates the execution database when the datadir
    /// holds no chain data, so a stop while the database is created or genesis written leaves the
    /// marker; with `marker_first` unset (chain data was there before) the marker goes in only once
    /// the database is open and found at genesis.
    #[test]
    fn load_state_writes_its_marker_before_the_execution_database() {
        use clap::Parser as _;
        use std::sync::Arc;
        use tn_config::TelcoinDirs as _;
        let signers = test_signers(34, 4);
        let bundle = tempfile::tempdir().expect("bundle");
        write_verifiable_bundle(bundle.path(), &signers, 2);
        for marker_first in [true, false] {
            let datadir = load_state_datadir(&signers);
            let datadir_path = datadir.path().to_path_buf();
            let tn_config =
                super::NamedChain::Adiri.load_config(&datadir_path, super::SHORT_VERSION).unwrap();
            let reth_config = super::RethConfig::new(
                super::RethCommand::parse_from(["telcoin-network"]),
                None,
                &datadir_path,
                false,
                Arc::new(tn_config.chain_spec()),
            );
            let db_path = datadir_path.reth_db_path();
            let db_at_marker = std::cell::Cell::new(None);
            let err = super::restore_pack(
                &reth_config,
                db_path.clone(),
                bundle.path(),
                marker_first,
                || {
                    db_at_marker.set(Some(db_path.exists()));
                    Ok(())
                },
            )
            .expect_err("the test bundle's state root does not match");
            assert!(format!("{err:#}").contains("state root"), "{err:#}");
            assert_eq!(db_at_marker.get(), Some(!marker_first), "marker_first={marker_first}");
        }
    }

    /// `--verify-only` makes the refusals the restore makes before its first write: the rerun's of
    /// an unfinished `db load-state` that wrote into chain data that was there before it, and with
    /// `--chain` a dangling committee link, which the restore cannot write over. Each leaves the
    /// datadir byte-identical, and the restore refuses the same datadir.
    #[cfg(unix)]
    #[test]
    fn load_state_verify_only_makes_the_restores_datadir_refusals() {
        use tn_config::TelcoinDirs as _;
        let signers = test_signers(33, 4);
        let bundle = tempfile::tempdir().expect("bundle");
        write_verifiable_bundle(bundle.path(), &signers, 2);
        let args = |verify_only| super::DbLoadStateArgs {
            pack: bundle.path().to_path_buf(),
            chain: Some(super::NamedChain::Adiri),
            allow_faucet_on_chain: false,
            verify_only,
        };

        // a stopped run that created `db` and wrote into a `static_files` that was there
        let datadir = load_state_datadir(&signers);
        let datadir_path = datadir.path().to_path_buf();
        fs::create_dir_all(datadir_path.join("db")).expect("the stopped run's db");
        fs::create_dir_all(datadir_path.join("static_files")).expect("static files");
        super::load_state_marker::write(&datadir_path, &[datadir_path.join("db")])
            .expect("the stopped run's marker");
        let before = tree_listing(&datadir_path);
        for verify_only in [true, false] {
            let err = args(verify_only).execute(datadir_path.clone()).expect_err("refused");
            let msg = format!("{err:#}");
            assert!(msg.contains("did not finish"), "{msg}");
            assert!(
                msg.contains(&datadir_path.join("static_files").display().to_string()),
                "{msg}"
            );
            assert_eq!(msg.contains("the restore will refuse this datadir"), verify_only, "{msg}");
            assert_eq!(tree_listing(&datadir_path), before, "the datadir changed");
        }

        // a dangling committee link, with `--chain`
        let datadir = load_state_datadir(&signers);
        let datadir_path = datadir.path().to_path_buf();
        fs::remove_file(datadir_path.committee_path()).expect("remove the committee");
        std::os::unix::fs::symlink(datadir_path.join("gone.yaml"), datadir_path.committee_path())
            .expect("dangling committee link");
        let before = tree_listing(&datadir_path);
        let err = args(true).execute(datadir_path.clone()).expect_err("a dangling committee link");
        assert!(format!("{err:#}").contains("failed to load genesis committee"), "{err:#}");
        assert_eq!(tree_listing(&datadir_path), before, "the datadir changed");
        let err = args(false).execute(datadir_path.clone()).expect_err("the restore refuses it");
        assert!(!format!("{err:#}").contains("state import failed"), "{err:#}");
        assert_eq!(tree_listing(&datadir_path), before, "the datadir changed");
    }

    /// A sealed v2 pack of `epoch` under `epochs` holding only its meta: one that validates.
    fn write_meta_only_pack(epochs: &Path, epoch: tn_types::Epoch) {
        use tn_storage::{
            archive::pack::{Pack, PackCompression},
            consensus_pack::{EpochMeta, PackRecord, PACK_VERSION},
        };
        let epoch_dir = epochs.join(format!("epoch-{epoch}"));
        fs::create_dir_all(&epoch_dir).unwrap();
        let mut committee = tn_types::CommitteeBuilder::new(epoch);
        for (i, signer) in test_signers(40, 4).iter().enumerate() {
            committee.add_authority(signer.public_key(), tn_types::Address::repeat_byte(i as u8));
        }
        let meta = PackRecord::EpochMeta(EpochMeta {
            epoch,
            committee: committee.build(),
            ..Default::default()
        });
        let mut pack = Pack::<PackRecord>::open(
            epoch_dir.join(super::DATA_NAME),
            epoch as u64,
            false,
            PackCompression::ZStd,
            PACK_VERSION,
        )
        .unwrap();
        pack.append(&meta).unwrap();
        pack.commit().unwrap();
    }

    /// `db validate` without a path validates under `--datadir`: `--epoch N` the pack of epoch N,
    /// `--all` every epoch's in turn, failing naming each that fails; with neither it asks for
    /// one. The path form still ignores `--datadir`, even one that does not exist.
    #[test]
    fn db_validate_resolves_packs_under_the_datadir() {
        use tn_config::TelcoinDirs as _;
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let epochs = datadir.epochs_db_path();
        for epoch in 0..3 {
            write_meta_only_pack(&epochs, epoch);
        }
        let validate = |epoch, all| {
            let args = super::DbValidateArgs { path: None, epoch, all };
            super::DbCommand { command: super::DbSubcommand::Validate(args) }
                .execute(datadir.clone())
        };
        validate(Some(1), false).expect("epoch 1's pack validates");
        validate(None, true).expect("every epoch validates");
        let err = validate(Some(7), false).expect_err("no epoch 7");
        assert!(format!("{err:#}").contains("epoch-7"), "{err:#}");
        let err = validate(None, false).expect_err("nothing named");
        assert!(format!("{err:#}").contains("`--epoch N` or `--all`"), "{err:#}");

        // damage epoch 1's data log past its meta: `--epoch 1` and `--all` fail, naming it
        let data = epochs.join("epoch-1").join(super::DATA_NAME);
        let mut bytes = fs::read(&data).unwrap();
        bytes.extend_from_slice(&100u32.to_le_bytes());
        bytes.extend_from_slice(&[0xAB; 10]);
        fs::write(&data, &bytes).unwrap();
        let _ = validate(Some(1), false).expect_err("epoch 1 is damaged");
        validate(Some(2), false).expect("epoch 2 still validates");
        let err = validate(None, true).expect_err("one epoch fails");
        assert!(format!("{err:#}").contains("1 of 3 epoch pack(s)"), "{err:#}");
        assert!(format!("{err:#}").contains("epoch(s) 1 "), "{err:#}");

        // the path form takes no datadir, so a missing one is not refused
        let args =
            super::DbValidateArgs { path: Some(epochs.join("epoch-2")), epoch: None, all: false };
        super::DbCommand { command: super::DbSubcommand::Validate(args) }
            .execute(dir.path().join("no-such-datadir"))
            .expect("the path form ignores --datadir");
        // and the datadir forms refuse one
        let args = super::DbValidateArgs { path: None, epoch: Some(2), all: false };
        let err = super::DbCommand { command: super::DbSubcommand::Validate(args) }
            .execute(dir.path().join("no-such-datadir"))
            .expect_err("no datadir");
        assert!(format!("{err:#}").contains("does not exist"), "{err:#}");

        // `--all` names every epoch, so it takes neither a path nor `--epoch`
        for args in [&["validate", "--all", "--epoch", "1"][..], &["validate", "--all", "x"]] {
            let parsed = Cli::<NoArgs>::try_parse_args_from([&["tn", "db"][..], args].concat());
            assert!(parsed.is_err(), "{args:?} must not parse");
        }
    }

    /// `db validate --all` and `--epoch N` validate an interrupted install's last good copy, which
    /// the node's next start puts back, in place of its missing `epoch-N`: both pass a healthy
    /// copy, and both fail a damaged one, `--all` naming the epoch.
    #[test]
    fn db_validate_all_validates_an_interrupted_installs_copy() {
        use tn_config::TelcoinDirs as _;
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let epochs = datadir.epochs_db_path();
        for epoch in 0..3 {
            write_meta_only_pack(&epochs, epoch);
        }
        fs::rename(epochs.join("epoch-1"), epochs.join("epoch-1.replaced")).unwrap();
        let validate = |epoch, all| {
            let args = super::DbValidateArgs { path: None, epoch, all };
            super::DbCommand { command: super::DbSubcommand::Validate(args) }
                .execute(datadir.clone())
        };
        validate(None, true).expect("every epoch validates, the interrupted install's copy too");
        validate(Some(1), false).expect("epoch 1's copy validates");

        // damage the copy past its meta: `--all` fails naming epoch 1, as `--epoch 1` does
        let data = epochs.join("epoch-1.replaced").join(super::DATA_NAME);
        let mut bytes = fs::read(&data).unwrap();
        bytes.extend_from_slice(&100u32.to_le_bytes());
        bytes.extend_from_slice(&[0xAB; 10]);
        fs::write(&data, &bytes).unwrap();
        let err = validate(None, true).expect_err("the interrupted install's copy is damaged");
        assert!(format!("{err:#}").contains("1 of 3 epoch pack(s)"), "{err:#}");
        assert!(format!("{err:#}").contains("epoch(s) 1 "), "{err:#}");
        let _ = validate(Some(1), false).expect_err("epoch 1's copy is damaged");
    }

    /// `db validate --all` walks every epoch from the lowest pack present to the newest: a missing
    /// past epoch fails, named, as does a missing resume epoch, while one after the resume epoch is
    /// named as fetched by the next start without failing. A datadir starting at a later epoch (as
    /// `db load-state` leaves one) is not missing the epochs below its lowest pack.
    #[test]
    fn db_validate_all_fails_naming_a_missing_epoch() {
        use tn_config::TelcoinDirs as _;
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let epochs = datadir.epochs_db_path();
        for epoch in 0..=3 {
            write_meta_only_pack(&epochs, epoch);
        }
        let validate_all = || {
            let mut out = Vec::new();
            let args = super::DbValidateArgs { path: None, epoch: None, all: true };
            let result = args.run(&datadir, &mut out);
            (result, String::from_utf8(out).unwrap())
        };
        let hint = |epoch| {
            super::ConsensusChain::write_latest_consensus_hint(&epochs, epoch, 100).unwrap()
        };
        hint(3);
        fs::remove_dir_all(epochs.join("epoch-1")).unwrap();
        let (result, report) = validate_all();
        let err = format!("{:#}", result.expect_err("a past epoch is missing"));
        assert!(report.contains("epoch 1: MISSING"), "{report}");
        assert!(report.contains("db import-epoch"), "the lost-pack remedy: {report}");
        assert!(err.contains("1 of 4 epoch pack(s)"), "{err}");
        assert!(err.contains("epoch(s) 1 "), "{err}");

        // the resume epoch missing fails too: the start refuses without it
        hint(1);
        let (result, report) = validate_all();
        assert!(result.is_err(), "{report}");
        assert!(report.contains("it is the epoch the node resumes from"), "{report}");

        // after the resume epoch, the next start fetches it
        hint(0);
        let (result, report) = validate_all();
        result.expect("a missing epoch after the resume epoch is fetched by the next start");
        assert!(report.contains("epoch 1: MISSING"), "{report}");
        assert!(report.contains("the node's next start fetches it from peers"), "{report}");
        assert!(report.contains("epoch(s) 1 missing, fetched by the next start"), "{report}");

        // packs 2..=3 alone, as a datadir restored at epoch 2 holds them, miss nothing
        hint(3);
        fs::remove_dir_all(epochs.join("epoch-0")).unwrap();
        let (result, report) = validate_all();
        result.expect("no epoch is missing from 2 to 3");
        assert!(!report.contains("MISSING"), "{report}");
    }

    /// `db validate --epoch N` and `--all` check a past epoch's pack against the datadir's epoch
    /// records after it validates: a pack holding only its meta, below the epoch the node resumes
    /// from, is INVALID once the record of its epoch names a final output, and only reported not
    /// checked while that record is not written yet. The path form checks integrity only, and
    /// the epoch the node resumes from is never judged.
    #[test]
    fn db_validate_checks_a_past_pack_against_the_epoch_records() {
        use tn_config::TelcoinDirs as _;
        use tn_storage::{
            archive::pack::{Pack, PackCompression},
            consensus_pack::{EpochMeta, PackRecord, PACK_VERSION},
            epoch_records::EpochRecordDb,
        };
        use tn_types::{ConsensusNumHash, EpochRecord, B256};
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let epochs = datadir.epochs_db_path();
        let signers = test_signers(40, 4);
        let keys: Vec<_> = signers.iter().map(|signer| signer.public_key()).collect();
        let record0 = EpochRecord {
            epoch: 0,
            committee: keys.clone(),
            next_committee: keys.clone(),
            final_consensus: ConsensusNumHash { number: 3, hash: B256::repeat_byte(3).into() },
            ..Default::default()
        };
        let record1 = EpochRecord {
            epoch: 1,
            committee: keys.clone(),
            next_committee: keys,
            parent_hash: record0.digest(),
            final_consensus: ConsensusNumHash { number: 6, hash: B256::repeat_byte(6).into() },
            ..Default::default()
        };
        // epoch 1's pack holds only its meta, chained to record 0: whole as far as it goes
        write_meta_only_pack(&epochs, 0);
        write_meta_only_pack(&epochs, 2);
        let mut committee = tn_types::CommitteeBuilder::new(1);
        for (i, signer) in signers.iter().enumerate() {
            committee.add_authority(signer.public_key(), tn_types::Address::repeat_byte(i as u8));
        }
        let meta = PackRecord::EpochMeta(EpochMeta {
            epoch: 1,
            committee: committee.build(),
            start_consensus_number: 4,
            genesis_exec_state: record0.final_state,
            genesis_consensus: record0.final_consensus,
        });
        fs::create_dir_all(epochs.join("epoch-1")).unwrap();
        let mut pack = Pack::<PackRecord>::open(
            epochs.join("epoch-1").join(super::DATA_NAME),
            1,
            false,
            PackCompression::ZStd,
            PACK_VERSION,
        )
        .unwrap();
        pack.append(&meta).unwrap();
        pack.commit().unwrap();
        drop(pack);
        super::ConsensusChain::write_latest_consensus_hint(&epochs, 2, 7).unwrap();
        let save = |records: &[&EpochRecord]| {
            let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
            rt.block_on(async {
                let db = EpochRecordDb::open(&epochs).unwrap();
                for record in records {
                    db.save_record((*record).clone()).await.unwrap();
                }
                db.persist().await.unwrap();
                db.close().await;
            });
        };
        let validate = |path: Option<std::path::PathBuf>, epoch, all| {
            let mut out = Vec::new();
            let result = super::DbValidateArgs { path, epoch, all }.run(&datadir, &mut out);
            (result, String::from_utf8(out).unwrap())
        };

        // the record of epoch 1 is not written yet (the epoch just closed): not checked
        save(&[&record0]);
        let (result, report) = validate(None, Some(1), false);
        result.expect("a pack its records cannot judge yet passes");
        assert!(
            report.contains("not checked against the epoch records: this node holds no record"),
            "{report}"
        );

        // with it written, the pack is not the whole epoch
        save(&[&record1]);
        let (result, report) = validate(None, Some(1), false);
        assert!(result.is_err(), "{report}");
        assert!(report.contains("INVALID: "), "{report}");
        assert!(report.contains("not the epoch's certified final output 6"), "{report}");
        let (result, report) = validate(None, None, true);
        let err = format!("{:#}", result.expect_err("--all fails for epoch 1"));
        assert!(err.contains("epoch(s) 1 "), "{err}");
        assert!(report.contains("epoch 0: not checked against the epoch records"), "{report}");
        assert!(
            report.contains("epoch 2: not checked against the epoch records: it is not a past"),
            "{report}"
        );

        // the path form checks integrity only
        let (result, report) = validate(Some(epochs.join("epoch-1")), None, false);
        result.expect("the path form checks integrity only");
        assert!(report.contains("not checked against the epoch records"), "{report}");

        // the epoch the node resumes from is the node's to write: never judged
        super::ConsensusChain::write_latest_consensus_hint(&epochs, 1, 4).unwrap();
        let (result, report) = validate(None, Some(1), false);
        result.expect("the resume epoch is not judged against the records");
        assert!(report.contains("it is not a past epoch"), "{report}");
    }

    /// `db import-epoch` parses its epoch, copy and `--force`, needs both of the first two, and
    /// says in its help that it needs the node stopped and writes only with `--force`.
    #[test]
    fn parse_db_import_epoch_subcommand() {
        let cli = Cli::<NoArgs>::try_parse_args_from([
            "tn",
            "db",
            "import-epoch",
            "--epoch",
            "3",
            "--from",
            "/backup/epoch-3",
            "--force",
        ])
        .expect("parsed");
        let Commands::Db(db) = cli.command else { panic!("expected the db subcommand") };
        let super::DbSubcommand::ImportEpoch(args) = db.command else { panic!("import-epoch") };
        assert_eq!((args.epoch, args.from, args.force), (3, "/backup/epoch-3".into(), true));
        for args in [&["--epoch", "3"][..], &["--from", "/backup/epoch-3"]] {
            let parsed = Cli::<NoArgs>::try_parse_args_from(
                [&["tn", "db", "import-epoch"][..], args].concat(),
            );
            assert!(parsed.is_err(), "{args:?} must not parse");
        }
        use clap::CommandFactory as _;
        let cli = Cli::<NoArgs>::command();
        let help = cli
            .find_subcommand("db")
            .and_then(|db| db.find_subcommand("import-epoch"))
            .and_then(|command| command.get_long_about())
            .expect("import-epoch's details")
            .to_string();
        assert!(help.contains("The node MUST be stopped"), "{help}");
        assert!(help.contains("Without `--force` it"), "{help}");
    }

    /// `db import-epoch` keeps free the floor the node keeps for a peer's import: from the node's
    /// default growth step when `--db.growth-step` is unset, else from the one given, read as
    /// the node reads it; a size the node refuses is refused.
    #[test]
    fn db_import_epoch_keeps_the_nodes_import_floor() {
        use clap::Parser as _;
        use tn_storage::consensus_pack::import_min_free;
        let floor = |extra: &[&str]| {
            let args = ["db", "import-epoch", "--epoch", "1", "--from", "copy"];
            let command = super::DbCommand::try_parse_from(args.iter().chain(extra))?;
            let super::DbSubcommand::ImportEpoch(import) = command.command else {
                panic!("not import-epoch");
            };
            Ok::<_, clap::Error>(import.min_free())
        };
        assert_eq!(
            floor(&[]).unwrap(),
            import_min_free(tn_reth::default_execution_db_growth_step())
        );
        assert_eq!(floor(&["--db.growth-step", "4GB"]).unwrap(), import_min_free(4 << 30));
        let err = floor(&["--db.growth-step", "4XB"]).expect_err("an unknown unit");
        assert!(err.to_string().contains("Invalid unit"), "{err}");
    }

    /// The conversion `db import-epoch` names for a legacy v0 copy runs: `db migrate --epoch N
    /// --force` on a scratch datadir that holds nothing but the copy's `data` file at
    /// `consensus-db/epochs/epoch-N/data` (no records, no later epoch, no lock file) leaves a
    /// sealed v2 pack there.
    #[test]
    fn db_import_epoch_v0_conversion_runs_in_a_bare_scratch_datadir() {
        use tn_config::TelcoinDirs as _;
        use tn_storage::{
            archive::pack::{Pack, PackCompression},
            consensus_pack::{pack_unsealed_version, EpochMeta, PackRecord},
        };
        let scratch = tempfile::tempdir().unwrap();
        let epoch_dir = scratch.path().to_path_buf().epochs_db_path().join("epoch-1");
        fs::create_dir_all(&epoch_dir).unwrap();
        let data = epoch_dir.join(super::DATA_NAME);
        let mut committee = tn_types::CommitteeBuilder::new(1);
        for (i, signer) in test_signers(41, 4).iter().enumerate() {
            committee.add_authority(signer.public_key(), tn_types::Address::repeat_byte(i as u8));
        }
        let meta = EpochMeta { epoch: 1, committee: committee.build(), ..Default::default() };
        let mut pack = Pack::<PackRecord>::open(&data, 1, false, PackCompression::ZStd, 0).unwrap();
        pack.append(&PackRecord::EpochMeta(meta)).unwrap();
        pack.commit().unwrap();
        drop(pack);
        assert_eq!(pack_unsealed_version(&data, 1).map(|(version, _)| version), Some(0));
        super::DbMigrateArgs { epoch: Some(1), force: true }
            .execute(scratch.path().to_path_buf())
            .expect("db migrate converts the copy");
        assert_eq!(pack_unsealed_version(&data, 1), Some((2, false)), "a sealed v2 pack");
    }

    /// `db import-epoch` refuses while a node holds the datadir, before reading anything; with
    /// the lock free it refuses a datadir with no epochs directory, epoch 0 without the genesis
    /// committee it is verified against, and a datadir with no latest-consensus hint (whose
    /// resume epoch is unknown), and writes nothing.
    #[cfg(unix)]
    #[test]
    fn db_import_epoch_refuses_a_running_node_and_what_it_cannot_verify() {
        use tn_config::{PidLock, TelcoinDirs as _};
        let dir = tempfile::tempdir().unwrap();
        let datadir = dir.path().to_path_buf();
        let import = |epoch| super::DbImportEpochArgs {
            epoch,
            from: dir.path().join("copy"),
            force: true,
            growth_step: None,
        };
        let err = import(1).execute(datadir.clone()).expect_err("no epochs directory");
        assert!(format!("{err:#}").contains("no consensus epochs directory"), "{err:#}");

        let epochs = datadir.epochs_db_path();
        fs::create_dir_all(&epochs).unwrap();
        let held = PidLock::acquire(&datadir).expect("a node holds the datadir");
        let err = import(1).execute(datadir.clone()).expect_err("refused while a node runs");
        assert!(err.to_string().contains("another telcoin process"), "{err}");
        drop(held);
        let before = tree_listing(&epochs);
        let err = import(0).execute(datadir.clone()).expect_err("no genesis committee");
        assert!(format!("{err:#}").contains("failed to load genesis committee"), "{err:#}");
        let err = import(1).execute(datadir.clone()).expect_err("no resume epoch to judge by");
        assert!(format!("{err:#}").contains("no readable latest-consensus hint"), "{err:#}");
        assert_eq!(tree_listing(&epochs), before, "a refusal wrote nothing");
    }
}
