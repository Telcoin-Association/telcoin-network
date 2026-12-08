//! Mid-epoch check that this node can enter the next epoch with the worker count governance set.
//!
//! `setNumWorkers` takes effect at the next epoch boundary, and a node whose
//! `node_info.p2p_info.workers` lists fewer workers than the entered epoch needs stops there
//! (`check_configured_worker_count`). The count at the canonical tip is the count the next epoch
//! will use, so reading it during the epoch leaves the operator the rest of the epoch to add the
//! missing entries (issue #1400). The check only reports: it sets a gauge and logs, and nothing
//! it does can fail or stall the epoch.

use super::missing_worker_entries;
use reth_metrics::metrics::Gauge;
use std::time::{Duration, Instant};
use tn_config::KeyConfig;
use tn_reth::{error::StateReadResult, RethEnv};
use tn_types::{forks::multi_workers_fork_active, Epoch, TaskSpawner};
use tokio::time::MissedTickBehavior;
use tracing::{debug, error};

/// How often the pre-flight reads the worker count at the canonical tip.
const PREFLIGHT_INTERVAL: Duration = Duration::from_secs(30);

/// How often a shortfall that lasts repeats its error line.
const SHORTFALL_LOG_REPEAT: Duration = Duration::from_secs(10 * 60);

/// Compares the worker count governance has set with the workers this node configures.
#[derive(Debug)]
pub(super) struct WorkerCountPreflight {
    /// The number of entries in `node_info.p2p_info.workers`.
    configured: usize,
    /// This node's keys, which derive the `network_key` each missing entry needs.
    key_config: KeyConfig,
    /// `tn_epoch_worker_count_shortfall`: the entries missing for the pending count.
    shortfall: Gauge,
    /// The pending count and the time of the last error line, while a shortfall lasts.
    last_logged: Option<(usize, Instant)>,
    /// Whether the multi-workers fork is active at an epoch: [`multi_workers_fork_active`], which
    /// tests replace to reach the pre-fork refusal on any build.
    fork_active: fn(Epoch) -> bool,
}

impl WorkerCountPreflight {
    /// A pre-flight for a node that configures `configured` workers.
    pub(super) fn new(configured: usize, key_config: KeyConfig, shortfall: Gauge) -> Self {
        Self {
            configured,
            key_config,
            shortfall,
            last_logged: None,
            fork_active: multi_workers_fork_active,
        }
    }

    /// Record one read of the pending on-chain worker count, taken at `now` during `epoch`.
    ///
    /// Sets the gauge to the number of missing entries, 0 when the config covers the count.
    /// While entries are missing it logs an error that names the action, on the first read that
    /// finds the shortfall, whenever the pending count changes, and every
    /// [`SHORTFALL_LOG_REPEAT`] while it lasts. A failed read is logged at debug and leaves the
    /// gauge as it was.
    ///
    /// The action depends on the next epoch. Once the multi-workers fork is active there, the
    /// missing entries are the fix. Before it, epoch entry refuses any count above one whatever
    /// the config lists (`check_worker_count_fork`), so the error says the count has to be set
    /// back instead of asking for entries that would not help.
    pub(super) fn record(&mut self, epoch: Epoch, pending: StateReadResult<usize>, now: Instant) {
        let pending = match pending {
            Ok(pending) => pending,
            Err(error) => {
                debug!(target: "epoch-manager", %error, epoch, "worker-count pre-flight read failed");
                return;
            }
        };
        let missing = pending.saturating_sub(self.configured);
        self.shortfall.set(missing as f64);
        if missing == 0 {
            self.last_logged = None;
            return;
        }
        let due = self.last_logged.is_none_or(|(logged, at)| {
            logged != pending || now.saturating_duration_since(at) >= SHORTFALL_LOG_REPEAT
        });
        if due {
            let configured = self.configured;
            let next_epoch = epoch.saturating_add(1);
            if !(self.fork_active)(next_epoch) {
                error!(
                    target: "epoch-manager",
                    configured,
                    pending_on_chain = pending,
                    epoch,
                    "ACTION REQUIRED: governance has set the worker count to {pending}, but the \
                     multi-workers fork is not active at epoch {next_epoch}, where the pre-fork \
                     layout runs exactly one worker. Every node stops when it enters that epoch, \
                     and adding workers to node-info.yaml does not help: the count has to be set \
                     back to 1 before the boundary."
                );
                self.last_logged = Some((pending, now));
                return;
            }
            error!(
                target: "epoch-manager",
                configured,
                pending_on_chain = pending,
                epoch,
                "ACTION REQUIRED: governance has set the worker count to {pending} but node-info.yaml \
                 lists {configured} workers, so this node will stop when it enters the next epoch. \
                 Before the boundary, {}",
                missing_worker_entries(&self.key_config, configured, pending)
            );
            self.last_logged = Some((pending, now));
        }
    }
}

/// Run `preflight` on `spawner` every [`PREFLIGHT_INTERVAL`], starting at once.
///
/// Spawned on the epoch's task spawner, so it ends with the epoch. Each pass reads `WorkerConfigs`
/// at the canonical tip. The task never returns, and it is not critical, so it cannot end the
/// epoch either.
pub(super) fn spawn_worker_count_preflight(
    spawner: &TaskSpawner,
    reth_env: RethEnv,
    mut preflight: WorkerCountPreflight,
    epoch: Epoch,
) {
    spawner.spawn_task("worker-count pre-flight", async move {
        let mut interval = tokio::time::interval(PREFLIGHT_INTERVAL);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            let tip = reth_env.canonical_tip();
            let pending =
                reth_env.get_worker_fee_configs_at_block(tip.hash()).map(|(count, _)| count);
            preflight.record(epoch, pending, Instant::now());
        }
    });
}

#[cfg(test)]
mod tests {
    use super::{WorkerCountPreflight, SHORTFALL_LOG_REPEAT};
    use crate::{manager::node::tests::worker_key_config, metrics::EpochMetrics};
    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
    use parking_lot::Mutex;
    use std::{fmt, sync::Arc, time::Instant};
    use tn_reth::error::StateReadError;
    use tracing::{
        field::{Field, Visit},
        span,
        subscriber::Interest,
        Event, Level, Metadata, Subscriber,
    };

    /// The error lines logged under `epoch-manager` on the test's thread.
    #[derive(Clone, Default)]
    struct ErrorLines(Arc<Mutex<Vec<String>>>);

    impl ErrorLines {
        /// Every message captured so far, oldest first.
        fn take(&self) -> Vec<String> {
            std::mem::take(&mut *self.0.lock())
        }
    }

    impl Subscriber for ErrorLines {
        fn register_callsite(&self, _metadata: &'static Metadata<'static>) -> Interest {
            // ask per event: the callsite cache is process-wide
            Interest::sometimes()
        }

        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            metadata.is_event()
                && metadata.target() == "epoch-manager"
                && *metadata.level() == Level::ERROR
        }

        fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
            span::Id::from_u64(1)
        }

        fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

        fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

        fn event(&self, event: &Event<'_>) {
            /// Keeps an event's `message` field.
            struct Message(String);
            impl Visit for Message {
                fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
                    if field.name() == "message" {
                        self.0 = format!("{value:?}");
                    }
                }
            }
            let mut message = Message(String::new());
            event.record(&mut message);
            self.0.lock().push(message.0);
        }

        fn enter(&self, _span: &span::Id) {}

        fn exit(&self, _span: &span::Id) {}
    }

    /// The value of `tn_epoch.worker_count_shortfall` in `snapshotter`'s registry, if it was set.
    fn shortfall(snapshotter: &Snapshotter) -> Option<f64> {
        snapshotter.snapshot().into_vec().into_iter().find_map(|(key, _, _, value)| {
            match (key.key().name() == "tn_epoch.worker_count_shortfall", value) {
                (true, DebugValue::Gauge(gauge)) => Some(gauge.0),
                _ => None,
            }
        })
    }

    /// A shortfall sets the gauge and logs an error that names each missing worker; a covered
    /// count clears the gauge and logs nothing (#1400).
    #[test]
    fn preflight_warns_and_sets_gauge_only_when_short() {
        let lines = ErrorLines::default();
        let _guard = tracing::subscriber::set_default(lines.clone());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let gauge = metrics::with_local_recorder(&recorder, || {
            EpochMetrics::new_with_labels(Vec::<metrics::Label>::new()).worker_count_shortfall
        });
        let keys = worker_key_config();
        let mut preflight = WorkerCountPreflight::new(2, keys.clone(), gauge);
        // the add-entries action, on any build: adiri builds activate the fork late
        preflight.fork_active = |_| true;
        let start = Instant::now();

        // the config covers the count, with a surplus entry too
        preflight.record(7, Ok(2), start);
        preflight.record(7, Ok(1), start);
        assert_eq!(shortfall(&snapshotter), Some(0.0));
        assert_eq!(lines.take(), Vec::<String>::new());

        // governance raises the count past the config
        preflight.record(7, Ok(4), start);
        assert_eq!(shortfall(&snapshotter), Some(2.0));
        let logged = lines.take();
        let [line] = logged.as_slice() else { panic!("expected one error line: {logged:?}") };
        assert!(line.starts_with("ACTION REQUIRED: governance has set the worker count to 4"));
        assert!(line.contains("lists 2 workers"), "{line}");
        [2, 3].into_iter().for_each(|worker_id| {
            let entry = format!(
                "worker {worker_id} `network_key: {}`",
                keys.worker_network_public_key(worker_id)
            );
            assert!(line.contains(&entry), "{line} must name {entry}");
        });
        assert!(!line.contains("worker 1 `") && !line.contains("worker 4 `"), "{line}");

        // the same shortfall repeats only after the repeat interval; a read failure changes
        // nothing
        preflight.record(7, Ok(4), start);
        preflight.record(7, Err(StateReadError::Provider("injected".to_owned())), start);
        assert_eq!(shortfall(&snapshotter), Some(2.0));
        assert_eq!(lines.take(), Vec::<String>::new());
        preflight.record(7, Ok(4), start + SHORTFALL_LOG_REPEAT);
        assert_eq!(lines.take().len(), 1);

        // the config covers the count again
        preflight.record(7, Ok(2), start + SHORTFALL_LOG_REPEAT);
        assert_eq!(shortfall(&snapshotter), Some(0.0));
        assert_eq!(lines.take(), Vec::<String>::new());
    }

    /// Before the multi-workers fork the next epoch refuses any count above one whatever the
    /// config lists, so the pre-flight sets the gauge but asks for the count to be set back,
    /// not for entries that would not help (#1400).
    #[test]
    fn preflight_before_the_fork_asks_for_the_count_back() {
        let lines = ErrorLines::default();
        let _guard = tracing::subscriber::set_default(lines.clone());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let gauge = metrics::with_local_recorder(&recorder, || {
            EpochMetrics::new_with_labels(Vec::<metrics::Label>::new()).worker_count_shortfall
        });
        let mut preflight = WorkerCountPreflight::new(1, worker_key_config(), gauge);
        preflight.fork_active = |epoch| epoch > 8;

        // the fork is not active at epoch 8, the next one
        preflight.record(7, Ok(2), Instant::now());
        assert_eq!(shortfall(&snapshotter), Some(1.0));
        let logged = lines.take();
        let [line] = logged.as_slice() else { panic!("expected one error line: {logged:?}") };
        assert!(line.contains("multi-workers fork is not active at epoch 8"), "{line}");
        assert!(line.contains("set back to 1"), "{line}");
        assert!(!line.contains("add an entry"), "{line}");

        // from epoch 9 on the fork is active, so the entries are the fix again
        preflight.record(8, Ok(3), Instant::now());
        let logged = lines.take();
        let [line] = logged.as_slice() else { panic!("expected one error line: {logged:?}") };
        assert!(line.contains("add an entry"), "{line}");
    }
}
