//! The factory to create EVM environments.
//!
//! [`TNEvmFactory`] is the construction point for every EVM built through `TnEvmConfig`'s
//! factories: block execution (production and replay), the env layer's read-only and
//! system-call EVMs, and inspector-driven (tracing) EVMs. Both constructors —
//! `create_evm` and `create_evm_with_inspector` — install the TEL and BLS G1 precompiles on
//! top of the spec's stock precompile set, so the precompile surface is identical no matter
//! how an EVM was obtained. That uniformity is a determinism requirement: if a simulation or
//! read-only EVM saw a different precompile set than consensus execution, the same
//! transaction could produce different results on different paths and fork the chain.
//!
//! The ML-DSA-65 precompile has its own switch, the genesis key `mlDsaPrecompileTime`. The factory
//! holds the activation time, and both constructors compare it with the block timestamp through
//! the same `ml_dsa_precompile_active` gate, so the precompile set still matches on every path.
//! The default factory has no activation time and never adds the precompile.

use super::{
    bls_precompile::add_bls_precompile,
    ml_dsa_precompile::{add_ml_dsa_precompile, ml_dsa_precompile_active, MlDsaActivation},
    tel_precompile::add_telcoin_precompile,
    TNBlockExecutionCtx, TNBlockExecutor, TNContext as _, TNContextBuilder as _, TNEvm,
    TNEvmContext,
};
use alloy_evm::Database;
use reth_evm::{
    block::{BlockExecutorFactory, BlockExecutorFor},
    eth::{
        receipt_builder::{AlloyReceiptBuilder, ReceiptBuilder},
        spec::{EthExecutorSpec, EthSpec},
    },
    precompiles::PrecompilesMap,
    EvmEnv, EvmFactory, FromRecoveredTx, FromTxWithEncoded,
};
use reth_revm::{
    context::{
        result::{EVMError, HaltReason},
        BlockEnv, CfgEnv, TxEnv,
    },
    inspector::NoOpInspector,
    precompile::{PrecompileSpecId, Precompiles},
    primitives::hardfork::SpecId,
    Context, Inspector, State,
};
use tn_types::{Receipt, TransactionSigned};

/// Factory producing [`TNEvm`].
#[derive(Debug, Default, Clone, Copy)]
#[non_exhaustive]
pub struct TNEvmFactory {
    /// The time from which the ML-DSA-65 precompile is active. `None` means never.
    ml_dsa_activation: Option<MlDsaActivation>,
}

impl TNEvmFactory {
    /// Creates a factory that adds the ML-DSA-65 precompile from `ml_dsa_activation`.
    pub const fn new(ml_dsa_activation: Option<MlDsaActivation>) -> Self {
        Self { ml_dsa_activation }
    }
}

impl EvmFactory for TNEvmFactory {
    type Evm<DB: Database, I: Inspector<TNEvmContext<DB>>> = TNEvm<DB, I, Self::Precompiles>;
    type Context<DB: Database> = Context<BlockEnv, TxEnv, CfgEnv, DB>;
    type Tx = TxEnv;
    type Error<DBError: core::error::Error + Send + Sync + 'static> = EVMError<DBError>;
    type HaltReason = HaltReason;
    type Spec = SpecId;
    type BlockEnv = BlockEnv;
    type Precompiles = PrecompilesMap;

    // the `NoOpInspector` is part of the trait
    fn create_evm<DB: Database>(&self, db: DB, input: EvmEnv) -> Self::Evm<DB, NoOpInspector> {
        let spec_id = input.cfg_env.spec;
        let block_timestamp = input.block_env.timestamp;
        TNEvm {
            inner: Context::tn()
                .with_block(input.block_env)
                .with_cfg(input.cfg_env)
                .with_db(db)
                .build_with_inspector(NoOpInspector)
                .with_precompiles({
                    let mut map = PrecompilesMap::from_static(Precompiles::new(
                        PrecompileSpecId::from_spec_id(spec_id),
                    ));
                    add_telcoin_precompile(&mut map);
                    add_bls_precompile(&mut map);
                    if ml_dsa_precompile_active(self.ml_dsa_activation, block_timestamp) {
                        add_ml_dsa_precompile(&mut map);
                    }
                    map
                }),
            inspect: false,
        }
    }

    fn create_evm_with_inspector<DB: Database, I: Inspector<Self::Context<DB>>>(
        &self,
        db: DB,
        input: EvmEnv,
        inspector: I,
    ) -> Self::Evm<DB, I> {
        let spec_id = input.cfg_env.spec;
        let block_timestamp = input.block_env.timestamp;
        TNEvm {
            inner: Context::tn()
                .with_block(input.block_env)
                .with_cfg(input.cfg_env)
                .with_db(db)
                .build_with_inspector(inspector)
                .with_precompiles({
                    let mut map = PrecompilesMap::from_static(Precompiles::new(
                        PrecompileSpecId::from_spec_id(spec_id),
                    ));
                    add_telcoin_precompile(&mut map);
                    add_bls_precompile(&mut map);
                    if ml_dsa_precompile_active(self.ml_dsa_activation, block_timestamp) {
                        add_ml_dsa_precompile(&mut map);
                    }
                    map
                }),
            inspect: true,
        }
    }
}

/// Ethereum block executor factory.
#[derive(Debug, Clone, Default, Copy)]
pub struct TNBlockExecutorFactory<
    R = AlloyReceiptBuilder,
    Spec = EthSpec,
    EvmFactory = TNEvmFactory,
> {
    /// Receipt builder.
    receipt_builder: R,
    /// Chain specification.
    spec: Spec,
    /// EVM factory.
    evm_factory: EvmFactory,
}

// alloy-evm
impl<R, Spec, EvmFactory> TNBlockExecutorFactory<R, Spec, EvmFactory> {
    /// Creates a new [`TNBlockExecutorFactory`] with the given spec, [`EvmFactory`], and
    /// [`ReceiptBuilder`].
    pub const fn new(receipt_builder: R, spec: Spec, evm_factory: EvmFactory) -> Self {
        Self { receipt_builder, spec, evm_factory }
    }

    /// Exposes the receipt builder.
    pub const fn receipt_builder(&self) -> &R {
        &self.receipt_builder
    }

    /// Exposes the chain specification.
    pub const fn spec(&self) -> &Spec {
        &self.spec
    }

    /// Exposes the EVM factory.
    pub const fn evm_factory(&self) -> &EvmFactory {
        &self.evm_factory
    }
}

// alloy-evm
impl<R, Spec, EvmF> BlockExecutorFactory for TNBlockExecutorFactory<R, Spec, EvmF>
where
    R: ReceiptBuilder<Transaction = TransactionSigned, Receipt = Receipt>,
    Spec: EthExecutorSpec,
    EvmF: EvmFactory<Tx: FromRecoveredTx<TransactionSigned> + FromTxWithEncoded<TransactionSigned>>,
    Self: 'static,
{
    type EvmFactory = EvmF;
    type ExecutionCtx<'a> = TNBlockExecutionCtx;
    type Transaction = R::Transaction;
    type Receipt = R::Receipt;

    fn evm_factory(&self) -> &Self::EvmFactory {
        &self.evm_factory
    }

    fn create_executor<'a, DB, I>(
        &'a self,
        evm: EvmF::Evm<&'a mut State<DB>, I>,
        ctx: Self::ExecutionCtx<'a>,
    ) -> impl BlockExecutorFor<'a, Self, DB, I>
    where
        DB: Database + 'a,
        I: Inspector<EvmF::Context<&'a mut State<DB>>> + 'a,
    {
        TNBlockExecutor::new(evm, ctx, &self.spec, &self.receipt_builder)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evm::ml_dsa_precompile::ML_DSA_65_PRECOMPILE_ADDRESS;
    use reth_evm::Evm as _;
    use reth_revm::db::InMemoryDB;
    use tn_types::U256;

    /// The specs the gate is checked on: the one Telcoin networks run and the next one.
    const SPECS: [SpecId; 2] = [SpecId::PRAGUE, SpecId::OSAKA];

    /// Builds an environment on `spec` whose block carries `timestamp`.
    fn env_at(spec: SpecId, timestamp: u64) -> EvmEnv {
        EvmEnv::new(
            CfgEnv::new_with_spec(spec),
            BlockEnv { timestamp: U256::from(timestamp), ..Default::default() },
        )
    }

    /// Builds an EVM through both constructors and tells for each one whether `0x7e1…d5ab` is in
    /// its precompile set: `create_evm` first, then `create_evm_with_inspector`.
    fn ml_dsa_registered(factory: &TNEvmFactory, spec: SpecId, timestamp: u64) -> [bool; 2] {
        let registered = |map: &PrecompilesMap| {
            map.addresses().any(|address| *address == ML_DSA_65_PRECOMPILE_ADDRESS)
        };
        let plain = factory.create_evm(InMemoryDB::default(), env_at(spec, timestamp));
        let inspected = factory.create_evm_with_inspector(
            InMemoryDB::default(),
            env_at(spec, timestamp),
            NoOpInspector,
        );
        [registered(plain.precompiles()), registered(inspected.precompiles())]
    }

    /// The default factory never registers ML-DSA-65: not on Prague, not on Osaka, and not at
    /// the last possible timestamp.
    #[test]
    fn ml_dsa_absent_when_switch_is_unset() {
        let factory = TNEvmFactory::default();
        SPECS.into_iter().for_each(|spec| {
            [0, u64::MAX].into_iter().for_each(|timestamp| {
                assert_eq!(
                    ml_dsa_registered(&factory, spec, timestamp),
                    [false, false],
                    "unset switch, {spec:?}, timestamp {timestamp}"
                );
            });
        });
    }

    /// A factory with an activation time registers ML-DSA-65 from that block timestamp through
    /// both constructors. The spec does not matter: Prague and Osaka give the same result.
    #[test]
    fn ml_dsa_registered_from_the_switch_time_on_every_spec() {
        const START: u64 = 1_000;
        let factory = TNEvmFactory::new(Some(MlDsaActivation::at_timestamp(START)));
        SPECS.into_iter().for_each(|spec| {
            [(START - 1, false), (START, true), (u64::MAX, true)].into_iter().for_each(
                |(timestamp, active)| {
                    assert_eq!(
                        ml_dsa_registered(&factory, spec, timestamp),
                        [active, active],
                        "switch at {START}, {spec:?}, timestamp {timestamp}"
                    );
                },
            );
        });
    }
}
