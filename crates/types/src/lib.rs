// SPDX-License-Identifier: Apache-2.0
#![allow(missing_docs)]

// Used in tests
#[cfg(test)]
use proptest as _;
#[cfg(test)]
use tn_storage as _;
#[cfg(test)]
use tn_test_utils_committee as _;

mod canonical_reader;
mod codec;
#[allow(clippy::mutable_key_type)]
mod committee;
pub mod consensus_chain_traits;
mod crypto;
pub mod database_traits;
pub mod gas_accumulator;
mod genesis;
mod helpers;
mod primary;
pub mod repack_monitor;
mod serde;
mod sync;
mod worker;
#[macro_use]
pub mod error;
pub mod forks;
pub mod test_hooks;

pub use self::serde::roaring_container_count;
pub use canonical_reader::*;
pub use codec::*;
pub use committee::*;
pub use consensus_chain_traits::*;
pub use crypto::*;
pub use database_traits::*;
pub use gas_accumulator::MIN_PROTOCOL_BASE_FEE;
pub use genesis::*;
pub use helpers::*;
pub use primary::*;
pub use sync::*;
// The task manager and the shutdown notifier live in tn-primitives, which the worker gateway
// depends on in place of this crate.
pub use tn_primitives::{notifier::*, task_manager::*};
pub use worker::*;
#[cfg(feature = "test-utils")]
pub mod test_utils;

// re-exports for easier maintainability
pub use alloy::{
    consensus::{
        constants::{EMPTY_OMMER_ROOT_HASH, EMPTY_RECEIPTS, EMPTY_TRANSACTIONS, EMPTY_WITHDRAWALS},
        proofs::calculate_transaction_root,
        transaction::TransactionMeta,
        BlockHeader, Header as ExecHeader, SignableTransaction, Transaction as TransactionTrait,
        TxEip1559,
    },
    eips::{
        eip1559::ETHEREUM_BLOCK_GAS_LIMIT_30M,
        eip2718::{Decodable2718, Encodable2718, Typed2718},
        eip4844::{env_settings::EnvKzgSettings, BlobAndProofV1, BlobTransactionSidecar},
        BlockHashOrNumber, BlockNumHash,
    },
    genesis::{Genesis, GenesisAccount},
    hex::{self, FromHex},
    primitives::{
        address, hex_literal, keccak256, Address, BlockHash, BlockNumber, Bloom, Bytes, Log,
        LogData, Sealable, TxHash, TxKind, TxNumber, B256, U160, U256,
    },
    rpc::types::{AccessList, Withdrawals},
    signers::Signature as EthSignature,
    sol,
    sol_types::{SolCall, SolType, SolValue},
};
pub use libp2p::{multiaddr::Protocol, Multiaddr};

pub use reth_ethereum_primitives::{EthPrimitives, Receipt, Transaction, TransactionSigned};
// The allowlist predicate and the pooled transaction type the worker gateway screens a
// submission with. Both come from tn-primitives, so the gateway and the node share one of each.
pub use tn_primitives::{batch_allowlisted_tx_type, PooledTransaction};

// This crate used to re-export `PooledTransaction` from reth-ethereum-primitives, which re-exports
// alloy's; tn-primitives names alloy's directly. This stops compiling if the two paths stop
// naming one type (reth dropping its re-export, or reth and this workspace resolving two alloy
// versions), so `tn_types::PooledTransaction` stays the type it was before the split.
const _: fn(PooledTransaction) -> reth_ethereum_primitives::PooledTransaction = |tx| tx;
pub use reth_primitives_traits::{
    Account, NodePrimitives, Recovered, RecoveredBlock, SealedHeader,
};

/// An Ethereum block over TN's transaction type. Same definition as the `Block` alias of
/// reth-primitives, which TN no longer depends on.
pub type Block<T = TransactionSigned, H = ExecHeader> = alloy::consensus::Block<T, H>;
/// A block body over TN's transaction type. Same definition as reth-primitives' `BlockBody`.
pub type BlockBody<T = TransactionSigned, H = ExecHeader> = alloy::consensus::BlockBody<T, H>;
/// A sealed block. Same definition as reth-primitives' `SealedBlock`.
pub type SealedBlock<B = Block> = reth_primitives_traits::SealedBlock<B>;
