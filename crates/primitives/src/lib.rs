// SPDX-License-Identifier: Apache-2.0
//! The part of `tn-types` that needs no node crate.
//!
//! `tn-types` re-exports everything here, so node code keeps using it through `tn_types`. The
//! worker gateway depends on this crate directly, which keeps the node's crates (libp2p, reth,
//! the consensus types) out of its build. It holds:
//!
//! - the task manager and the shutdown notifier ([`TaskManager`], [`Notifier`]),
//! - [`NodeForked`], the error the task manager carries across task boundaries,
//! - the transaction types the gateway decodes a submission with, and
//!   [`batch_allowlisted_tx_type`], the predicate the gateway shares with the batch builder, the
//!   batch validator and the node's RPC transaction forwarder.
//!
//! A dependency added here is added to the gateway's build. Keep it to crates the gateway
//! already compiles.

pub mod error;
pub mod notifier;
pub mod task_manager;

pub use error::NodeForked;
pub use notifier::*;
pub use task_manager::*;

pub use alloy_consensus::transaction::PooledTransaction;
pub use alloy_eips::eip2718::{Decodable2718, Typed2718};
pub use alloy_primitives::{hex, B256};

/// Whether a transaction's EIP-2718 type is on the batch executable allowlist
/// (legacy, EIP-2930, EIP-1559).
///
/// One predicate shared by the batch validator, the batch builder, the node's RPC
/// transaction forwarder and the worker gateway, so producers and validators can
/// never disagree on the set.
/// Deliberately fork-blind: uniform across chain configurations.
pub fn batch_allowlisted_tx_type<T: Typed2718>(tx: &T) -> bool {
    tx.is_legacy() || tx.is_eip2930() || tx.is_eip1559()
}

/// The calls the worker gateway's screen makes, under the features the gateway ships with.
///
/// The gateway is built alone, so alloy resolves with only the features this crate asks for.
/// The gateway's own tests cannot run that way: their fixtures need alloy's `full` set, and a
/// workspace run unifies features in any case. A test build of this package alone resolves alloy
/// as the shipped gateway does, and `lane_test_default` in `etc/ci-lanes.sh` runs it for that
/// reason, so a decode that came to depend on a feature would fail here.
#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::{
        BlobTransactionSidecar, SignableTransaction, Transaction, TxEip1559, TxEip2930, TxEip4844,
        TxEip4844WithSidecar, TxEip7702, TxLegacy,
    };
    use alloy_eips::{eip2718::Encodable2718, eip7594::BlobTransactionSidecarVariant};
    use alloy_primitives::{address, keccak256, Signature, TxKind, U256};

    /// Decoding does not recover the signer, so any well-formed signature will do.
    fn signature() -> Signature {
        Signature::new(U256::from(1), U256::from(1), false)
    }

    /// The signed transaction of EIP-155's worked example: nonce 9, chain id 1, one ether to the
    /// address that is the byte `0x35` twenty times.
    const EIP155_EXAMPLE: &str = "f86c098504a817c800825208943535353535353535353535353535353535353535880de0b6b3a76400008025a028ef61340bd939bc2195fe537567866003e1a15d3c71ff63e1590620aa636276a067cbe9d8997f761aecb703304b3800ccf555c9f3dc64214b297fb1966a3b6d83";

    #[test]
    fn decodes_and_allowlists_each_accepted_type() {
        let accepted = [
            PooledTransaction::Legacy(TxLegacy::default().into_signed(signature())),
            PooledTransaction::Eip2930(TxEip2930::default().into_signed(signature())),
            PooledTransaction::Eip1559(TxEip1559::default().into_signed(signature())),
        ];
        for (ty, tx) in accepted.into_iter().enumerate() {
            let raw = tx.encoded_2718();
            let decoded = PooledTransaction::decode_2718(&mut raw.as_slice()).expect("decodes");
            assert_eq!(usize::from(decoded.ty()), ty);
            assert!(batch_allowlisted_tx_type(&decoded), "type {ty}");
            assert_eq!(decoded.encoded_2718(), raw, "type {ty}");
            assert_eq!(*decoded.hash(), keccak256(&raw), "type {ty}");
        }
    }

    #[test]
    fn decodes_a_published_legacy_transaction() {
        let raw = hex::decode(EIP155_EXAMPLE).expect("fixture hex");
        let decoded = PooledTransaction::decode_2718(&mut raw.as_slice()).expect("decodes");
        assert!(decoded.is_legacy());
        assert!(batch_allowlisted_tx_type(&decoded));
        assert_eq!(decoded.chain_id(), Some(1));
        assert_eq!(decoded.nonce(), 9);
        assert_eq!(decoded.gas_limit(), 21_000);
        assert_eq!(decoded.value(), U256::from(10).pow(U256::from(18)));
        assert_eq!(
            decoded.kind(),
            TxKind::Call(address!("0x3535353535353535353535353535353535353535"))
        );
        assert_eq!(*decoded.hash(), keccak256(&raw));
    }

    #[test]
    fn decodes_and_refuses_a_type_outside_the_allowlist() {
        let tx = PooledTransaction::Eip7702(TxEip7702::default().into_signed(signature()));
        let raw = tx.encoded_2718();
        let decoded = PooledTransaction::decode_2718(&mut raw.as_slice()).expect("decodes");
        assert_eq!(decoded.ty(), 4);
        assert!(!batch_allowlisted_tx_type(&decoded));
    }

    /// An EIP-2718 type byte on its own, to ask the allowlist about types no transaction has.
    struct TypeByte(u8);

    impl Typed2718 for TypeByte {
        fn ty(&self) -> u8 {
            self.0
        }
    }

    /// The allowlist accepts types 0, 1 and 2 of all 256 type bytes. Asked about a decoded
    /// transaction it answers the same: for each type byte EIP-2718 allows (up to `0x7f`), a
    /// typed transaction decodes only under its own type.
    #[test]
    fn allowlists_exactly_three_of_every_type_byte() {
        let sidecar = BlobTransactionSidecarVariant::Eip4844(BlobTransactionSidecar::default());
        let blob = TxEip4844WithSidecar::from_tx_and_sidecar(TxEip4844::default(), sidecar);
        let typed = [
            PooledTransaction::Eip2930(TxEip2930::default().into_signed(signature())),
            PooledTransaction::Eip1559(TxEip1559::default().into_signed(signature())),
            PooledTransaction::Eip4844(blob.into_signed(signature())),
            PooledTransaction::Eip7702(TxEip7702::default().into_signed(signature())),
        ];
        for ty in 0..=u8::MAX {
            let accepted = matches!(ty, 0..=2);
            assert_eq!(batch_allowlisted_tx_type(&TypeByte(ty)), accepted, "type {ty}");
            if ty > 0x7f {
                continue;
            }
            for tx in &typed {
                let mut raw = tx.encoded_2718();
                raw[0] = ty;
                let screened = PooledTransaction::decode_2718(&mut raw.as_slice())
                    .ok()
                    .map(|decoded| batch_allowlisted_tx_type(&decoded));
                let own_type = tx.ty();
                let expected = (ty == own_type).then_some(accepted);
                assert_eq!(screened, expected, "type {own_type} sent as type {ty}");
            }
        }
    }

    #[test]
    fn refuses_a_truncated_transaction() {
        let raw = hex::decode(EIP155_EXAMPLE).expect("fixture hex");
        for len in [0, 1, raw.len() / 2, raw.len() - 1] {
            assert!(PooledTransaction::decode_2718(&mut &raw[..len]).is_err(), "length {len}");
        }
    }
}
