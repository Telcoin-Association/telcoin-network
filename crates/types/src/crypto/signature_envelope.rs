//! The module gives the sizes of the authentication envelope per scheme and spend kind.
//!
//! It also gives the bytes per transaction and the number of transactions per batch.
//!
//! All sizes are raw: the signature and public key bytes before transaction encoding. An EIP-1559
//! transaction encodes the 65-byte secp256k1 signature as 67 bytes (r, s and the parity, each with
//! an RLP prefix), a 2,420-byte signature string takes a 3-byte RLP prefix, and the algorithm byte
//! of discussion #1952 is not counted.
//!
//! The post-quantum sizes are from FIPS 204 (ML-DSA-44, ML-DSA-65) and from the EIP-8052
//! precompile input encoding (Falcon-512).
//!
//! A batch is bounded by two limits: `max_batch_size` in bytes and `max_batch_gas` in gas.
//! [`tx_ceiling`] applies both; [`bytes_ceiling`] and [`gas_ceiling`] give each one on its own.
//!
//! The module is a public submodule, so its names stay out of the crate root:
//!
//! ```
//! use tn_types::signature_envelope::{
//!     tx_ceiling, SignatureScheme, SpendKind, TxBodyBytes, TxGas,
//! };
//!
//! let ceiling = tx_ceiling(
//!     SignatureScheme::MlDsa44,
//!     SpendKind::First,
//!     TxBodyBytes::new(0),
//!     TxGas::new(21_000),
//!     0,
//! );
//! assert_eq!(ceiling, 267);
//! ```

use crate::{max_batch_gas, max_batch_size, Epoch};

/// Selects the signature scheme of a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignatureScheme {
    /// The secp256k1 ECDSA signature scheme.
    Secp256k1Ecdsa,
    /// The ML-DSA-44 signature scheme (FIPS 204, security category 2).
    ///
    /// EIP-8051 covers ML-DSA-65 and ML-DSA-87 only. The variant stays because discussion #1952
    /// sizes the envelope with ML-DSA-44.
    MlDsa44,
    /// The ML-DSA-65 signature scheme (FIPS 204, security category 3), the parameter set that
    /// EIP-8051 covers.
    MlDsa65,
    /// The Falcon-512 signature scheme.
    Falcon512,
}

impl SignatureScheme {
    /// Returns the raw signature size in bytes for this scheme.
    pub const fn signature_bytes(self) -> usize {
        match self {
            SignatureScheme::Secp256k1Ecdsa => 65,
            SignatureScheme::MlDsa44 => 2420,
            SignatureScheme::MlDsa65 => 3309,
            SignatureScheme::Falcon512 => 666,
        }
    }

    /// Returns the raw public key bytes that a first spend must carry for this scheme.
    ///
    /// The value is 0 for secp256k1 ECDSA, because the key is recovered from the signature.
    /// The Falcon-512 value is the 896-byte key of the EIP-8052 precompile input encoding; the
    /// Falcon reference encoding adds one header byte, 897 bytes in all.
    pub const fn public_key_bytes(self) -> usize {
        match self {
            SignatureScheme::Secp256k1Ecdsa => 0,
            SignatureScheme::MlDsa44 => 1312,
            SignatureScheme::MlDsa65 => 1952,
            SignatureScheme::Falcon512 => 896,
        }
    }
}

/// Selects the spend kind of a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpendKind {
    /// The sender's first spend: the envelope carries the key unless the scheme recovers it.
    First,
    /// The key is already known on chain, the envelope carries the signature only.
    Repeat,
}

/// The byte length of the transaction outside the authentication envelope.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxBodyBytes(usize);

impl TxBodyBytes {
    /// Creates a new TxBodyBytes from the given byte length.
    pub const fn new(bytes: usize) -> Self {
        Self(bytes)
    }

    /// Returns the byte length of the transaction outside the authentication envelope.
    pub const fn get(self) -> usize {
        self.0
    }
}

/// The gas limit of one transaction: the gas that it counts against the batch gas limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxGas(u64);

impl TxGas {
    /// Creates a new TxGas from the given gas amount.
    pub const fn new(gas: u64) -> Self {
        Self(gas)
    }

    /// Returns the gas amount.
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Returns the raw authentication envelope byte size for the scheme and spend kind.
///
/// The transaction encoding adds an RLP prefix to each byte string, and discussion #1952 adds
/// one algorithm byte. Neither is counted here.
pub const fn auth_bytes(scheme: SignatureScheme, spend: SpendKind) -> usize {
    match spend {
        SpendKind::First => scheme.signature_bytes().saturating_add(scheme.public_key_bytes()),
        SpendKind::Repeat => scheme.signature_bytes(),
    }
}

/// Returns the total byte size of one transaction for the scheme, spend kind and body.
pub const fn per_tx_bytes(scheme: SignatureScheme, spend: SpendKind, body: TxBodyBytes) -> usize {
    body.get().saturating_add(auth_bytes(scheme, spend))
}

/// Returns the number of transactions of this shape that the batch byte limit admits at the epoch.
///
/// The batch gas limit is not applied. See [`tx_ceiling`] for both limits.
pub fn bytes_ceiling(
    scheme: SignatureScheme,
    spend: SpendKind,
    body: TxBodyBytes,
    epoch: Epoch,
) -> usize {
    max_batch_size(epoch).checked_div(per_tx_bytes(scheme, spend, body)).unwrap_or(0)
}

/// Returns the number of transactions with this gas limit that the batch gas limit admits at the
/// epoch.
///
/// The result is 0 for a gas limit of 0, and saturates at `usize::MAX` when the quotient does not
/// fit a `usize`.
pub fn gas_ceiling(gas: TxGas, epoch: Epoch) -> usize {
    max_batch_gas(epoch)
        .checked_div(gas.get())
        .map_or(0, |count| usize::try_from(count).unwrap_or(usize::MAX))
}

/// Returns the number of transactions of this shape that fit in one batch at the epoch.
///
/// A batch is bounded by its byte limit and by its gas limit, so the result is the smaller of
/// [`bytes_ceiling`] and [`gas_ceiling`]. With the intrinsic gas of a plain transfer, 21,000, the
/// gas limit admits 1,428 transactions and the byte limit binds only for a transaction wider than
/// 700 bytes: a secp256k1 transfer is gas bound until its body reaches 636 bytes, and a first-spend
/// ML-DSA-44 transaction with an empty body is bytes bound at 267.
pub fn tx_ceiling(
    scheme: SignatureScheme,
    spend: SpendKind,
    body: TxBodyBytes,
    gas: TxGas,
    epoch: Epoch,
) -> usize {
    bytes_ceiling(scheme, spend, body, epoch).min(gas_ceiling(gas, epoch))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The intrinsic gas of a plain transfer, the least gas a valid transaction can have.
    const MIN_TX_GAS: TxGas = TxGas::new(21_000);

    /// Every scheme and spend kind, in the order of the tables below.
    const SHAPES: [(SignatureScheme, SpendKind); 8] = [
        (SignatureScheme::Secp256k1Ecdsa, SpendKind::First),
        (SignatureScheme::Secp256k1Ecdsa, SpendKind::Repeat),
        (SignatureScheme::MlDsa44, SpendKind::First),
        (SignatureScheme::MlDsa44, SpendKind::Repeat),
        (SignatureScheme::MlDsa65, SpendKind::First),
        (SignatureScheme::MlDsa65, SpendKind::Repeat),
        (SignatureScheme::Falcon512, SpendKind::First),
        (SignatureScheme::Falcon512, SpendKind::Repeat),
    ];

    fn bytes_ceilings_at(body: usize) -> Vec<usize> {
        SHAPES
            .iter()
            .map(|&(scheme, spend)| bytes_ceiling(scheme, spend, TxBodyBytes::new(body), 0))
            .collect::<Vec<usize>>()
    }

    fn secp_repeat_ceiling(body: usize) -> usize {
        tx_ceiling(
            SignatureScheme::Secp256k1Ecdsa,
            SpendKind::Repeat,
            TxBodyBytes::new(body),
            MIN_TX_GAS,
            0,
        )
    }

    #[test]
    fn auth_bytes_table() {
        let auth: Vec<usize> =
            SHAPES.iter().map(|&(scheme, spend)| auth_bytes(scheme, spend)).collect::<Vec<usize>>();
        assert_eq!(auth, vec![65, 65, 3732, 2420, 5261, 3309, 1562, 666]);
    }

    #[test]
    fn recovery_makes_secp_first_and_repeat_spends_equal() {
        assert_eq!(
            auth_bytes(SignatureScheme::Secp256k1Ecdsa, SpendKind::First),
            auth_bytes(SignatureScheme::Secp256k1Ecdsa, SpendKind::Repeat)
        );
    }

    #[test]
    fn bytes_ceiling_table_at_body_0() {
        assert_eq!(bytes_ceilings_at(0), vec![15384, 15384, 267, 413, 190, 302, 640, 1501]);
    }

    #[test]
    fn bytes_ceiling_table_at_body_200() {
        assert_eq!(bytes_ceilings_at(200), vec![3773, 3773, 254, 381, 183, 284, 567, 1154]);
    }

    #[test]
    fn full_body_leaves_no_room() {
        assert_eq!(
            bytes_ceiling(
                SignatureScheme::Secp256k1Ecdsa,
                SpendKind::Repeat,
                TxBodyBytes::new(1_000_000),
                0
            ),
            0
        );
    }

    #[test]
    fn body_plus_signature_fills_once() {
        assert_eq!(
            bytes_ceiling(
                SignatureScheme::Secp256k1Ecdsa,
                SpendKind::Repeat,
                TxBodyBytes::new(999_935),
                0
            ),
            1
        );
    }

    #[test]
    fn gas_floor_holds_1428_transactions() {
        assert_eq!(gas_ceiling(MIN_TX_GAS, 0), 1428);
    }

    #[test]
    fn secp_ceiling_is_gas_bound_for_small_bodies() {
        let ceilings: Vec<usize> =
            [0, 200, 50].iter().map(|&body| secp_repeat_ceiling(body)).collect::<Vec<usize>>();
        assert_eq!(ceilings, vec![1428, 1428, 1428]);
    }

    #[test]
    fn falcon_repeat_ceiling_is_gas_bound() {
        let body = TxBodyBytes::new(0);
        assert_eq!(
            tx_ceiling(SignatureScheme::Falcon512, SpendKind::Repeat, body, MIN_TX_GAS, 0),
            1428
        );
    }

    #[test]
    fn ml_dsa_44_first_spend_is_bytes_bound() {
        let body = TxBodyBytes::new(0);
        let at_min_gas =
            tx_ceiling(SignatureScheme::MlDsa44, SpendKind::First, body, MIN_TX_GAS, 0);
        let at_112k_gas =
            tx_ceiling(SignatureScheme::MlDsa44, SpendKind::First, body, TxGas::new(112_000), 0);
        assert_eq!((at_min_gas, at_112k_gas), (267, 267));
    }

    #[test]
    fn ml_dsa_65_ceilings_at_body_0() {
        let body = TxBodyBytes::new(0);
        let first = tx_ceiling(SignatureScheme::MlDsa65, SpendKind::First, body, MIN_TX_GAS, 0);
        let repeat = tx_ceiling(SignatureScheme::MlDsa65, SpendKind::Repeat, body, MIN_TX_GAS, 0);
        assert_eq!((first, repeat), (190, 302));
    }

    #[test]
    fn secp_crossover_from_gas_to_bytes_at_body_636() {
        assert_eq!((secp_repeat_ceiling(635), secp_repeat_ceiling(636)), (1428, 1426));
    }

    #[test]
    fn secp_ceiling_is_gas_bound_below_the_crossover() {
        assert!((0..636usize).all(|body| secp_repeat_ceiling(body) == 1428));
    }

    #[test]
    fn ml_dsa_44_first_spends_fit_five_times_fewer_than_plain_transfers() {
        let transfers = secp_repeat_ceiling(50);
        let body = TxBodyBytes::new(0);
        let first_spends =
            tx_ceiling(SignatureScheme::MlDsa44, SpendKind::First, body, MIN_TX_GAS, 0);
        assert_eq!(transfers.checked_div(first_spends), Some(5));
    }

    #[test]
    fn first_spend_ceiling_is_within_repeat_ceiling_for_pq_schemes() {
        let pq = [SignatureScheme::MlDsa44, SignatureScheme::MlDsa65, SignatureScheme::Falcon512];
        assert!((0..1024usize).all(|body| {
            let body = TxBodyBytes::new(body);
            pq.iter().all(|&scheme| {
                bytes_ceiling(scheme, SpendKind::First, body, 0)
                    <= bytes_ceiling(scheme, SpendKind::Repeat, body, 0)
            })
        }));
    }

    #[test]
    fn secp_ceiling_dominates_pq_repeat_ceilings() {
        let pq = [SignatureScheme::MlDsa44, SignatureScheme::MlDsa65, SignatureScheme::Falcon512];
        assert!((0..1024usize).all(|body| {
            let body = TxBodyBytes::new(body);
            let secp = bytes_ceiling(SignatureScheme::Secp256k1Ecdsa, SpendKind::Repeat, body, 0);
            pq.iter().all(|&scheme| bytes_ceiling(scheme, SpendKind::Repeat, body, 0) <= secp)
        }));
    }

    #[test]
    fn ceiling_is_monotone_in_body() {
        assert!((0..1024usize).all(|body| {
            let body_bytes = TxBodyBytes::new(body);
            let bigger_bytes = TxBodyBytes::new(body + 1);
            bytes_ceiling(SignatureScheme::MlDsa44, SpendKind::First, bigger_bytes, 0)
                <= bytes_ceiling(SignatureScheme::MlDsa44, SpendKind::First, body_bytes, 0)
                && bytes_ceiling(
                    SignatureScheme::Secp256k1Ecdsa,
                    SpendKind::Repeat,
                    bigger_bytes,
                    0,
                ) <= bytes_ceiling(
                    SignatureScheme::Secp256k1Ecdsa,
                    SpendKind::Repeat,
                    body_bytes,
                    0,
                )
        }));
    }

    #[test]
    fn ceiling_is_bounded_by_both_limits() {
        let by_gas = gas_ceiling(MIN_TX_GAS, 0);
        assert!((0..1024usize).all(|body| {
            let body = TxBodyBytes::new(body);
            SHAPES.iter().all(|&(scheme, spend)| {
                let by_bytes = bytes_ceiling(scheme, spend, body, 0);
                tx_ceiling(scheme, spend, body, MIN_TX_GAS, 0) == by_bytes.min(by_gas)
            })
        }));
    }

    #[test]
    fn ml_dsa_first_spend_ceiling_at_body_110() {
        assert_eq!(
            bytes_ceiling(SignatureScheme::MlDsa44, SpendKind::First, TxBodyBytes::new(110), 0),
            260
        );
    }

    #[test]
    fn ml_dsa_repeat_spend_ceiling_at_body_110() {
        assert_eq!(
            bytes_ceiling(SignatureScheme::MlDsa44, SpendKind::Repeat, TxBodyBytes::new(110), 0),
            395
        );
    }
}
