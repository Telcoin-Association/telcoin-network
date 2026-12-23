//! The module gives the sizes of the authentication envelope per scheme and spend kind.
//!
//! It also gives the bytes per transaction and the number of transactions per batch.
//!
//! The post-quantum sizes are from FIPS 204 (ML-DSA-44) and the Falcon specification (Falcon-512).

use crate::{max_batch_size, Epoch};

/// Selects the signature scheme of a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignatureScheme {
    /// The secp256k1 ECDSA signature scheme.
    Secp256k1Ecdsa,
    /// The ML-DSA-44 signature scheme.
    MlDsa44,
    /// The Falcon-512 signature scheme.
    Falcon512,
}

impl SignatureScheme {
    /// Returns the signature size in bytes for this scheme.
    pub const fn signature_bytes(self) -> usize {
        match self {
            SignatureScheme::Secp256k1Ecdsa => 65,
            SignatureScheme::MlDsa44 => 2420,
            SignatureScheme::Falcon512 => 666,
        }
    }

    /// Returns the bytes that a first spend must carry for the public key.
    ///
    /// The value is 0 for secp256k1 ECDSA, because the key is recovered from the signature.
    pub const fn public_key_bytes(self) -> usize {
        match self {
            SignatureScheme::Secp256k1Ecdsa => 0,
            SignatureScheme::MlDsa44 => 1312,
            SignatureScheme::Falcon512 => 897,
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

/// Returns the authentication envelope byte size for the scheme and spend kind.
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

/// Returns the number of transactions of this shape that fit in one batch at the epoch.
pub fn tx_ceiling(
    scheme: SignatureScheme,
    spend: SpendKind,
    body: TxBodyBytes,
    epoch: Epoch,
) -> usize {
    max_batch_size(epoch).checked_div(per_tx_bytes(scheme, spend, body)).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LAW_ORDER: [(SignatureScheme, SpendKind); 6] = [
        (SignatureScheme::Secp256k1Ecdsa, SpendKind::First),
        (SignatureScheme::Secp256k1Ecdsa, SpendKind::Repeat),
        (SignatureScheme::MlDsa44, SpendKind::First),
        (SignatureScheme::MlDsa44, SpendKind::Repeat),
        (SignatureScheme::Falcon512, SpendKind::First),
        (SignatureScheme::Falcon512, SpendKind::Repeat),
    ];

    #[test]
    fn auth_table_matches_the_laws() {
        let auth: Vec<usize> = LAW_ORDER
            .iter()
            .map(|&(scheme, spend)| auth_bytes(scheme, spend))
            .collect::<Vec<usize>>();
        assert_eq!(auth, vec![65, 65, 3732, 2420, 1563, 666]);
    }

    #[test]
    fn recovery_makes_secp_first_and_repeat_spends_equal() {
        assert_eq!(
            auth_bytes(SignatureScheme::Secp256k1Ecdsa, SpendKind::First),
            auth_bytes(SignatureScheme::Secp256k1Ecdsa, SpendKind::Repeat)
        );
    }

    #[test]
    fn ceiling_table_at_body_0() {
        let ceiling: Vec<usize> = LAW_ORDER
            .iter()
            .map(|&(scheme, spend)| tx_ceiling(scheme, spend, TxBodyBytes::new(0), 0))
            .collect::<Vec<usize>>();
        assert_eq!(ceiling, vec![15384, 15384, 267, 413, 639, 1501]);
    }

    #[test]
    fn ceiling_table_at_body_200() {
        let ceiling: Vec<usize> = LAW_ORDER
            .iter()
            .map(|&(scheme, spend)| tx_ceiling(scheme, spend, TxBodyBytes::new(200), 0))
            .collect::<Vec<usize>>();
        assert_eq!(ceiling, vec![3773, 3773, 254, 381, 567, 1154]);
    }

    #[test]
    fn full_body_leaves_no_room() {
        assert_eq!(
            tx_ceiling(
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
            tx_ceiling(
                SignatureScheme::Secp256k1Ecdsa,
                SpendKind::Repeat,
                TxBodyBytes::new(999_935),
                0
            ),
            1
        );
    }

    #[test]
    fn first_spend_ceiling_is_within_repeat_ceiling_for_pq_schemes() {
        assert!((0..1024usize).all(|body| {
            let body = TxBodyBytes::new(body);
            tx_ceiling(SignatureScheme::MlDsa44, SpendKind::First, body, 0)
                <= tx_ceiling(SignatureScheme::MlDsa44, SpendKind::Repeat, body, 0)
                && tx_ceiling(SignatureScheme::Falcon512, SpendKind::First, body, 0)
                    <= tx_ceiling(SignatureScheme::Falcon512, SpendKind::Repeat, body, 0)
        }));
    }

    #[test]
    fn secp_ceiling_dominates_pq_repeat_ceilings() {
        assert!((0..1024usize).all(|body| {
            let body = TxBodyBytes::new(body);
            tx_ceiling(SignatureScheme::MlDsa44, SpendKind::Repeat, body, 0)
                <= tx_ceiling(SignatureScheme::Secp256k1Ecdsa, SpendKind::Repeat, body, 0)
                && tx_ceiling(SignatureScheme::Falcon512, SpendKind::Repeat, body, 0)
                    <= tx_ceiling(SignatureScheme::Secp256k1Ecdsa, SpendKind::Repeat, body, 0)
        }));
    }

    #[test]
    fn ceiling_is_monotone_in_body() {
        assert!((0..1024usize).all(|body| {
            let body_bytes = TxBodyBytes::new(body);
            let bigger_bytes = TxBodyBytes::new(body + 1);
            tx_ceiling(SignatureScheme::MlDsa44, SpendKind::First, bigger_bytes, 0)
                <= tx_ceiling(SignatureScheme::MlDsa44, SpendKind::First, body_bytes, 0)
                && tx_ceiling(SignatureScheme::Secp256k1Ecdsa, SpendKind::Repeat, bigger_bytes, 0)
                    <= tx_ceiling(SignatureScheme::Secp256k1Ecdsa, SpendKind::Repeat, body_bytes, 0)
        }));
    }

    #[test]
    fn ml_dsa_first_spend_ceiling_at_body_110() {
        assert_eq!(
            tx_ceiling(SignatureScheme::MlDsa44, SpendKind::First, TxBodyBytes::new(110), 0),
            260
        );
    }

    #[test]
    fn ml_dsa_repeat_spend_ceiling_at_body_110() {
        assert_eq!(
            tx_ceiling(SignatureScheme::MlDsa44, SpendKind::Repeat, TxBodyBytes::new(110), 0),
            395
        );
    }
}
