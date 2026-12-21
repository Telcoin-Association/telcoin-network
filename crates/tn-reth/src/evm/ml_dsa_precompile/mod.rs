//! ML-DSA-65 signature verification precompile (EIP-8051 draft, address `0x25`).
//!
//! # Input and output
//!
//! The input is exactly 5293 bytes: message (32 bytes), then signature (3309 bytes), then public
//! key (1952 bytes, FIPS 204 encoding). The output is one 32-byte word. The word is 1 when the
//! signature verifies and 0 in every other case. A wrong input length gives 0. It does not revert.
//!
//! # Gas
//!
//! The cost is a flat 17,000 gas. The precompile charges it before it reads the input. A call
//! with less gas fails with `PrecompileError::OutOfGas`. A call with nonzero value fails with
//! `PrecompileError::Other`.
//!
//! # Verification
//!
//! Verification is pure ML-DSA with the empty context string (not HashML-DSA). The AWS-LC
//! library does the work through `aws_lc_rs::signature`. This module only verifies. It holds no
//! keys and it signs nothing.
//!
//! # Activation
//!
//! [`ml_dsa_precompile_active`] is the arming switch. The EVM factory registers the precompile
//! only from the Osaka spec. No Telcoin network sets an Osaka time today, so the precompile is
//! dormant on every network until a fork schedules Osaka. The test harness always registers it.

use alloy_evm::precompiles::{DynPrecompile, PrecompileInput, PrecompilesMap};
use aws_lc_rs::signature::{UnparsedPublicKey, ML_DSA_65};
use reth_revm::{
    precompile::{PrecompileError, PrecompileId, PrecompileOutput, PrecompileResult},
    primitives::hardfork::SpecId,
};
use tn_types::{Address, B256, U256};

/// Address of the ML-DSA-65 verification precompile: `0x25` (EIP-8051).
pub const ML_DSA_65_PRECOMPILE_ADDRESS: Address = Address::with_last_byte(0x25);

/// Flat gas cost of one ML-DSA-65 verification (EIP-8051).
const ML_DSA_65_GAS: u64 = 17_000;

/// Length of the message in bytes.
const ML_DSA_65_MESSAGE_LEN: usize = 32;

/// Length of an ML-DSA-65 signature in bytes (FIPS 204).
const ML_DSA_65_SIGNATURE_LEN: usize = 3_309;

/// Length of an ML-DSA-65 public key in bytes (FIPS 204).
const ML_DSA_65_PUBLIC_KEY_LEN: usize = 1_952;

/// Length of the full input in bytes: message, then signature, then public key.
const ML_DSA_65_INPUT_LEN: usize = 5_293;

/// The error text for a call that carries nonzero value. The text is diagnostic only.
const NON_PAYABLE_CALL_VALUE: &str = "call value: ml-dsa-65 verify is not payable";

/// Returns `true` when the ML-DSA-65 precompile is active for `spec_id`.
///
/// The precompile is active from Osaka. Telcoin networks set no Osaka time today, so this returns
/// `false` on every network until a fork schedules Osaka.
pub fn ml_dsa_precompile_active(spec_id: SpecId) -> bool {
    spec_id >= SpecId::OSAKA
}

/// Registers the ML-DSA-65 precompile at [`ML_DSA_65_PRECOMPILE_ADDRESS`] in the given map.
///
/// The caller decides when to register. The EVM factory calls this only when
/// [`ml_dsa_precompile_active`] returns `true`.
///
/// Registration uses [`DynPrecompile::new_stateful`] on purpose. The result depends on
/// [`PrecompileInput::value`], and the engine-tree precompile cache of reth keys entries on
/// calldata alone. Only `new_stateful` keeps this address out of that cache. Do not change it to
/// [`DynPrecompile::new`].
pub fn add_ml_dsa_precompile(map: &mut PrecompilesMap) {
    map.apply_precompile(&ML_DSA_65_PRECOMPILE_ADDRESS, move |_| {
        Some(DynPrecompile::new_stateful(PrecompileId::Custom("ml_dsa_65".into()), move |input| {
            ml_dsa_precompile(input)
        }))
    });
}

/// Precompile entry point. Rejects nonzero call value, then charges gas and verifies.
fn ml_dsa_precompile(input: PrecompileInput<'_>) -> PrecompileResult {
    reject_call_value(input.value)?;
    metered_verify(input.data, input.gas)
}

/// Rejects a call that carries nonzero value. The precompile is not payable.
///
/// Split out from `ml_dsa_precompile` so a unit test can call it without a `PrecompileInput`.
fn reject_call_value(value: U256) -> Result<(), PrecompileError> {
    (value == U256::ZERO)
        .then_some(())
        .ok_or_else(|| PrecompileError::Other(NON_PAYABLE_CALL_VALUE.into()))
}

/// Charges the flat gas cost, then verifies `data` and returns the 32-byte result word.
///
/// The charge comes first. A call with less than `ML_DSA_65_GAS` fails with
/// `PrecompileError::OutOfGas` whatever its bytes hold. A funded call always succeeds and always
/// costs `ML_DSA_65_GAS`, also when the signature is rejected.
fn metered_verify(data: &[u8], gas: u64) -> PrecompileResult {
    (gas >= ML_DSA_65_GAS).then_some(()).ok_or(PrecompileError::OutOfGas)?;
    Ok(PrecompileOutput::new(ML_DSA_65_GAS, outcome_word(&verify(data)).into()))
}

/// The three fields of a well-formed input, borrowed from the calldata.
#[derive(Debug, Clone, Copy)]
struct MlDsa65Input<'a> {
    message: &'a [u8; ML_DSA_65_MESSAGE_LEN],
    signature: &'a [u8],
    public_key: &'a [u8],
}

impl<'a> MlDsa65Input<'a> {
    /// Splits `data` into message, signature and public key.
    ///
    /// Returns `None` unless `data` is exactly `ML_DSA_65_INPUT_LEN` bytes long.
    fn parse(data: &'a [u8]) -> Option<Self> {
        let (message, rest) = data.split_first_chunk::<ML_DSA_65_MESSAGE_LEN>()?;
        let (signature, public_key) = rest.split_at_checked(ML_DSA_65_SIGNATURE_LEN)?;
        (data.len() == ML_DSA_65_INPUT_LEN && public_key.len() == ML_DSA_65_PUBLIC_KEY_LEN)
            .then_some(Self { message, signature, public_key })
    }
}

/// Why a verification was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MlDsa65Rejection {
    /// The input is not exactly `ML_DSA_65_INPUT_LEN` bytes long.
    WrongLength,
    /// The library rejected the public key or the signature.
    SignatureRejected,
}

/// The result of one verification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MlDsa65Outcome {
    /// The signature is valid for the message under the public key.
    Verified,
    /// The input was rejected. Every rejection returns the zero word.
    Rejected(MlDsa65Rejection),
}

/// Parses `data` and verifies the signature with pure ML-DSA-65 and the empty context string.
fn verify(data: &[u8]) -> MlDsa65Outcome {
    MlDsa65Input::parse(data).map_or(
        MlDsa65Outcome::Rejected(MlDsa65Rejection::WrongLength),
        |input| {
            UnparsedPublicKey::new(&ML_DSA_65, input.public_key)
                .verify(input.message, input.signature)
                .map_or(MlDsa65Outcome::Rejected(MlDsa65Rejection::SignatureRejected), |()| {
                    MlDsa65Outcome::Verified
                })
        },
    )
}

/// Encodes an outcome in the 32-byte output word: 1 for verified, 0 for every rejection.
fn outcome_word(outcome: &MlDsa65Outcome) -> B256 {
    match outcome {
        MlDsa65Outcome::Verified => B256::with_last_byte(1),
        MlDsa65Outcome::Rejected(
            MlDsa65Rejection::WrongLength | MlDsa65Rejection::SignatureRejected,
        ) => B256::ZERO,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::primitives::hex;
    use reth_revm::precompile::{PrecompileSpecId, Precompiles};

    /// One known-answer vector: a precompile input and the expected 32-byte output word.
    struct KatVector {
        input: Vec<u8>,
        expected: Vec<u8>,
    }

    /// Decodes one vector from a pair of lines: input hex, then expected word hex.
    fn kat_vector(pair: &[&str]) -> Result<KatVector, String> {
        let input = pair.first().ok_or("a vector has no input line")?;
        let expected = pair.get(1).ok_or("a vector has no expected line")?;
        Ok(KatVector {
            input: hex::decode(input).map_err(|e| e.to_string())?,
            expected: hex::decode(expected).map_err(|e| e.to_string())?,
        })
    }

    /// Parses the KAT file. Line 2k holds an input. Line 2k+1 holds its expected word.
    fn kat_vectors() -> Result<Vec<KatVector>, String> {
        include_str!("testdata/mldsa65_kat.txt")
            .lines()
            .collect::<Vec<&str>>()
            .chunks(2)
            .map(kat_vector)
            .collect()
    }

    /// Returns the input of the first vector whose expected word is 1.
    fn valid_input() -> Result<Vec<u8>, String> {
        kat_vectors()?
            .into_iter()
            .find(|vector| vector.expected == B256::with_last_byte(1).to_vec())
            .map(|vector| vector.input)
            .ok_or_else(|| "the KAT file holds no valid vector".to_string())
    }

    /// Returns a copy of `input` with every bit of the byte at `index` inverted.
    fn flipped(input: &[u8], index: usize) -> Vec<u8> {
        input.iter().enumerate().map(|(i, byte)| if i == index { !byte } else { *byte }).collect()
    }

    /// Returns `true` when `result` is a success that costs the flat gas and returns `word`.
    fn charged_with(result: PrecompileResult, word: &[u8]) -> bool {
        result.is_ok_and(|out| out.gas_used == ML_DSA_65_GAS && out.bytes.to_vec() == word)
    }

    /// Every KAT vector returns its own expected word. A funded call costs the flat gas.
    #[test]
    fn kat_vector_verifies() -> Result<(), String> {
        let vectors = kat_vectors()?;
        assert!(valid_input().is_ok(), "the KAT file holds at least one valid vector");
        assert!(vectors
            .iter()
            .all(|v| charged_with(metered_verify(&v.input, ML_DSA_65_GAS), &v.expected)));
        Ok(())
    }

    /// An input that is not exactly 5293 bytes long is rejected with `WrongLength`. Its word is 0.
    #[test]
    fn wrong_length_returns_zero() -> Result<(), String> {
        let valid = valid_input()?;
        let short = valid.iter().copied().take(ML_DSA_65_INPUT_LEN - 1).collect::<Vec<u8>>();
        let long = valid.iter().copied().chain(std::iter::once(0)).collect::<Vec<u8>>();
        let wrong = MlDsa65Outcome::Rejected(MlDsa65Rejection::WrongLength);
        assert_eq!(verify(&[]), wrong);
        assert_eq!(verify(&short), wrong);
        assert_eq!(verify(&long), wrong);
        assert_eq!(outcome_word(&wrong), B256::ZERO);
        Ok(())
    }

    /// A valid vector with one inverted signature byte is rejected. Its word is 0.
    #[test]
    fn flipped_signature_byte_returns_zero() -> Result<(), String> {
        let outcome = verify(&flipped(&valid_input()?, ML_DSA_65_MESSAGE_LEN));
        assert_eq!(outcome, MlDsa65Outcome::Rejected(MlDsa65Rejection::SignatureRejected));
        assert_eq!(outcome_word(&outcome), B256::ZERO);
        Ok(())
    }

    /// A valid vector with one inverted public key byte is rejected. Its word is 0.
    #[test]
    fn flipped_public_key_byte_returns_zero() -> Result<(), String> {
        let index = ML_DSA_65_MESSAGE_LEN + ML_DSA_65_SIGNATURE_LEN;
        let outcome = verify(&flipped(&valid_input()?, index));
        assert_eq!(outcome, MlDsa65Outcome::Rejected(MlDsa65Rejection::SignatureRejected));
        assert_eq!(outcome_word(&outcome), B256::ZERO);
        Ok(())
    }

    /// A valid vector with one inverted message byte is rejected. Its word is 0.
    #[test]
    fn flipped_message_byte_returns_zero() -> Result<(), String> {
        let outcome = verify(&flipped(&valid_input()?, 0));
        assert_eq!(outcome, MlDsa65Outcome::Rejected(MlDsa65Rejection::SignatureRejected));
        assert_eq!(outcome_word(&outcome), B256::ZERO);
        Ok(())
    }

    /// A call with less than the flat gas fails with `OutOfGas`. The bytes do not matter.
    #[test]
    fn out_of_gas_below_flat_cost() -> Result<(), String> {
        let valid = valid_input()?;
        assert!(matches!(
            metered_verify(&valid, ML_DSA_65_GAS - 1),
            Err(PrecompileError::OutOfGas)
        ));
        assert!(matches!(metered_verify(&[], 0), Err(PrecompileError::OutOfGas)));
        Ok(())
    }

    /// A rejected input still costs the flat gas and returns the zero word. Spare gas stays.
    #[test]
    fn flat_gas_charged_on_failure() -> Result<(), String> {
        let bad = flipped(&valid_input()?, ML_DSA_65_MESSAGE_LEN);
        let zero = B256::ZERO.to_vec();
        assert!(charged_with(metered_verify(&[], ML_DSA_65_GAS), &zero));
        assert!(charged_with(metered_verify(&bad, u64::MAX), &zero));
        Ok(())
    }

    /// A call with nonzero value is rejected with `PrecompileError::Other`. Zero value passes.
    #[test]
    fn nonzero_value_is_rejected() {
        assert!(reject_call_value(U256::ZERO).is_ok());
        assert!(matches!(reject_call_value(U256::from(1)), Err(PrecompileError::Other(_))));
    }

    /// The gate is off for the specs before Osaka. Telcoin networks run Prague today.
    #[test]
    fn gate_off_before_osaka() {
        assert!(!ml_dsa_precompile_active(SpecId::CANCUN));
        assert!(!ml_dsa_precompile_active(SpecId::PRAGUE));
    }

    /// The gate is on from Osaka. It stays on for the later specs.
    #[test]
    fn gate_on_from_osaka() {
        assert!(ml_dsa_precompile_active(SpecId::OSAKA));
        assert!(ml_dsa_precompile_active(SpecId::AMSTERDAM));
    }

    /// The stock Osaka precompile set of revm has nothing at `0x25`, so the address is free.
    #[test]
    fn address_absent_from_stock_osaka_set() {
        let stock = Precompiles::new(PrecompileSpecId::from_spec_id(SpecId::OSAKA));
        assert!(!stock.contains(&ML_DSA_65_PRECOMPILE_ADDRESS));
    }
}
