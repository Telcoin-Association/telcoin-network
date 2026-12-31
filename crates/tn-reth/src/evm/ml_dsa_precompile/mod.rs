//! ML-DSA-65 signature verification precompile (EIP-8051 draft, address `0x7e1…d5ab`).
//!
//! # Input and output
//!
//! The input is exactly 5293 bytes: message (32 bytes), then signature (3309 bytes), then public
//! key (1952 bytes, FIPS 204 encoding). The output is one 32-byte word. The word is 1 when the
//! signature verifies and 0 in every other case. A wrong input length gives 0. It does not revert.
//!
//! There is one exception, and no input can cause it. If the library cannot set up the public key,
//! the precompile returns `PrecompileError::Fatal` and there is no output word (see
//! "Verification").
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
//! The library accepts a public key in two encodings: DER `SubjectPublicKeyInfo` and raw bytes.
//! It tries DER first. A raw key can start with the DER header of an ML-DSA-44 key, because the
//! first bytes of a raw key are the seed rho and any rho is valid. The library then reads that
//! key as ML-DSA-44 and rejects a valid signature. This module puts the fixed ML-DSA-65 DER
//! header in front of the 1952 raw bytes, so there is one way to read the key. The input layout
//! of the EIP does not change. The library parses one ML-DSA-65 key per call.
//!
//! The module fixes the header and the key length, and the library does not check the content of
//! the key when it parses it. So a parse can fail only inside the library, when a memory allocation
//! fails. That is a fault of this node and says nothing about the signature. A zero word would then
//! give this node a state that differs from its peers, so the error is fatal: it ends the execution
//! of the block and the engine stops.
//!
//! # Differences from the EIP
//!
//! - The address is `0x7e1…d5ab`, not the `0x25` of the draft (see
//!   [`ML_DSA_65_PRECOMPILE_ADDRESS`]).
//! - A call with nonzero value is rejected. The call fails and uses all the gas forwarded to it.
//!   `DELEGATECALL` keeps the value of the frame that makes it, so a `DELEGATECALL` from a function
//!   that received value fails the same way. The BLS precompile has the same rule.
//! - The library receives the public key with a DER header (see "Verification"). The result is the
//!   same for every key that the EIP accepts.
//!
//! # Activation
//!
//! The precompile has its own switch: the key `mlDsaPrecompileTime` in the `config` object of the
//! genesis file. The value is a block timestamp in whole seconds, written as a plain integer. The
//! EVM factory registers the precompile for each block whose timestamp is at or after that value
//! (see [`ml_dsa_precompile_active`]).
//!
//! The switch is unset by default, and unset means never. No genesis file in this repository sets
//! the key, so the precompile is dormant on every network. While it is dormant, `0x7e1…d5ab` is an
//! empty account. The switch does not depend on Osaka: a network can activate one without the
//! other.
//!
//! The key is not part of the genesis hash, so nodes do not detect a different value when they
//! connect. Nodes with different values agree until the first transaction that touches
//! `0x7e1…d5ab`, and then they compute different state. Every node of a network must use the same
//! value.
//!
//! # Arming constraints
//!
//! On a live network the time must be in the future, with enough margin for every validator,
//! observer and RPC node to run the release that carries it first. Nothing checks this: the node
//! accepts any timestamp, also one that has passed. Verify the time against the live chain at merge
//! and at tag time. If the time has passed before every node is upgraded, choose a later one.
//!
//! Never change the time after it has passed. A node that executes older blocks again with a
//! different time can compute different state for them.

use alloy::primitives::address;
use alloy_evm::precompiles::{DynPrecompile, PrecompileInput, PrecompilesMap};
use aws_lc_rs::signature::{ParsedPublicKey, ML_DSA_65};
use reth_chainspec::ChainSpec;
use reth_revm::precompile::{PrecompileError, PrecompileId, PrecompileOutput, PrecompileResult};
use tn_types::{Address, B256, U256};

/// Address of the ML-DSA-65 verification precompile:
/// `0x7e1000000000000000000000000000000000d5ab`.
///
/// How to read it:
///
/// - `7e1` reads as TEL. The TEL precompile at `0x7e1` has the same three digits.
/// - `d5a` reads as DSA.
/// - `b` stands for the parameter set 65: 6 + 5 = 11, which is `b` in hex.
///
/// The EIP-8051 draft puts the precompile at `0x25`. That address is provisional until the EIP is
/// scheduled for a network upgrade, and it lies in the low range that Ethereum uses for its own
/// precompiles. The EIP also requires EIP-7932, which this node does not implement.
pub const ML_DSA_65_PRECOMPILE_ADDRESS: Address =
    address!("7e1000000000000000000000000000000000d5ab");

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

/// The error text for a public key that the library cannot set up. The text is diagnostic only.
const KEY_SETUP_FAILED: &str = "ml-dsa-65: key setup failed";

/// The DER header of a `SubjectPublicKeyInfo` that holds an ML-DSA-65 key (RFC 5280, FIPS 204).
///
/// The 1952 raw key bytes come directly after it. In order, the header holds:
///
/// - `30 82 07b2`: SEQUENCE of 1970 bytes.
/// - `30 0b`, `06 09 6086480165030403 12`: the algorithm, OID 2.16.840.1.101.3.4.3.18 (ML-DSA-65).
/// - `03 82 07a1 00`: BIT STRING of 1953 bytes with no unused bits.
const ML_DSA_65_SPKI_PREFIX: [u8; 22] = [
    0x30, 0x82, 0x07, 0xb2, 0x30, 0x0b, 0x06, 0x09, 0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x03,
    0x12, 0x03, 0x82, 0x07, 0xa1, 0x00,
];

/// The key in the genesis `config` object that holds the activation time of the precompile.
const ML_DSA_PRECOMPILE_TIME_KEY: &str = "mlDsaPrecompileTime";

/// The block timestamp, in whole seconds, from which the ML-DSA-65 precompile is active.
///
/// A network that never activates the precompile has no such value (`None`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MlDsaActivation(u64);

impl MlDsaActivation {
    /// Activates the precompile for each block whose timestamp is at or after `timestamp`.
    pub const fn at_timestamp(timestamp: u64) -> Self {
        Self(timestamp)
    }

    /// Reads the activation time from the genesis `config` key `mlDsaPrecompileTime`.
    ///
    /// Returns `None` when the key is missing or null. Any other value that is not a whole number
    /// of seconds is an error, so a malformed value stops the node at startup. A misspelled key
    /// is not an error. It reads as unset.
    pub fn from_chain_spec(chain_spec: &ChainSpec) -> Result<Option<Self>, MlDsaActivationError> {
        chain_spec
            .genesis
            .config
            .extra_fields
            .get_deserialized::<Option<u64>>(ML_DSA_PRECOMPILE_TIME_KEY)
            .transpose()
            .map(|time| time.flatten().map(Self::at_timestamp))
            .map_err(MlDsaActivationError)
    }
}

/// The genesis `config` key `mlDsaPrecompileTime` holds a value that is not a block timestamp.
#[derive(Debug, thiserror::Error)]
#[error(
    "genesis config key `{key}` must be a block timestamp in whole seconds, written as an integer",
    key = ML_DSA_PRECOMPILE_TIME_KEY
)]
pub struct MlDsaActivationError(#[source] serde_json::Error);

/// Returns `true` when the ML-DSA-65 precompile is active in a block with `block_timestamp`.
///
/// `None` means that the network does not set the switch. The precompile is then never active.
pub fn ml_dsa_precompile_active(
    activation: Option<MlDsaActivation>,
    block_timestamp: U256,
) -> bool {
    activation.is_some_and(|MlDsaActivation(start)| block_timestamp >= U256::from(start))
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
/// `PrecompileError::OutOfGas` whatever its bytes hold. A funded call succeeds and costs
/// `ML_DSA_65_GAS`, also when the signature is rejected. The only error of a funded call is the
/// fatal one of [`parse_key`], which no input can cause.
fn metered_verify(data: &[u8], gas: u64) -> PrecompileResult {
    (gas >= ML_DSA_65_GAS).then_some(()).ok_or(PrecompileError::OutOfGas)?;
    verify(data).map(|outcome| PrecompileOutput::new(ML_DSA_65_GAS, outcome_word(&outcome).into()))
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
    /// The library rejected the signature.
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
///
/// Returns the fatal error of [`parse_key`] when the library cannot set up the public key.
fn verify(data: &[u8]) -> Result<MlDsa65Outcome, PrecompileError> {
    MlDsa65Input::parse(data).map_or(
        Ok(MlDsa65Outcome::Rejected(MlDsa65Rejection::WrongLength)),
        |input| {
            // The library tries DER before raw bytes. The header leaves one way to read the key.
            let spki: Vec<u8> =
                ML_DSA_65_SPKI_PREFIX.iter().chain(input.public_key).copied().collect();
            // `verify_sig` allocates two small context objects before it checks the signature. It
            // returns the same opaque error when one of these allocations fails as for a bad
            // signature, so that failure still reads as a rejected signature here.
            parse_key(&spki).map(|key| {
                key.verify_sig(input.message, input.signature)
                    .map_or(MlDsa65Outcome::Rejected(MlDsa65Rejection::SignatureRejected), |()| {
                        MlDsa65Outcome::Verified
                    })
            })
        },
    )
}

/// Parses the DER `SubjectPublicKeyInfo` of an ML-DSA-65 key.
///
/// A failure is `PrecompileError::Fatal`, which stops the node. That is safe only because no
/// calldata can cause it: [`verify`] always passes `ML_DSA_65_SPKI_PREFIX` and exactly
/// `ML_DSA_65_PUBLIC_KEY_LEN` key bytes, and the library checks the header and the length but not
/// the content of the key. What remains is a failed allocation inside the library.
fn parse_key(spki: &[u8]) -> Result<ParsedPublicKey, PrecompileError> {
    ParsedPublicKey::new(&ML_DSA_65, spki)
        .map_err(|_| PrecompileError::Fatal(KEY_SETUP_FAILED.into()))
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
    use crate::evm::{BLS_G1_PRECOMPILE_ADDRESS, TELCOIN_PRECOMPILE_ADDRESS};
    use alloy::{genesis::Genesis, primitives::hex};
    use reth_revm::{
        precompile::{PrecompileSpecId, Precompiles},
        primitives::hardfork::SpecId,
    };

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

    /// Parses a vector file. Line 2k holds an input. Line 2k+1 holds its expected word.
    fn vectors_in(file: &str) -> Result<Vec<KatVector>, String> {
        file.lines().collect::<Vec<&str>>().chunks(2).map(kat_vector).collect()
    }

    /// Returns the published EIP-8051 vectors.
    fn kat_vectors() -> Result<Vec<KatVector>, String> {
        vectors_in(include_str!("testdata/mldsa65_kat.txt"))
    }

    /// The first 22 bytes of a DER `SubjectPublicKeyInfo` that holds an ML-DSA-44 key.
    const ML_DSA_44_SPKI_PREFIX: [u8; 22] = hex!("30820532300b06096086480165030403110382052100");

    /// Returns the first 22 bytes of the public key in `input`. They are the start of rho.
    fn rho_start(input: &[u8]) -> Vec<u8> {
        input
            .iter()
            .skip(ML_DSA_65_MESSAGE_LEN + ML_DSA_65_SIGNATURE_LEN)
            .take(ML_DSA_44_SPKI_PREFIX.len())
            .copied()
            .collect()
    }

    /// Two valid ML-DSA-65 keys with a chosen rho verify.
    ///
    /// The rho of the first key starts with the DER header of an ML-DSA-44 key. A verifier that
    /// tries DER before the raw encoding reads it as an ML-DSA-44 key and returns 0. The rho of
    /// the second key differs from that header in its last byte only (`0x01`), so it is the
    /// control.
    ///
    /// The keys come from the pq-crystals reference key generation, with the start of rho
    /// overwritten after the seed expansion. The message is `0x00..0x1f`. The signatures are pure
    /// ML-DSA with the empty context, and the reference `crypto_sign_verify` accepts them.
    #[test]
    fn crafted_rho_keys_verify() -> Result<(), String> {
        let vectors = vectors_in(include_str!("testdata/mldsa65_crafted_rho.txt"))?;
        let near_miss = ML_DSA_44_SPKI_PREFIX
            .into_iter()
            .take(ML_DSA_44_SPKI_PREFIX.len() - 1)
            .chain(std::iter::once(0x01))
            .collect::<Vec<u8>>();
        assert_eq!(
            vectors.iter().map(|vector| rho_start(&vector.input)).collect::<Vec<_>>(),
            [ML_DSA_44_SPKI_PREFIX.to_vec(), near_miss]
        );
        vectors.iter().enumerate().for_each(|(record, vector)| {
            assert_eq!(vector.expected, B256::with_last_byte(1).to_vec(), "record {record}");
            assert_eq!(verify(&vector.input), Ok(MlDsa65Outcome::Verified), "record {record}");
            assert!(
                charged_with(metered_verify(&vector.input, ML_DSA_65_GAS), &vector.expected),
                "record {record}"
            );
        });
        Ok(())
    }

    /// A `SubjectPublicKeyInfo` that the library cannot parse is a fatal error, not a rejected
    /// signature. No calldata reaches this path, so the test calls the key setup directly.
    ///
    /// The control is the encoding that [`verify`] builds. The malformed ones are: no bytes, a key
    /// that is one byte short, an unknown algorithm OID, and a well-formed ML-DSA-44 key.
    #[test]
    fn key_setup_failure_is_fatal() {
        let spki = |prefix: &[u8], key_len: usize| {
            prefix.iter().copied().chain(std::iter::repeat_n(0xa5, key_len)).collect::<Vec<u8>>()
        };
        let control = spki(&ML_DSA_65_SPKI_PREFIX, ML_DSA_65_PUBLIC_KEY_LEN);
        assert!(parse_key(&control).is_ok());
        // Byte 16 is the last byte of the OID.
        [
            Vec::new(),
            spki(&ML_DSA_65_SPKI_PREFIX, ML_DSA_65_PUBLIC_KEY_LEN - 1),
            flipped(&control, 16),
            spki(&ML_DSA_44_SPKI_PREFIX, 1_312),
        ]
        .into_iter()
        .enumerate()
        .for_each(|(case, malformed)| {
            assert!(
                matches!(parse_key(&malformed), Err(PrecompileError::Fatal(_))),
                "malformed key {case}"
            );
        });
    }

    /// Malformed signatures return 0.
    ///
    /// These vectors are constructed, not published. Each one is a mutant of EIP record 0, and the
    /// pq-crystals reference verifier rejects each one:
    ///
    /// 1. The first z coefficient is encoded as 0. That is z = +gamma1, over the norm bound.
    /// 2. The total hint count is `0xff`, over omega.
    /// 3. The hint indices do not ascend (count byte 0 is 55, count byte 1 is 0).
    /// 4. A byte of the hint padding is not zero. It decodes to the same values as the valid
    ///    record, so a verifier that ignores the padding would accept it.
    /// 5. The hint counts do not ascend (count byte 1 is 3, below count byte 0).
    #[test]
    fn negative_vectors_are_rejected() -> Result<(), String> {
        let vectors = vectors_in(include_str!("testdata/mldsa65_negative.txt"))?;
        let rejected = Ok(MlDsa65Outcome::Rejected(MlDsa65Rejection::SignatureRejected));
        assert_eq!(vectors.len(), 5);
        vectors.iter().zip(1..).for_each(|(vector, mutant)| {
            assert_eq!(vector.expected, B256::ZERO.to_vec(), "mutant {mutant}");
            assert_eq!(verify(&vector.input), rejected, "mutant {mutant}");
            assert!(
                charged_with(metered_verify(&vector.input, ML_DSA_65_GAS), &vector.expected),
                "mutant {mutant}"
            );
        });
        Ok(())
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
        assert_eq!(verify(&[]), Ok(wrong));
        assert_eq!(verify(&short), Ok(wrong));
        assert_eq!(verify(&long), Ok(wrong));
        assert_eq!(outcome_word(&wrong), B256::ZERO);
        Ok(())
    }

    /// A valid vector with one inverted signature byte is rejected. Its word is 0.
    #[test]
    fn flipped_signature_byte_returns_zero() -> Result<(), String> {
        let outcome =
            verify(&flipped(&valid_input()?, ML_DSA_65_MESSAGE_LEN)).map_err(|e| e.to_string())?;
        assert_eq!(outcome, MlDsa65Outcome::Rejected(MlDsa65Rejection::SignatureRejected));
        assert_eq!(outcome_word(&outcome), B256::ZERO);
        Ok(())
    }

    /// A valid vector with one inverted public key byte is rejected. Its word is 0.
    #[test]
    fn flipped_public_key_byte_returns_zero() -> Result<(), String> {
        let index = ML_DSA_65_MESSAGE_LEN + ML_DSA_65_SIGNATURE_LEN;
        let outcome = verify(&flipped(&valid_input()?, index)).map_err(|e| e.to_string())?;
        assert_eq!(outcome, MlDsa65Outcome::Rejected(MlDsa65Rejection::SignatureRejected));
        assert_eq!(outcome_word(&outcome), B256::ZERO);
        Ok(())
    }

    /// A valid vector with one inverted message byte is rejected. Its word is 0.
    #[test]
    fn flipped_message_byte_returns_zero() -> Result<(), String> {
        let outcome = verify(&flipped(&valid_input()?, 0)).map_err(|e| e.to_string())?;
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

    /// The DER header describes a 1952-byte key: the full encoding is 1974 bytes, the SEQUENCE
    /// holds all but its own 4 header bytes, and the BIT STRING holds the key and its unused-bits
    /// byte.
    #[test]
    fn spki_prefix_lengths_match_the_key() {
        let length_at = |index: usize| {
            u16::from_be_bytes([ML_DSA_65_SPKI_PREFIX[index], ML_DSA_65_SPKI_PREFIX[index + 1]])
        };
        assert_eq!(ML_DSA_65_SPKI_PREFIX.len() + ML_DSA_65_PUBLIC_KEY_LEN, 1_974);
        assert_eq!(length_at(2), 1_970);
        assert_eq!(length_at(19), 1_953);
    }

    /// The activation time that the gate tests use.
    const START: u64 = 1_000;

    /// An unset switch keeps the gate off at every timestamp.
    #[test]
    fn gate_is_off_when_switch_is_unset() {
        [0, START, u64::MAX].into_iter().for_each(|timestamp| {
            assert!(!ml_dsa_precompile_active(None, U256::from(timestamp)), "{timestamp}");
        });
    }

    /// A set switch turns the gate on at its own timestamp. The gate stays on after that.
    #[test]
    fn gate_is_on_from_the_switch_time() {
        let gate = |timestamp: u64| {
            ml_dsa_precompile_active(
                Some(MlDsaActivation::at_timestamp(START)),
                U256::from(timestamp),
            )
        };
        assert_eq!(
            [0, START - 1, START, START + 1, u64::MAX].map(gate),
            [false, false, true, true, true]
        );
    }

    /// Writes a genesis file whose `config` holds `value` under the activation key, reads it back
    /// and returns the activation that its chain spec gives.
    fn activation_for(
        value: serde_json::Value,
    ) -> Result<Result<Option<MlDsaActivation>, MlDsaActivationError>, String> {
        let mut genesis = tn_types::test_genesis();
        genesis
            .config
            .extra_fields
            .insert_value(ML_DSA_PRECOMPILE_TIME_KEY.to_string(), value)
            .map_err(|e| e.to_string())?;
        let file = serde_yaml::to_string(&genesis).map_err(|e| e.to_string())?;
        activation_in(&file)
    }

    /// Returns the activation that the chain spec of the genesis file `file` gives.
    fn activation_in(
        file: &str,
    ) -> Result<Result<Option<MlDsaActivation>, MlDsaActivationError>, String> {
        serde_yaml::from_str::<Genesis>(file)
            .map(|genesis| MlDsaActivation::from_chain_spec(&genesis.into()))
            .map_err(|e| e.to_string())
    }

    /// A missing key and a null key both mean that the switch is unset.
    #[test]
    fn missing_or_null_key_is_unset() -> Result<(), String> {
        let missing = MlDsaActivation::from_chain_spec(&tn_types::test_genesis().into());
        assert!(matches!(missing, Ok(None)), "{missing:?}");
        let null = activation_for(serde_json::Value::Null)?;
        assert!(matches!(null, Ok(None)), "{null:?}");
        Ok(())
    }

    /// An integer is the activation time.
    #[test]
    fn integer_key_is_the_activation_time() -> Result<(), String> {
        [0, START, u64::MAX].into_iter().try_for_each(|time| {
            let activation = activation_for(serde_json::json!(time))?.map_err(|e| e.to_string())?;
            assert_eq!(activation, Some(MlDsaActivation::at_timestamp(time)));
            Ok(())
        })
    }

    /// A value that is not a whole number of seconds is an error that names the key.
    #[test]
    fn malformed_key_is_an_error() -> Result<(), String> {
        [serde_json::json!("1234"), serde_json::json!(-1), serde_json::json!(1.5)]
            .into_iter()
            .try_for_each(|value| {
                let error = activation_for(value.clone())?
                    .err()
                    .ok_or_else(|| format!("{value} must be an error"))?;
                assert!(error.to_string().contains(ML_DSA_PRECOMPILE_TIME_KEY), "{error}");
                Ok(())
            })
    }

    /// The genesis files in this repository leave the switch unset, so the precompile is dormant
    /// on mainnet and on testnet. A change that activates it must change this test.
    #[test]
    fn shipped_genesis_files_leave_the_switch_unset() -> Result<(), String> {
        [tn_types::MAINNET_GENESIS, tn_types::TESTNET_GENESIS].into_iter().try_for_each(|file| {
            let activation = activation_in(file)?;
            assert!(matches!(activation, Ok(None)), "{activation:?}");
            Ok(())
        })
    }

    /// The address is free. It is not in the stock Osaka precompile set of revm, whose addresses
    /// all fit in the last two bytes, while this one starts with a nonzero byte. It also differs
    /// from the addresses of the TEL and BLS precompiles.
    #[test]
    fn address_is_outside_the_stock_range_and_unique() {
        let stock = Precompiles::new(PrecompileSpecId::from_spec_id(SpecId::OSAKA));
        assert!(!stock.contains(&ML_DSA_65_PRECOMPILE_ADDRESS));
        assert!(stock.addresses().all(|address| address[..18] == [0; 18]));
        assert_ne!(ML_DSA_65_PRECOMPILE_ADDRESS[0], 0);
        assert_ne!(ML_DSA_65_PRECOMPILE_ADDRESS, TELCOIN_PRECOMPILE_ADDRESS);
        assert_ne!(ML_DSA_65_PRECOMPILE_ADDRESS, BLS_G1_PRECOMPILE_ADDRESS);
    }

    /// Pins the 20 bytes of the address. The last digit stands for the parameter set 65:
    /// 6 + 5 = 11 = `0xb`.
    #[test]
    fn address_bytes_are_pinned() {
        assert_eq!(
            ML_DSA_65_PRECOMPILE_ADDRESS.into_array(),
            [0x7e, 0x10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xd5, 0xab]
        );
        assert_eq!(ML_DSA_65_PRECOMPILE_ADDRESS[19] & 0x0f, 6 + 5);
    }
}
