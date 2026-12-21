//! Property-based tests for the native ML-DSA-65 verification precompile (`0x25`, EIP-8051).
//!
//! These tests call the precompile through the real EVM call path with raw calldata. The
//! calldata has no selector: message (32 bytes), then signature (3309 bytes), then public key
//! (1952 bytes).
//! - Every known-answer vector returns its expected word.
//! - Random input of the exact length, input of a wrong length and a mutated signature return the
//!   zero word. They do not revert.
//! - A call with less than the flat 17,000 gas halts.

use alloy::primitives::hex;
use proptest::prelude::*;
use reth_revm::context::result::ExecutionResult;
use tn_reth::test_utils::precompile_test_utils::{
    assert_not_success, decode_bool, extract_output_bytes, TestEnv, USER,
};

/// Gas limit for verify calls. It covers the flat 17,000 gas and the calldata cost of a
/// 5293-byte input.
const VERIFY_GAS: u64 = 1_000_000;

/// Flat gas cost of the precompile (EIP-8051). The crate constant is private, so it is pinned
/// here. The pin also guards the cost against silent drift.
const ML_DSA_65_GAS: u64 = 17_000;

/// Exact input length in bytes: message (32), signature (3309), public key (1952).
const ML_DSA_65_INPUT_LEN: usize = 5_293;

/// Offset of the first signature byte in the input.
const SIGNATURE_OFFSET: usize = 32;

/// Length of the signature in bytes.
const SIGNATURE_LEN: usize = 3_309;

/// Intrinsic gas of a transaction with empty calldata.
const BASE_TX_GAS: u64 = 21_000;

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
    include_str!("../../src/evm/ml_dsa_precompile/testdata/mldsa65_kat.txt")
        .lines()
        .collect::<Vec<&str>>()
        .chunks(2)
        .map(kat_vector)
        .collect()
}

/// Returns `true` when the expected word of `vector` is not zero.
fn expects_true(vector: &KatVector) -> bool {
    vector.expected.iter().any(|byte| *byte != 0)
}

/// Returns the input of the first vector that must verify.
fn valid_input() -> Result<Vec<u8>, String> {
    kat_vectors()?
        .into_iter()
        .find(expects_true)
        .map(|vector| vector.input)
        .ok_or_else(|| "the KAT file holds no valid vector".to_string())
}

/// Sends raw `calldata` to the precompile and returns the decoded output word.
///
/// The call must succeed. A rejected signature returns the zero word, not a revert, so a revert
/// here fails the test inside `decode_bool`.
fn verify(env: &mut TestEnv, calldata: Vec<u8>) -> bool {
    let result = env.exec_to(USER, tn_reth::ML_DSA_65_PRECOMPILE_ADDRESS, calldata, VERIFY_GAS);
    decode_bool(&result)
}

/// Every known-answer vector returns its expected word through the EVM. The file must hold at
/// least one vector that verifies.
#[test]
fn kat_vector_verifies_through_evm() -> Result<(), String> {
    let vectors = kat_vectors()?;
    assert!(vectors.iter().any(expects_true), "the KAT file holds at least one valid vector");
    let mut env = TestEnv::new();
    vectors.iter().for_each(|vector| {
        let result = env.exec_to(
            USER,
            tn_reth::ML_DSA_65_PRECOMPILE_ADDRESS,
            vector.input.clone(),
            VERIFY_GAS,
        );
        assert_eq!(extract_output_bytes(&result).to_vec(), vector.expected);
    });
    Ok(())
}

proptest! {
    /// Random input of the exact length never verifies. The call succeeds and returns zero.
    #[test]
    fn prop_random_exact_length_input_returns_zero(
        data in prop::collection::vec(any::<u8>(), ML_DSA_65_INPUT_LEN),
    ) {
        let mut env = TestEnv::new();
        prop_assert!(!verify(&mut env, data));
    }

    /// Input of any other length returns zero. The call succeeds. It does not revert.
    #[test]
    fn prop_wrong_length_input_returns_zero(
        data in prop::collection::vec(any::<u8>(), 0..6_000_usize),
    ) {
        prop_assume!(data.len() != ML_DSA_65_INPUT_LEN);
        let mut env = TestEnv::new();
        prop_assert!(!verify(&mut env, data));
    }

    /// A valid vector with one changed signature byte returns zero. The unchanged vector is the
    /// control: it verifies in the same environment.
    #[test]
    fn prop_mutated_kat_signature_returns_zero(
        index in 0..SIGNATURE_LEN,
        mask in 1_u8..=u8::MAX,
    ) {
        let valid = valid_input().map_err(TestCaseError::fail)?;
        let mutated = valid
            .iter()
            .enumerate()
            .map(|(i, byte)| if i == SIGNATURE_OFFSET + index { byte ^ mask } else { *byte })
            .collect::<Vec<u8>>();
        let mut env = TestEnv::new();
        prop_assert!(verify(&mut env, valid));
        prop_assert!(!verify(&mut env, mutated));
    }

    /// A call that gets less than the flat gas halts. The calldata is empty, so the transaction
    /// is valid and the precompile gets exactly `gas`. The control gets exactly the flat gas: it
    /// succeeds and returns zero (empty input has the wrong length).
    #[test]
    fn prop_gas_below_flat_cost_fails(gas in 0..ML_DSA_65_GAS) {
        let mut env = TestEnv::new();
        let starved = env.exec_to(
            USER,
            tn_reth::ML_DSA_65_PRECOMPILE_ADDRESS,
            Vec::new(),
            BASE_TX_GAS + gas,
        );
        assert_not_success(&starved);
        prop_assert!(matches!(&starved, Ok(ExecutionResult::Halt { .. })), "starved call halts");
        let funded = env.exec_to(
            USER,
            tn_reth::ML_DSA_65_PRECOMPILE_ADDRESS,
            Vec::new(),
            BASE_TX_GAS + ML_DSA_65_GAS,
        );
        prop_assert!(!decode_bool(&funded));
    }
}
