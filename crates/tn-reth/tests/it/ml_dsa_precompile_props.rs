//! Property-based tests for the native ML-DSA-65 verification precompile (`0x7e1…d5ab`, EIP-8051
//! draft).
//!
//! These tests call the precompile through the real EVM call path with raw calldata. The
//! calldata has no selector: message (32 bytes), then signature (3309 bytes), then public key
//! (1952 bytes).
//! - Every known-answer vector returns its expected word.
//! - Random input of the exact length, input of a wrong length and a mutated signature return the
//!   zero word. They do not revert.
//! - A call with less than the flat 17,000 gas halts.
//! - A call from a contract costs the flat gas and the warm account access.
//! - A call with value fails, and so does a `DELEGATECALL` from a frame that received value.

use alloy::primitives::hex;
use proptest::prelude::*;
use reth_revm::context::result::ExecutionResult;
use tn_reth::test_utils::precompile_test_utils::{
    assert_halt_consuming_all_gas, assert_not_success, assert_success, decode_bool,
    extract_output_bytes, HaltReason, TestEnv, USER,
};
use tn_types::{Address, Bytes, U256};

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

/// The precompile is not payable. A call with value halts with a precompile error and uses all
/// the gas forwarded to it. The transfer is rolled back: the caller keeps the wei and nothing
/// stays at `0x7e1…d5ab`, which has no way to send it out. The zero-value control uses the same
/// calldata, so the attached value is what fails.
#[test]
fn value_bearing_verify_is_rejected() -> Result<(), String> {
    let valid = valid_input()?;
    let mut env = TestEnv::new();
    assert!(verify(&mut env, valid.clone()), "zero-value control must verify");

    let user_before = env.get_balance(USER);
    let result = env.exec_value_to(
        USER,
        tn_reth::ML_DSA_65_PRECOMPILE_ADDRESS,
        valid,
        VERIFY_GAS,
        U256::from(1),
    );
    // Name the halt reason, so a failure of the harness (nonce, balance, gas) cannot pass here.
    let reason = assert_halt_consuming_all_gas(&result, VERIFY_GAS);
    assert!(
        matches!(reason, HaltReason::PrecompileError),
        "expected the precompile-error halt of the value check, got {reason:?}"
    );
    assert_eq!(
        env.get_balance(tn_reth::ML_DSA_65_PRECOMPILE_ADDRESS),
        U256::ZERO,
        "no stranded wei"
    );
    assert_eq!(env.get_balance(USER), user_before, "caller keeps the value");
    Ok(())
}

/// Returns the runtime code of a relay. It forwards its calldata to the precompile with
/// `DELEGATECALL` and all its gas, then returns the success flag of that call as one word.
fn delegatecall_relay() -> Bytes {
    [
        [0x36, 0x5f, 0x5f, 0x37].as_slice(), // CALLDATASIZE PUSH0 PUSH0 CALLDATACOPY
        &[0x5f, 0x5f, 0x36, 0x5f],           // PUSH0 PUSH0 CALLDATASIZE PUSH0
        &[0x73],                             // PUSH20, then the precompile address
        tn_reth::ML_DSA_65_PRECOMPILE_ADDRESS.as_slice(),
        &[0x5a, 0xf4],                         // GAS DELEGATECALL
        &[0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3], // PUSH0 MSTORE PUSH1 32 PUSH0 RETURN
    ]
    .concat()
    .into()
}

/// A `DELEGATECALL` keeps the value of the frame that makes it. From a frame that received wei
/// the precompile call fails and uses the gas forwarded to it. From a frame without value the
/// same relay succeeds and most of the gas stays.
#[test]
fn delegatecall_from_value_bearing_frame_is_rejected() -> Result<(), String> {
    let valid = valid_input()?;
    let relay = Address::repeat_byte(0xdd);
    let mut env = TestEnv::new();
    env.deploy_code(relay, delegatecall_relay());

    let control = env.exec_to(USER, relay, valid.clone(), VERIFY_GAS);
    assert!(decode_bool(&control), "relay without value must succeed");
    assert!(assert_success(&control).gas_used() < VERIFY_GAS / 2, "control keeps its spare gas");

    let funded = env.exec_value_to(USER, relay, valid, VERIFY_GAS, U256::from(1));
    assert!(!decode_bool(&funded), "relay with value must fail at the precompile");
    assert!(assert_success(&funded).gas_used() > VERIFY_GAS / 2, "the forwarded gas is used up");
    Ok(())
}

/// The precompile address is warm from the start of a transaction, like every address in the
/// precompile set of the EVM. The first call from a contract pays 100 gas for the account access.
/// A cold account costs 2,600.
#[test]
fn first_call_from_a_contract_pays_warm_access() {
    /// Cost of the relay opcodes with empty calldata, without the `DELEGATECALL`.
    const RELAY_GAS: u64 = 35;
    /// Cost of access to a warm account (EIP-2929).
    const WARM_ACCESS_GAS: u64 = 100;

    let relay = Address::repeat_byte(0xdd);
    let mut env = TestEnv::new();
    env.deploy_code(relay, delegatecall_relay());

    let result = env.exec_to(USER, relay, Vec::new(), VERIFY_GAS);
    assert!(decode_bool(&result), "the precompile call must succeed");
    assert_eq!(
        assert_success(&result).gas_used(),
        BASE_TX_GAS + RELAY_GAS + WARM_ACCESS_GAS + ML_DSA_65_GAS
    );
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

/// Length of the public key in bytes. It is the last field of the input.
const PUBLIC_KEY_LEN: usize = 1_952;

/// Starts of a public key that a parser could take for an encoding other than the raw one.
///
/// They are the DER `SubjectPublicKeyInfo` headers of ML-DSA-44, ML-DSA-65, ML-DSA-87 and of a
/// compressed P-521 point, then a run of `0x00` and of `0xff`, first over the 32 bytes of rho and
/// then over the full key. The empty start leaves the key random.
fn key_starts() -> [Vec<u8>; 9] {
    [
        Vec::new(),
        hex!("30820532300b06096086480165030403110382052100").to_vec(),
        hex!("308207b2300b0609608648016503040312038207a100").to_vec(),
        hex!("30820a32300b060960864801650304031303820a2100").to_vec(),
        hex!("3058301006072a8648ce3d020106052b8104002303440002").to_vec(),
        vec![0x00; 32],
        vec![0xff; 32],
        vec![0x00; PUBLIC_KEY_LEN],
        vec![0xff; PUBLIC_KEY_LEN],
    ]
}

proptest! {
    /// No public key makes the precompile return an error. The call succeeds and returns zero.
    ///
    /// The precompile returns a fatal error when the library cannot set up the key, and a fatal
    /// error stops the node, so no calldata may reach it. The message and the signature come from
    /// a valid vector. Each random key is tried with every start in `key_starts`.
    #[test]
    fn prop_no_public_key_is_an_error(
        key in prop::collection::vec(any::<u8>(), PUBLIC_KEY_LEN),
    ) {
        let valid = valid_input().map_err(TestCaseError::fail)?;
        let mut env = TestEnv::new();
        key_starts().into_iter().enumerate().try_for_each(|(case, start)| {
            let calldata = valid
                .iter()
                .take(ML_DSA_65_INPUT_LEN - PUBLIC_KEY_LEN)
                .chain(&start)
                .chain(key.iter().skip(start.len()))
                .copied()
                .collect::<Vec<u8>>();
            prop_assert_eq!(calldata.len(), ML_DSA_65_INPUT_LEN);
            let result =
                env.exec_to(USER, tn_reth::ML_DSA_65_PRECOMPILE_ADDRESS, calldata, VERIFY_GAS);
            prop_assert!(
                matches!(&result, Ok(ExecutionResult::Success { .. })),
                "key start {}: {:?}",
                case,
                result
            );
            prop_assert_eq!(extract_output_bytes(&result).to_vec(), vec![0_u8; 32]);
            Ok(())
        })?;
    }
}
