//! Argus-specific literal operand validation over `rhai-analyzer` facts.
//! Only direct, unambiguous Address/BigInt paths are checked; aliases and
//! dynamic expressions remain subject to runtime isolation.

use argus_core::models::transaction::{
    KEY_TX_EFFECTIVE_GAS_PRICE, KEY_TX_FROM, KEY_TX_GAS_PRICE, KEY_TX_MAX_FEE_PER_GAS,
    KEY_TX_MAX_PRIORITY_FEE_PER_GAS, KEY_TX_TO, KEY_TX_VALUE,
};

use std::collections::HashMap;

use alloy::json_abi::JsonAbi;
use alloy::primitives::Address;
use rhai_analyzer::{
    LiteralCall, LiteralComparison, LiteralMembership, LiteralValue, OperandAnalysis,
};

use super::RhaiScriptValidationError;
use crate::conversions::KEY_LOG_ADDRESS;

const ADDRESS_ADVICE: &str = r#"construct the operand with address("0x...")"#;
const ADDRESS_ELEMENT_ADVICE: &str = r#"construct array elements with address("0x...")"#;
const BIGINT_ADVICE: &str = "wrap the literal with parse_bigint(...) or to_bigint()";
const BIGINT_ELEMENT_ADVICE: &str = "wrap array elements with parse_bigint(...) or to_bigint()";
// rhai-bigint 0.1.9 supports to_bigint() only for INT/FLOAT, so string
// literals must not be advised to use it.
const BIGINT_STRING_ADVICE: &str = "wrap the literal with parse_bigint(...)";
const BIGINT_STRING_ELEMENT_ADVICE: &str = "wrap array elements with parse_bigint(...)";

const LOG_PARAM_PREFIX: &str = "log.params.";
const CALL_PARAM_PREFIX: &str = "decoded_call.params.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OperandKind {
    Address,
    BigInt,
}

impl OperandKind {
    fn display(self) -> &'static str {
        match self {
            Self::Address => "an Address",
            Self::BigInt => "a BigInt",
        }
    }

    fn from_solidity_type(ty: &str) -> Option<Self> {
        match ty {
            "address" => return Some(Self::Address),
            "uint" | "int" => return Some(Self::BigInt),
            _ => {}
        }
        if ty.contains('[') || ty == "tuple" {
            return None;
        }
        let bits = ty.strip_prefix("uint").or_else(|| ty.strip_prefix("int"))?;
        match bits.parse::<u16>() {
            Ok(n) if (8..=256).contains(&n) && n % 8 == 0 => Some(Self::BigInt),
            _ => None,
        }
    }
}

/// Any differing ABI type makes a parameter name ineligible for validation.
#[derive(Clone, Copy)]
enum Seen<'a> {
    First { ty: &'a str, kind: Option<OperandKind> },
    Conflicting,
}

struct KnownPaths {
    paths: HashMap<String, OperandKind>,
}

impl KnownPaths {
    fn build(abi: Option<&JsonAbi>) -> Self {
        let mut paths: HashMap<String, OperandKind> = HashMap::new();

        for path in [format!("tx.{KEY_TX_FROM}"), format!("tx.{KEY_TX_TO}")] {
            paths.insert(path, OperandKind::Address);
        }
        paths.insert(format!("log.{KEY_LOG_ADDRESS}"), OperandKind::Address);

        for path in [
            format!("tx.{KEY_TX_VALUE}"),
            format!("tx.{KEY_TX_GAS_PRICE}"),
            format!("tx.{KEY_TX_MAX_FEE_PER_GAS}"),
            format!("tx.{KEY_TX_MAX_PRIORITY_FEE_PER_GAS}"),
            format!("tx.{KEY_TX_EFFECTIVE_GAS_PRICE}"),
        ] {
            paths.insert(path, OperandKind::BigInt);
        }

        if let Some(abi) = abi {
            // Event and function namespaces may reuse a name with different types.
            Self::observe_params(
                &mut paths,
                LOG_PARAM_PREFIX,
                abi.events
                    .values()
                    .flatten()
                    .flat_map(|e| e.inputs.iter().map(|p| (p.name.as_str(), p.ty.as_str()))),
            );
            Self::observe_params(
                &mut paths,
                CALL_PARAM_PREFIX,
                abi.functions
                    .values()
                    .flatten()
                    .flat_map(|f| f.inputs.iter().map(|p| (p.name.as_str(), p.ty.as_str()))),
            );
        }

        Self { paths }
    }

    /// Adds only names with one unambiguous, supported ABI type.
    fn observe_params<'a>(
        paths: &mut HashMap<String, OperandKind>,
        prefix: &str,
        params: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) {
        let mut seen: HashMap<&str, Seen<'a>> = HashMap::new();
        for (name, ty) in params {
            match seen.get(name).copied() {
                Some(Seen::First { ty: prev, .. }) if prev != ty => {
                    seen.insert(name, Seen::Conflicting);
                }
                Some(_) => {}
                None => {
                    seen.insert(
                        name,
                        Seen::First { ty, kind: OperandKind::from_solidity_type(ty) },
                    );
                }
            }
        }
        for (name, seen) in seen {
            let Seen::First { kind: Some(kind), .. } = seen else { continue };
            paths.insert(format!("{prefix}{name}"), kind);
        }
    }

    fn kind_of(&self, path: &str) -> Option<OperandKind> {
        self.paths.get(path).copied()
    }
}

/// Validates analyzer facts against Argus's runtime path types.
pub(crate) fn validate(
    analysis: &OperandAnalysis,
    abi: Option<&JsonAbi>,
) -> Result<(), RhaiScriptValidationError> {
    let known = KnownPaths::build(abi);

    for fact in &analysis.comparisons {
        check_comparison(fact, &known)?;
    }
    for fact in &analysis.memberships {
        check_membership(fact, &known)?;
    }
    for fact in &analysis.calls {
        check_call(fact)?;
    }
    Ok(())
}

/// Returns `OperandTypeMismatch` for any literal against a known kind: no
/// Rhai literal can denote an Address or BigInt.
fn mismatch(
    path: &str,
    kind: OperandKind,
    literal: &LiteralValue,
    element: bool,
) -> RhaiScriptValidationError {
    let actual = match (literal, element) {
        (LiteralValue::String(lit), false) => format!(r#"raw string literal "{lit}""#),
        (LiteralValue::String(lit), true) => format!(r#"raw string element "{lit}""#),
        (LiteralValue::Integer(value), false) => format!("integer literal {value}"),
        (LiteralValue::Integer(value), true) => format!("integer element {value}"),
        (LiteralValue::Float(value), false) => format!("float literal {value}"),
        (LiteralValue::Float(value), true) => format!("float element {value}"),
    };
    let advice = match (kind, literal, element) {
        (OperandKind::Address, _, false) => ADDRESS_ADVICE,
        (OperandKind::Address, _, true) => ADDRESS_ELEMENT_ADVICE,
        (OperandKind::BigInt, LiteralValue::String(_), false) => BIGINT_STRING_ADVICE,
        (OperandKind::BigInt, LiteralValue::String(_), true) => BIGINT_STRING_ELEMENT_ADVICE,
        (OperandKind::BigInt, _, false) => BIGINT_ADVICE,
        (OperandKind::BigInt, _, true) => BIGINT_ELEMENT_ADVICE,
    };
    RhaiScriptValidationError::OperandTypeMismatch {
        path: path.to_string(),
        expected: kind.display(),
        actual,
        advice,
    }
}

fn check_comparison(
    fact: &LiteralComparison,
    known: &KnownPaths,
) -> Result<(), RhaiScriptValidationError> {
    match known.kind_of(&fact.path) {
        Some(kind) => Err(mismatch(&fact.path, kind, &fact.literal, false)),
        None => Ok(()),
    }
}

fn check_membership(
    fact: &LiteralMembership,
    known: &KnownPaths,
) -> Result<(), RhaiScriptValidationError> {
    match known.kind_of(&fact.path) {
        Some(kind) => match fact.literals.first() {
            Some(literal) => Err(mismatch(&fact.path, kind, literal, true)),
            None => Ok(()),
        },
        None => Ok(()),
    }
}

/// Rejects malformed literal addresses during admission.
fn check_call(fact: &LiteralCall) -> Result<(), RhaiScriptValidationError> {
    if fact.name != "address" {
        return Ok(());
    }
    let LiteralValue::String(literal) = &fact.argument else {
        return Ok(());
    };
    literal.parse::<Address>().map(|_| ()).map_err(|err| {
        RhaiScriptValidationError::InvalidAddressLiteral {
            literal: literal.clone(),
            source: err.into(),
        }
    })
}
