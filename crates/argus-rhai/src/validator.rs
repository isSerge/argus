use std::{collections::HashMap, collections::HashSet, sync::Arc};

use alloy::{
    dyn_abi::DynSolValue,
    json_abi::JsonAbi,
    primitives::{Address, AddressError, B256, I256, U256},
    rpc::types::Log,
};
use argus_abi::{DecodedCall, DecodedLog};
use argus_core::models::transaction::KEY_TX_GAS_PRICE;
use argus_core::models::transaction_builder::TransactionBuilder;
use rhai_evm::u256_to_bigint_dynamic;
use thiserror::Error;

use super::{
    RhaiCompiler, RhaiCompilerError, ScriptAnalysis, get_valid_log_rhai_paths,
    get_valid_receipt_rhai_paths, get_valid_tx_rhai_paths, start_timeout,
};
use crate::conversions::{build_transaction_map, get_valid_decoded_call_rhai_paths};
use crate::proxies::{CallProxy, LogProxy};

#[derive(Clone)]
/// Validates Rhai scripts against allowed fields and ABI.
pub struct RhaiScriptValidator {
    compiler: Arc<RhaiCompiler>,
}

/// Errors that can occur during Rhai script validation.
#[derive(Debug, Error)]
pub enum RhaiScriptValidationError {
    /// The script contains an invalid field access.
    #[error("Invalid field access: '{0}'. The field does not exist in the data model.")]
    InvalidField(String),

    /// The script accesses log fields not present in the provided ABI.
    #[error("Invalid log field access: {0}")]
    InvalidAbiField(String),

    /// Error from the Rhai compiler during analysis.
    #[error("Rhai syntax error: {0}")]
    RhaiSyntaxError(#[from] RhaiCompilerError),

    /// The script does not return a boolean value.
    #[error("Script does not return a boolean value: {0}")]
    InvalidReturnType(String),

    /// The script is missing an ABI.
    #[error("Script accesses 'log' data, but no contract ABI was provided.")]
    MissingAbi,

    /// Error during Rhai script evaluation.
    #[error("Rhai evaluation error: {0}")]
    RhaiEvaluationError(#[from] Box<rhai::EvalAltResult>),

    /// A known-typed path is compared against a literal of a different type.
    #[error("Type mismatch: '{path}' is {expected}, but is compared against {actual}. {advice}")]
    OperandTypeMismatch {
        path: String,
        expected: &'static str,
        actual: String,
        advice: &'static str,
    },

    /// A literal passed to `address("...")` does not parse as an EVM address.
    #[error("Malformed address(...) literal '{literal}'")]
    InvalidAddressLiteral {
        literal: String,
        #[source]
        source: AddressError,
    },
}

/// Result of Rhai script validation
#[derive(Debug, Clone)]
pub struct RhaiScriptValidationResult {
    /// Analysis of the script's AST
    pub ast_analysis: ScriptAnalysis,
    /// Whether the script requires receipt data
    pub requires_receipt: bool,
}

impl RhaiScriptValidator {
    /// Creates a new Rhai script validator with the given compiler.
    pub fn new(compiler: Arc<RhaiCompiler>) -> Self {
        Self { compiler }
    }

    /// Validates a Rhai script against the provided ABI.
    pub fn validate_script(
        &self,
        script: &str,
        abi: Option<&JsonAbi>,
    ) -> Result<RhaiScriptValidationResult, RhaiScriptValidationError> {
        // Compile and analyze script using compiler
        let ast_analysis = self.compiler.analyze_script(script)?;

        // Validate AST analysis
        self.validate_analysis(ast_analysis, abi)
    }

    /// Same gates as API admission ([`Self::validate_script`]), for a pre-analyzed script.
    pub fn validate_for_startup(
        &self,
        analysis: &ScriptAnalysis,
        abi: Option<&JsonAbi>,
    ) -> Result<(), RhaiScriptValidationError> {
        self.validate_analysis(analysis.clone(), abi).map(|_| ())
    }

    /// Validates the AST analysis against allowed fields and ABI.
    fn validate_analysis(
        &self,
        ast_analysis: ScriptAnalysis,
        abi: Option<&JsonAbi>,
    ) -> Result<RhaiScriptValidationResult, RhaiScriptValidationError> {
        // Create a set of valid STATIC fields
        let mut valid_static_fields = get_valid_tx_rhai_paths();
        valid_static_fields.extend(get_valid_receipt_rhai_paths());
        valid_static_fields.extend(get_valid_log_rhai_paths());
        valid_static_fields.extend(get_valid_decoded_call_rhai_paths());

        // Create a set of valid log param fields (dynamic)
        let valid_dynamic_fields: HashSet<String> = if let Some(abi) = abi {
            // Get all log parameter fields from the ABI
            let log_params = abi
                .events
                .values()
                .flatten()
                .flat_map(|event| &event.inputs)
                .map(|param| format!("log.params.{}", param.name));

            // Get all function parameter fields from the ABI
            let function_params = abi
                .functions
                .values()
                .flatten()
                .flat_map(|func| &func.inputs)
                .map(|param| format!("decoded_call.params.{}", param.name));

            // Combine log and function parameter fields
            log_params.chain(function_params).collect()
        } else {
            HashSet::new()
        };

        tracing::debug!(?valid_static_fields, ?valid_dynamic_fields, "Valid Rhai fields");

        // Iterate over accessed variables
        for field in ast_analysis.accessed_variables.iter() {
            // Check if the accessed variable is a local variable
            if ast_analysis.local_variables.contains(field) {
                tracing::debug!("Skipping validation for local variable: {}", field);
                continue;
            }

            // Bare `log` supports `log == ()` null checks (operators registered in proxies.rs).
            if field == "log" || field == "decoded_call" {
                continue;
            }

            let is_static = valid_static_fields.contains(field);
            let is_dynamic_log = field.starts_with("log.params.");
            let is_dynamic_call = field.starts_with("decoded_call.params.");

            if is_static {
                // Static field, always valid
                continue;
            } else if is_dynamic_log || is_dynamic_call {
                // Dynamic field, check against ABI fields
                if !valid_dynamic_fields.contains(field) {
                    return Err(RhaiScriptValidationError::InvalidAbiField(field.clone()));
                }
            } else {
                // Invalid field
                return Err(RhaiScriptValidationError::InvalidField(field.clone()));
            }
        }

        self.validate_operand_types(&ast_analysis, abi)?;

        // Check if return type is boolean
        self.validate_return_type(&ast_analysis, abi)?;

        // Determine if receipt data is required
        let valid_receipt_fields = get_valid_receipt_rhai_paths();
        let requires_receipt = ast_analysis
            .accessed_variables
            .iter()
            .any(|field| valid_receipt_fields.contains(field));

        Ok(RhaiScriptValidationResult { ast_analysis, requires_receipt })
    }

    /// Checks literal operands against Argus's runtime types; aliases are skipped.
    pub fn validate_operand_types(
        &self,
        ast_analysis: &ScriptAnalysis,
        abi: Option<&JsonAbi>,
    ) -> Result<(), RhaiScriptValidationError> {
        super::operand_types::validate(&ast_analysis.operand_analysis, abi)
    }

    /// Validates that the script returns a boolean value against producer-typed samples.
    fn validate_return_type(
        &self,
        ast_analysis: &ScriptAnalysis,
        abi: Option<&JsonAbi>,
    ) -> Result<(), RhaiScriptValidationError> {
        // Create dummy scope
        let mut scope = rhai::Scope::new();

        // Check if 'tx' object is needed
        if ast_analysis.accessed_variables.iter().any(|v| v.starts_with("tx.")) {
            scope.push("tx", sample_tx_map());
        }
        // Validation mirrors production's proxy-bound roots (argus-engine/src/filtering.rs).
        if ast_analysis.accesses_log_variable {
            scope.push("log", LogProxy(abi.map(|a| Arc::new(sample_log(a)))));
        }
        if ast_analysis.accesses_call_variable {
            scope.push("decoded_call", CallProxy(abi.map(|a| Arc::new(sample_call(a)))));
        }

        // Admission evaluates the whole script; this deadline is what bounds non-terminating scripts.
        let _deadline = start_timeout(self.compiler.execution_timeout);
        let value = self
            .compiler
            .engine
            .eval_ast_with_scope::<rhai::Dynamic>(&mut scope, &ast_analysis.ast)?;

        if value.is::<bool>() {
            Ok(())
        } else {
            Err(RhaiScriptValidationError::InvalidReturnType(format!(
                "Expected boolean return type, got {}",
                value.type_name()
            )))
        }
    }
}

fn sample_tx_map() -> rhai::Map {
    let mut map = build_transaction_map(
        &TransactionBuilder::new()
            .to(Some(Address::ZERO))
            .value(U256::from(1))
            .max_fee_per_gas(U256::from(1))
            .max_priority_fee_per_gas(U256::from(1))
            .build(),
        None,
    );
    map.insert(KEY_TX_GAS_PRICE.into(), u256_to_bigint_dynamic(U256::from(1)));
    map
}

fn sample_log(abi: &JsonAbi) -> DecodedLog {
    DecodedLog {
        log: Log::default(),
        name: abi.events.values().flatten().map(|e| e.name.clone()).next().unwrap_or_default(),
        params: unambiguous_sample_params(
            abi.events
                .values()
                .flatten()
                .flat_map(|e| &e.inputs)
                .map(|p| (p.name.as_str(), p.ty.as_str())),
        ),
    }
}

fn sample_call(abi: &JsonAbi) -> DecodedCall {
    DecodedCall {
        name: abi.functions.values().flatten().map(|f| f.name.clone()).next().unwrap_or_default(),
        params: unambiguous_sample_params(
            abi.functions
                .values()
                .flatten()
                .flat_map(|f| &f.inputs)
                .map(|p| (p.name.as_str(), p.ty.as_str())),
        ),
    }
}

/// Returns ABI types only when every name maps to exactly one type.
fn unambiguous_sample_params<'a>(
    params: impl Iterator<Item = (&'a str, &'a str)>,
) -> Vec<(String, DynSolValue)> {
    let mut types: HashMap<&str, HashSet<&str>> = HashMap::new();
    for (name, ty) in params {
        types.entry(name).or_default().insert(ty);
    }
    types
        .into_iter()
        .filter_map(|(name, tys)| {
            if tys.len() != 1 {
                return None;
            }
            let ty = tys.into_iter().next()?;
            sample_value(ty).map(|value| (name.to_string(), value))
        })
        .collect()
}

// Numeric 1 keeps division/modulo paths type-valid without div-by-zero false rejections.
fn sample_value(ty: &str) -> Option<DynSolValue> {
    match ty {
        "address" => Some(DynSolValue::Address(Address::ZERO)),
        "bool" => Some(DynSolValue::Bool(true)),
        "string" => Some(DynSolValue::String(String::new())),
        "bytes" => Some(DynSolValue::Bytes(Vec::new())),
        "uint" => Some(DynSolValue::Uint(U256::from(1), 256)),
        "int" => Some(DynSolValue::Int(I256::try_from(1).unwrap(), 256)),
        sized if !sized.contains('[') => {
            let (base, size) = sized.split_at(sized.find(|c: char| c.is_ascii_digit())?);
            let size: usize = size.parse().ok()?;
            match base {
                "bytes" if (1..=32).contains(&size) => {
                    Some(DynSolValue::FixedBytes(B256::ZERO, size))
                }
                "uint" if size.is_multiple_of(8) && (8..=256).contains(&size) => {
                    Some(DynSolValue::Uint(U256::from(1), size))
                }
                "int" if size.is_multiple_of(8) && (8..=256).contains(&size) => {
                    Some(DynSolValue::Int(I256::try_from(1).unwrap(), size))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use argus_abi::erc20_abi_json;
    use argus_core::config::RhaiConfig;

    use super::*;

    fn create_validator() -> RhaiScriptValidator {
        let config = RhaiConfig::default();
        let compiler = Arc::new(RhaiCompiler::new(config));
        RhaiScriptValidator::new(compiler)
    }

    #[test]
    fn test_validate_tx_return_type_valid() {
        let validator = create_validator();
        let script = "tx.value > parse_bigint(100)";
        let analysis = validator.compiler.analyze_script(script).unwrap();
        assert!(validator.validate_return_type(&analysis, None).is_ok());
    }

    #[test]
    fn test_validate_tx_return_type_invalid() {
        let validator = create_validator();
        let script = "tx.value"; // Not a boolean expression
        let analysis = validator.compiler.analyze_script(script).unwrap();
        let result = validator.validate_return_type(&analysis, None);
        assert!(result.is_err());
        assert!(matches!(result.err().unwrap(), RhaiScriptValidationError::InvalidReturnType(_)));
    }

    #[test]
    fn test_validate_script_accepts_tx_arithmetic() {
        let validator = create_validator();
        let result =
            validator.validate_script("tx.value % parse_bigint(2) == parse_bigint(0)", None);
        assert!(result.is_ok(), "{:?}", result.err().map(|e| format!("{e:#}")));
    }

    #[test]
    fn test_validate_script_accepts_fee_path_arithmetic() {
        let validator = create_validator();
        for path in ["tx.gas_price", "tx.max_fee_per_gas", "tx.max_priority_fee_per_gas"] {
            let script = format!("{path} % parse_bigint(2) == parse_bigint(0)");
            let result = validator.validate_script(&script, None);
            assert!(result.is_ok(), "{script} => {:?}", result.err().map(|e| format!("{e:#}")));
        }
    }

    #[test]
    fn test_validate_script_accepts_log_param_arithmetic() {
        let validator = create_validator();
        let abi = serde_json::from_str::<JsonAbi>(erc20_abi_json()).unwrap();
        let result = validator
            .validate_script("log.params.value * parse_bigint(2) > parse_bigint(0)", Some(&abi));
        assert!(result.is_ok(), "{:?}", result.err().map(|e| format!("{e:#}")));
    }

    #[test]
    fn test_validate_script_accepts_decoded_call_param_arithmetic() {
        let validator = create_validator();
        let abi = serde_json::from_str::<JsonAbi>(erc20_abi_json()).unwrap();
        let result = validator.validate_script(
            "decoded_call.params._value * parse_bigint(2) > parse_bigint(0)",
            Some(&abi),
        );
        assert!(result.is_ok(), "{:?}", result.err().map(|e| format!("{e:#}")));
    }

    #[test]
    fn test_validate_log_return_type_valid() {
        let validator = create_validator();
        let script = "log.address == address(\"0x0000000000000000000000000000000000000123\")";
        let analysis = validator.compiler.analyze_script(script).unwrap();
        assert!(validator.validate_return_type(&analysis, None).is_ok());
    }

    #[test]
    fn test_validate_log_return_type_invalid() {
        let validator = create_validator();
        let script = "log.address"; // Not a boolean expression
        let analysis = validator.compiler.analyze_script(script).unwrap();
        let result = validator.validate_return_type(&analysis, None);
        assert!(result.is_err());
        assert!(matches!(result.err().unwrap(), RhaiScriptValidationError::InvalidReturnType(_)));
    }

    #[test]
    fn test_validate_call_return_type_valid() {
        let validator = create_validator();
        let script = "decoded_call.name == \"transfer\"";
        let analysis = validator.compiler.analyze_script(script).unwrap();
        assert!(validator.validate_return_type(&analysis, None).is_ok());
    }

    #[test]
    fn test_validate_call_return_type_invalid() {
        let validator = create_validator();
        let script = "decoded_call.name"; // Not a boolean expression
        let analysis = validator.compiler.analyze_script(script).unwrap();
        let result = validator.validate_return_type(&analysis, None);
        assert!(result.is_err());
        assert!(matches!(result.err().unwrap(), RhaiScriptValidationError::InvalidReturnType(_)));
    }

    #[test]
    fn test_validate_bare_log_null_check() {
        let validator = create_validator();
        let result = validator.validate_script("log == ()", None);
        assert!(result.is_ok(), "Expected Ok, got {:?}", result.err());
    }

    #[test]
    fn test_validate_bare_log_non_bool_return_rejected() {
        let validator = create_validator();
        let result = validator.validate_script("log", None);
        assert!(matches!(result.err().unwrap(), RhaiScriptValidationError::InvalidReturnType(_)));
    }

    #[test]
    fn test_validate_bare_call_null_checks() {
        let validator = create_validator();
        for script in ["decoded_call == ()", "decoded_call != ()"] {
            let result = validator.validate_script(script, None);
            assert!(result.is_ok(), "Expected Ok for '{script}', got {:?}", result.err());
        }
    }

    #[test]
    fn test_validate_analysis_valid_tx() {
        let validator = create_validator();
        let script = "tx.value > parse_bigint(100) && tx.from == address(\"0x0000000000000000000000000000000000000123\")";
        let analysis = validator.compiler.analyze_script(script).unwrap();
        let result = validator.validate_analysis(analysis, None);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_analysis_valid_static_log() {
        let validator = create_validator();
        let script = "log.name == \"Transfer\" && log.address == address(\"0x0000000000000000000000000000000000000abc\")";
        let analysis = validator.compiler.analyze_script(script).unwrap();
        let abi = serde_json::from_str(erc20_abi_json()).unwrap();
        let result = validator.validate_analysis(analysis, Some(&abi));
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_analysis_valid_dynamic_log() {
        let validator = create_validator();
        let script = "log.params.value > usdc(10)"; // Valid dynamic log field
        let analysis = validator.compiler.analyze_script(script).unwrap();
        let abi = serde_json::from_str(erc20_abi_json()).unwrap();
        let result = validator.validate_analysis(analysis, Some(&abi));
        assert!(result.is_ok(), "Expected valid analysis, got error: {:?}", result.err());
    }

    #[test]
    fn test_validate_analysis_valid_tx_and_log() {
        let validator = create_validator();
        let script = "tx.value > parse_bigint(100) && log.name == \"Transfer\"";
        let analysis = validator.compiler.analyze_script(script).unwrap();
        let abi = serde_json::from_str(erc20_abi_json()).unwrap();
        let result = validator.validate_analysis(analysis, Some(&abi));
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_analysis_valid_static_and_dynamic_log() {
        let validator = create_validator();
        let script = "log.address == address(\"0x0000000000000000000000000000000000000abc\") && log.params.from == address(\"0x0000000000000000000000000000000000000123\")";
        let analysis = validator.compiler.analyze_script(script).unwrap();
        let abi = serde_json::from_str(erc20_abi_json()).unwrap();
        let result = validator.validate_analysis(analysis, Some(&abi));
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_analysis_valid_decoded_call() {
        let validator = create_validator();
        let script = "decoded_call.name == \"transfer\" && decoded_call.params._to == address(\"0x0000000000000000000000000000000000000456\")";
        let analysis = validator.compiler.analyze_script(script).unwrap();
        let abi = serde_json::from_str(erc20_abi_json()).unwrap();
        let result = validator.validate_analysis(analysis, Some(&abi));
        assert!(result.is_ok(), "Expected valid analysis, got error: {:?}", result.err());
    }

    #[test]
    fn test_validate_analysis_invalid_abi_field() {
        let validator = create_validator();
        let script = "log.params.nonexistent_field == 42"; // Field not in ABI
        let analysis = validator.compiler.analyze_script(script).unwrap();
        let abi = serde_json::from_str(erc20_abi_json()).unwrap();
        let result = validator.validate_analysis(analysis, Some(&abi));
        assert!(result.is_err());
        assert!(matches!(result.err().unwrap(), RhaiScriptValidationError::InvalidAbiField(_)));
    }

    #[test]
    fn test_validate_analysis_invalid_static_field() {
        let validator = create_validator();
        let script = "tx.invalid_field == 42"; // Invalid static field
        let analysis = validator.compiler.analyze_script(script).unwrap();
        let result = validator.validate_analysis(analysis, None);
        assert!(result.is_err());
        assert!(matches!(result.err().unwrap(), RhaiScriptValidationError::InvalidField(_)));
    }

    #[test]
    fn test_validate_analysis_invalid_call_static_field() {
        let validator = create_validator();
        let script = "decoded_call.invalid_field == 42"; // Invalid static field
        let analysis = validator.compiler.analyze_script(script).unwrap();
        let result = validator.validate_analysis(analysis, None);
        assert!(result.is_err());
        assert!(matches!(result.err().unwrap(), RhaiScriptValidationError::InvalidField(_)));
    }

    #[test]
    fn test_validate_analysis_invalid_call_dynamic_field() {
        let validator = create_validator();
        let script = "decoded_call.params.nonexistent_field == 42"; // Field not in ABI
        let analysis = validator.compiler.analyze_script(script).unwrap();
        let abi = serde_json::from_str(erc20_abi_json()).unwrap();
        let result = validator.validate_analysis(analysis, Some(&abi));
        assert!(result.is_err());
        assert!(matches!(result.err().unwrap(), RhaiScriptValidationError::InvalidAbiField(_)));
    }

    #[test]
    fn test_validate_analysis_invalid_static_field_with_abi() {
        let validator = create_validator();
        let script = "tx.nonexistent_field > 100";
        let abi = serde_json::from_str(erc20_abi_json()).unwrap();
        let result = validator.validate_script(script, Some(&abi));

        assert!(result.is_err());
        assert!(matches!(result.err().unwrap(), RhaiScriptValidationError::InvalidField(_)));
    }

    #[test]
    fn test_validate_analysis_sets_requires_receipt() {
        let validator = create_validator();
        for path in get_valid_receipt_rhai_paths() {
            // effective_gas_price carries BigInt; bounded receipt fields stay i64.
            let literal = if path == "tx.effective_gas_price" { "parse_bigint(0)" } else { "0" };
            let analysis =
                validator.compiler.analyze_script(&format!("{path} > {literal}")).unwrap();
            let result = validator.validate_analysis(analysis, None).unwrap();
            assert!(result.requires_receipt, "{path}");
        }
    }

    #[test]
    fn test_validate_script_with_syntax_error() {
        let validator = create_validator();
        // Script with an unclosed parenthesis
        let script = "tx.value > (100";
        let result = validator.validate_script(script, None);

        assert!(result.is_err());
        assert!(matches!(result.err().unwrap(), RhaiScriptValidationError::RhaiSyntaxError(_)));
    }

    #[test]
    fn test_validate_empty_script_fails_return_type() {
        let validator = create_validator();
        let script = "";
        let result = validator.validate_script(script, None);

        assert!(result.is_err());
        let err = result.err().unwrap();
        assert!(
            matches!(err, RhaiScriptValidationError::InvalidReturnType(_)),
            "Expected InvalidReturnType, got {:?}",
            err
        );
    }

    #[test]
    fn test_validate_analysis_log_params_access_without_abi() {
        let validator = create_validator();
        let script = "log.params.amount > parse_bigint(100)"; // Accessing log.params without ABI
        let analysis = validator.compiler.analyze_script(script).unwrap();
        let result = validator.validate_analysis(analysis, None);
        assert!(result.is_err());
        assert!(matches!(result.err().unwrap(), RhaiScriptValidationError::InvalidAbiField(_)));
    }

    #[test]
    fn test_validate_literal_boolean_script() {
        let validator = create_validator();
        let script = "true";
        let result = validator.validate_script(script, None).unwrap();

        assert!(result.ast_analysis.accessed_variables.is_empty());
        assert!(!result.requires_receipt);
        assert!(!result.ast_analysis.accesses_log_variable);
    }

    #[test]
    fn test_validate_local_variable_script() {
        let validator = create_validator();
        let script = "let x = 10; x > 5";
        let result = validator.validate_script(script, None).unwrap();

        assert!(result.ast_analysis.accessed_variables.contains("x"));
        assert!(!result.requires_receipt);
        assert!(!result.ast_analysis.accesses_log_variable);
    }

    /// max_operations=0 makes the wall-clock deadline the only evaluation bound.
    #[test]
    fn test_validate_script_non_terminating_script_times_out() {
        let compiler = Arc::new(RhaiCompiler::new(RhaiConfig {
            max_operations: 0,
            execution_timeout: Duration::from_millis(100),
            ..RhaiConfig::default()
        }));
        let validator = RhaiScriptValidator::new(compiler);

        let script = "let x = 0; while x >= 0 { x += 1; } x < 0";
        let start = Instant::now();
        let err = validator.validate_script(script, None).unwrap_err();

        assert!(start.elapsed() < Duration::from_secs(5));
        assert!(
            matches!(err, RhaiScriptValidationError::RhaiEvaluationError(_)),
            "Expected RhaiEvaluationError, got {err:#}"
        );
    }

    fn assert_operand_mismatch(script: &str, path: &str, expected: &str) {
        let validator = create_validator();
        let err = validator.validate_script(script, None).unwrap_err();
        let rendered = format!("{err:#}");
        assert!(matches!(err, RhaiScriptValidationError::OperandTypeMismatch { .. }), "{rendered}");
        assert!(rendered.contains(&format!("Type mismatch: '{path}' is {expected}")), "{rendered}");
    }

    #[test]
    fn test_operand_types_reject_address_string_both_orders() {
        let addr = "0x0000000000000000000000000000000000000abc";
        for (script, path) in [
            (format!(r#"tx.from == "{addr}""#), "tx.from"),
            (format!(r#""{addr}" == tx.from"#), "tx.from"),
            (format!(r#"tx.to != "{addr}""#), "tx.to"),
            (format!(r#"log.address == "{addr}""#), "log.address"),
        ] {
            assert_operand_mismatch(&script, path, "an Address");
        }
    }

    #[test]
    fn test_operand_types_error_names_remediation() {
        let validator = create_validator();
        let script = r#"tx.from == "0x1""#;
        let err = validator.validate_script(script, None).unwrap_err();
        let rendered = format!("{err:#}");
        assert!(rendered.contains("raw string literal"), "{rendered}");
        assert!(rendered.contains(r#"address("0x...")"#), "{rendered}");
    }

    #[test]
    fn test_operand_types_reject_bigint_int_literal_both_orders() {
        for (script, path) in [
            ("tx.value > 100", "tx.value"),
            ("100 < tx.value", "tx.value"),
            ("tx.gas_price == 1", "tx.gas_price"),
            ("tx.max_fee_per_gas <= 5", "tx.max_fee_per_gas"),
            ("tx.max_priority_fee_per_gas >= 3", "tx.max_priority_fee_per_gas"),
            ("tx.effective_gas_price < 2", "tx.effective_gas_price"),
        ] {
            assert_operand_mismatch(script, path, "a BigInt");
        }
    }

    #[test]
    fn test_operand_types_reject_bigint_float_literal() {
        assert_operand_mismatch("tx.value > 1.5", "tx.value", "a BigInt");
    }

    #[test]
    fn test_operand_types_error_names_bigint_remediation() {
        let validator = create_validator();
        let err = validator.validate_script("tx.value > 100", None).unwrap_err();
        let rendered = format!("{err:#}");
        assert!(rendered.contains("integer literal 100"), "{rendered}");
        assert!(rendered.contains("parse_bigint(...) or to_bigint()"), "{rendered}");
    }

    #[test]
    fn test_operand_types_reject_membership_raw_string_elements() {
        let addr = "0x0000000000000000000000000000000000000abc";
        for (script, path) in [
            (format!(r#"tx.from in ["{addr}"]"#), "tx.from"),
            (format!(r#"["{addr}"].contains(tx.from)"#), "tx.from"),
            (format!(r#"tx.to in ["{addr}", "{addr}"]"#), "tx.to"),
            // A dynamic element prevents constant-folding of the array.
            (format!(r#"tx.from in [tx.to, "{addr}"]"#), "tx.from"),
        ] {
            assert_operand_mismatch(&script, path, "an Address");
        }
    }

    #[test]
    fn test_operand_types_membership_error_names_element_remediation() {
        let validator = create_validator();
        let err = validator.validate_script(r#"tx.from in ["0x1"]"#, None).unwrap_err();
        let rendered = format!("{err:#}");
        assert!(rendered.contains("raw string element"), "{rendered}");
        assert!(rendered.contains("array elements"), "{rendered}");
    }

    #[test]
    fn test_operand_types_known_paths_reject_every_literal_variant() {
        let validator = create_validator();
        let abi = serde_json::from_str::<JsonAbi>(erc20_abi_json()).unwrap();
        let addr = "0x0000000000000000000000000000000000000abc";

        let comparisons: [(&str, &str, String, &str, &str); 7] = [
            (
                "an Address",
                "tx.from",
                format!(r#"tx.from == "{addr}""#),
                "raw string literal",
                r#"address("0x...")"#,
            ),
            (
                "an Address",
                "tx.from",
                "tx.from == 0".to_string(),
                "integer literal",
                r#"address("0x...")"#,
            ),
            (
                "an Address",
                "tx.from",
                "tx.from != 5".to_string(),
                "integer literal",
                r#"address("0x...")"#,
            ),
            (
                "an Address",
                "tx.from",
                "tx.from == 1.5".to_string(),
                "float literal",
                r#"address("0x...")"#,
            ),
            (
                "a BigInt",
                "tx.value",
                r#"tx.value == "100""#.to_string(),
                "raw string literal",
                "parse_bigint(...)",
            ),
            (
                "a BigInt",
                "tx.value",
                "tx.value > 1000".to_string(),
                "integer literal",
                "parse_bigint(...)",
            ),
            (
                "a BigInt",
                "tx.value",
                "tx.value > 1.5".to_string(),
                "float literal",
                "parse_bigint(...)",
            ),
        ];
        let memberships: [(&str, &str, String, &str, &str); 6] = [
            (
                "an Address",
                "tx.from",
                format!(r#"tx.from in ["{addr}"]"#),
                "raw string element",
                "array elements",
            ),
            (
                "an Address",
                "tx.from",
                "tx.from in [0,1]".to_string(),
                "integer element",
                "array elements",
            ),
            (
                "an Address",
                "tx.to",
                "tx.to in [2.5]".to_string(),
                "float element",
                "array elements",
            ),
            (
                "a BigInt",
                "log.params.value",
                r#"log.params.value in ["100"]"#.to_string(),
                "raw string element",
                "array elements with parse_bigint",
            ),
            (
                "a BigInt",
                "tx.value",
                "tx.value in [1000,2000]".to_string(),
                "integer element",
                "array elements with parse_bigint",
            ),
            (
                "a BigInt",
                "tx.value",
                "tx.value in [1.5]".to_string(),
                "float element",
                "array elements with parse_bigint",
            ),
        ];

        for (kind, path, script, actual, advice) in comparisons.into_iter().chain(memberships) {
            let err = validator.validate_script(&script, Some(&abi)).unwrap_err();
            let rendered = format!("{err:#}");
            assert!(
                matches!(err, RhaiScriptValidationError::OperandTypeMismatch { .. }),
                "{script} => {rendered}"
            );
            assert!(rendered.contains(&format!("'{path}' is {kind}")), "{script} => {rendered}");
            assert!(rendered.contains(actual), "{script} => {rendered}");
            assert!(rendered.contains(advice), "{script} => {rendered}");
            if kind == "a BigInt" && actual.starts_with("raw string") {
                assert!(!rendered.contains("to_bigint()"), "{script} => {rendered}");
            }
        }
    }

    #[test]
    fn test_operand_types_reject_malformed_address_literal() {
        let validator = create_validator();
        let err = validator
            .validate_script(r#"address("0xzz00000000000000000000000000000000000000")"#, None)
            .unwrap_err();
        let rendered = format!("{err:#}");
        assert!(
            matches!(err, RhaiScriptValidationError::InvalidAddressLiteral { .. }),
            "{rendered}"
        );
        assert!(rendered.contains("Malformed address(...) literal"), "{rendered}");
        let RhaiScriptValidationError::InvalidAddressLiteral { literal: got, source } = err else {
            unreachable!()
        };
        assert_eq!(got, "0xzz00000000000000000000000000000000000000");
        assert!(matches!(source, AddressError::Hex(_)), "{source}");
    }

    #[test]
    fn test_operand_types_validate_address_literal_in_short_circuit_branch() {
        let validator = create_validator();
        let err = validator
            .validate_script(r#"tx.value > parse_bigint(0) || address("nope") == tx.from"#, None)
            .unwrap_err();
        let rendered = format!("{err:#}");
        assert!(
            matches!(err, RhaiScriptValidationError::InvalidAddressLiteral { .. }),
            "{rendered}"
        );
    }

    #[test]
    fn test_operand_types_reject_short_circuit_comparison() {
        assert_operand_mismatch(
            r#"tx.value > parse_bigint(0) && tx.from == "0x1""#,
            "tx.from",
            "an Address",
        );
    }

    #[test]
    fn test_operand_types_accept_wrapped_operands() {
        let validator = create_validator();
        let addr = "0x0000000000000000000000000000000000000abc";
        for script in [
            format!(r#"tx.from == address("{addr}")"#),
            format!(r#"tx.from in [address("{addr}")]"#),
            format!(r#"[address("{addr}")].contains(tx.from)"#),
            "tx.value > parse_bigint(100)".to_string(),
            "tx.value > parse_bigint(\"100\")".to_string(),
            // Membership with explicit constructors stays admitted.
            "tx.value in [parse_bigint(1000)]".to_string(),
            // Bounded receipt fields are i64 and keep integer literals.
            "tx.gas_used > 0".to_string(),
            "tx.status == 1".to_string(),
        ] {
            let result = validator.validate_script(&script, None);
            assert!(result.is_ok(), "{script} => {:?}", result.err().map(|e| format!("{e:#}")));
        }
    }

    #[test]
    fn test_operand_types_skip_aliases_and_dynamic_operands() {
        let validator = create_validator();
        for script in [
            r#"let a = "0x1"; tx.from == a"#,
            r#"let a = tx.from; a == "0x1""#,
            r#"log.name == "Transfer""#,
        ] {
            let analysis = validator.compiler.analyze_script(script).unwrap();
            let result = validator.validate_operand_types(&analysis, None);
            assert!(result.is_ok(), "{script} => {:?}", result.err().map(|e| format!("{e:#}")));
        }
        let err = validator.validate_script(r#"let a = "0x1"; tx.from == a"#, None).unwrap_err();
        assert!(matches!(err, RhaiScriptValidationError::RhaiEvaluationError(_)), "{err:#}");
    }

    #[test]
    fn test_operand_types_reject_abi_param_mismatches() {
        let validator = create_validator();
        let abi = serde_json::from_str::<JsonAbi>(erc20_abi_json()).unwrap();

        for (script, path) in [
            (r#"log.params.from == "0x1""#, "log.params.from"),
            (r#""0x1" == log.params.to"#, "log.params.to"),
            (r#"decoded_call.params._to == "0x1""#, "decoded_call.params._to"),
            (r#"log.params.value > 1000"#, "log.params.value"),
            (r#"decoded_call.params._value < 5"#, "decoded_call.params._value"),
        ] {
            let err = validator.validate_script(script, Some(&abi)).unwrap_err();
            let rendered = format!("{err:#}");
            assert!(
                matches!(err, RhaiScriptValidationError::OperandTypeMismatch { .. }),
                "{script} => {rendered}"
            );
            assert!(rendered.contains(&format!("'{path}'")), "{rendered}");
        }
    }

    #[test]
    fn test_operand_types_accept_abi_params_of_matching_type() {
        let validator = create_validator();
        let abi = serde_json::from_str::<JsonAbi>(erc20_abi_json()).unwrap();
        let addr = "0x0000000000000000000000000000000000000abc";

        for script in [
            format!(r#"log.params.from == address("{addr}")"#),
            format!(r#"decoded_call.params._to == address("{addr}")"#),
            r#"log.params.value > parse_bigint(1000)"#.to_string(),
            r#"decoded_call.params._value > parse_bigint("5")"#.to_string(),
        ] {
            let result = validator.validate_script(&script, Some(&abi));
            assert!(result.is_ok(), "{script} => {:?}", result.err().map(|e| format!("{e:#}")));
        }
    }

    /// Conflicting or unsupported ABI parameter types are not guessed.
    #[test]
    fn test_operand_types_skip_conflicting_abi_param_names() {
        let validator = create_validator();
        let abi = serde_json::from_str::<JsonAbi>(
            r#"[
                {"type":"event","name":"A","inputs":[{"name":"x","type":"address","indexed":false}],"anonymous":false},
                {"type":"event","name":"B","inputs":[{"name":"x","type":"uint256","indexed":false}],"anonymous":false},
                {"type":"event","name":"C","inputs":[{"name":"w","type":"address","indexed":false}],"anonymous":false},
                {"type":"event","name":"D","inputs":[{"name":"w","type":"string","indexed":false}],"anonymous":false},
                {"type":"event","name":"E","inputs":[{"name":"z","type":"address[]","indexed":false}],"anonymous":false},
                {"type":"event","name":"F","inputs":[{"name":"v","type":"address","indexed":false}],"anonymous":false}
            ]"#,
        )
        .unwrap();

        for script in
            [r#"log.params.x == "0x1""#, r#"log.params.w == "0x1""#, r#"log.params.z == "0x1""#]
        {
            let result = validator.validate_script(script, Some(&abi));
            assert!(result.is_ok(), "{script} => {:?}", result.err().map(|e| format!("{e:#}")));
        }
        let err = validator.validate_script(r#"log.params.v == "0x1""#, Some(&abi)).unwrap_err();
        assert!(matches!(err, RhaiScriptValidationError::OperandTypeMismatch { .. }), "{err:#}");
    }

    /// Event and function parameter types must not leak across roots.
    #[test]
    fn test_operand_types_type_event_and_function_params_independently() {
        let validator = create_validator();
        let abi = serde_json::from_str::<JsonAbi>(
            r#"[
                {"type":"event","name":"A","inputs":[{"name":"x","type":"address","indexed":false}],"anonymous":false},
                {"type":"function","name":"f","inputs":[{"name":"x","type":"uint256"}],"stateMutability":"nonpayable","outputs":[]}
            ]"#,
        )
        .unwrap();
        let addr = "0x0000000000000000000000000000000000000abc";

        let err = validator.validate_script(r#"log.params.x == "0x1""#, Some(&abi)).unwrap_err();
        let rendered = format!("{err:#}");
        assert!(matches!(err, RhaiScriptValidationError::OperandTypeMismatch { .. }), "{rendered}");
        assert!(rendered.contains("an Address"), "{rendered}");
        let result =
            validator.validate_script(&format!(r#"log.params.x == address("{addr}")"#), Some(&abi));
        assert!(result.is_ok(), "{:?}", result.err().map(|e| format!("{e:#}")));

        // The function root types the same name as BigInt, not Address.
        let err =
            validator.validate_script(r#"decoded_call.params.x == "0x1""#, Some(&abi)).unwrap_err();
        let rendered = format!("{err:#}");
        assert!(matches!(err, RhaiScriptValidationError::OperandTypeMismatch { .. }), "{rendered}");
        assert!(rendered.contains("a BigInt"), "{rendered}");
        let result =
            validator.validate_script(r#"decoded_call.params.x == parse_bigint(1)"#, Some(&abi));
        assert!(result.is_ok(), "{:?}", result.err().map(|e| format!("{e:#}")));
    }
}
