use alloy::{dyn_abi::DynSolValue, rpc::types::Log};
use serde::Serialize;
use serde_json::Value;

/// A decoded Ethereum contract event (log).
///
/// This struct combines the raw log data with a human-readable name and the
/// decoded parameter values from the contract's ABI.
#[derive(Debug, Clone)]
pub struct DecodedLog {
    /// The original raw log.
    pub log: Log,
    /// The name of the event, as defined in the ABI (e.g., "Transfer").
    pub name: String,
    /// The decoded parameter values from the event.
    pub params: Vec<(String, DynSolValue)>,
}

impl Serialize for DecodedLog {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        const FIELD_COUNT: usize = 3;
        let mut state = serializer.serialize_struct("DecodedLog", FIELD_COUNT)?;
        state.serialize_field("log", &self.log)?;
        state.serialize_field("name", &self.name)?;

        state.serialize_field("params", &params_to_json(&self.params))?;
        state.end()
    }
}

/// A decoded Ethereum contract function call.
///
/// This struct holds the function name and its decoded input parameters
/// from the contract's ABI.
#[derive(Debug, Clone)]
pub struct DecodedCall {
    /// The name of the function, as defined in the ABI (e.g., "transfer").
    pub name: String,
    /// The decoded input parameters for the function.
    pub params: Vec<(String, DynSolValue)>,
}

impl Serialize for DecodedCall {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        const FIELD_COUNT: usize = 2;
        let mut state = serializer.serialize_struct("DecodedCall", FIELD_COUNT)?;
        state.serialize_field("name", &self.name)?;

        state.serialize_field("params", &params_to_json(&self.params))?;
        state.end()
    }
}

/// Converts `DynSolValue` to its JSON representation.
///
/// `Int`/`Uint` are always decimal strings, never JSON numbers, so a value's
/// JSON type never depends on its magnitude and 256-bit precision survives;
/// Rhai scripts see these values as `BigInt` via `argus_rhai` instead.
pub fn dyn_sol_value_to_json(value: &DynSolValue) -> Value {
    use DynSolValue::*;

    match value {
        Address(a) => Value::String(a.to_checksum(None)),
        Bool(b) => Value::Bool(*b),
        Bytes(b) => Value::String(format!("0x{}", hex::encode(b))),
        FixedBytes(fb, _) => Value::String(format!("0x{}", hex::encode(fb))),
        Int(i, _) => Value::String(i.to_string()),
        Uint(u, _) => Value::String(u.to_string()),
        String(s) => Value::String(s.clone()),
        Array(v) | FixedArray(v) | Tuple(v) => {
            Value::Array(v.iter().map(dyn_sol_value_to_json).collect())
        }
        _ => Value::Null,
    }
}

/// Builds the `params` JSON object for the `Serialize` impls above and action match payloads.
pub fn params_to_json(params: &[(String, DynSolValue)]) -> Value {
    Value::Object(
        params.iter().map(|(name, value)| (name.clone(), dyn_sol_value_to_json(value))).collect(),
    )
}

#[cfg(test)]
mod tests {
    use alloy::{
        dyn_abi::DynSolValue,
        primitives::{Function, I256, U256, address},
    };
    use serde_json::json;

    use argus_core::test_utils::LogBuilder;

    use super::{DecodedCall, DecodedLog, dyn_sol_value_to_json};

    const CHECKSUM_ADDRESS: &str = "0x1234567890AbcdEF1234567890aBcdef12345678";

    #[test]
    fn test_dyn_sol_value_to_json_pins_every_arm() {
        let rows: Vec<(&str, DynSolValue, serde_json::Value)> = vec![
            (
                "address",
                DynSolValue::Address(address!("0x1234567890abcdef1234567890abcdef12345678")),
                json!(CHECKSUM_ADDRESS),
            ),
            ("bool", DynSolValue::Bool(true), json!(true)),
            ("bytes", DynSolValue::Bytes(vec![0xde, 0xad].into()), json!("0xdead")),
            (
                "fixed_bytes",
                DynSolValue::FixedBytes([0xab; 32].into(), 32),
                json!(format!("0x{}", "ab".repeat(32))),
            ),
            ("int", DynSolValue::Int(I256::try_from(-123).unwrap(), 256), json!("-123")),
            (
                "int_over_i64",
                DynSolValue::Int(I256::try_from(i64::MIN as i128 - 1).unwrap(), 256),
                json!("-9223372036854775809"),
            ),
            ("uint", DynSolValue::Uint(U256::from(5000), 256), json!("5000")),
            (
                "uint_over_i64",
                DynSolValue::Uint(U256::from(i64::MAX as u64) + U256::from(1), 256),
                json!("9223372036854775808"),
            ),
            ("string", DynSolValue::String("x".into()), json!("x")),
            (
                "array",
                DynSolValue::Array(vec![DynSolValue::Uint(U256::from(1), 256)]),
                json!(["1"]),
            ),
            ("fixed_array", DynSolValue::FixedArray(vec![DynSolValue::Bool(true)]), json!([true])),
            (
                "tuple",
                DynSolValue::Tuple(vec![
                    DynSolValue::Uint(U256::from(1), 256),
                    DynSolValue::Address(address!("0x1234567890abcdef1234567890abcdef12345678")),
                ]),
                json!(["1", CHECKSUM_ADDRESS]),
            ),
            ("function", DynSolValue::Function(Function::new([0x01; 24])), json!(null)),
        ];

        for (label, input, expected) in rows {
            assert_eq!(dyn_sol_value_to_json(&input), expected, "{label}");
        }
    }

    #[test]
    fn test_decoded_call_serializes_params_as_strings() {
        let call = DecodedCall {
            name: "transfer".to_string(),
            params: vec![
                ("amount".to_string(), DynSolValue::Uint(U256::from(5000), 256)),
                (
                    "recipient".to_string(),
                    DynSolValue::Address(address!("0x1234567890abcdef1234567890abcdef12345678")),
                ),
            ],
        };

        assert_eq!(
            serde_json::to_value(&call).unwrap(),
            json!({
                "name": "transfer",
                "params": {"amount": "5000", "recipient": CHECKSUM_ADDRESS},
            })
        );
    }

    #[test]
    fn test_decoded_log_serializes_params() {
        let log = DecodedLog {
            log: LogBuilder::new().build().into(),
            name: "Transfer".to_string(),
            params: vec![("amount".to_string(), DynSolValue::Uint(U256::from(5000), 256))],
        };

        let value = serde_json::to_value(&log).unwrap();
        assert_eq!(value["params"], json!({"amount": "5000"}));
    }
}
