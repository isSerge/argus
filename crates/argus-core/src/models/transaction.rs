//! EVM transaction data structures.

use alloy::{
    consensus::{Transaction as ConsensusTransaction, TxType, Typed2718 as _},
    network::AnyRpcTransaction,
    primitives::{Address, B256, Bytes, U256},
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::models::TransactionReceipt;

/// A newtype wrapper around `alloy::network::AnyRpcTransaction` to create a
/// stable API boundary for the rest of the application. The `Any` variant
/// tolerates chain-specific transaction types (e.g. OP-stack deposits,
/// Orbit system transactions).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Transaction(pub AnyRpcTransaction);

impl Transaction {
    /// Returns the transaction hash.
    pub fn hash(&self) -> B256 {
        alloy::network::TransactionResponse::tx_hash(&self.0)
    }

    /// Returns the recipient address, or `None` if it is a contract creation.
    pub fn to(&self) -> Option<Address> {
        self.0.inner.to()
    }

    /// Returns the sender address.
    pub fn from(&self) -> Address {
        alloy::network::TransactionResponse::from(&self.0)
    }

    /// Returns the transaction input data.
    pub fn input(&self) -> &Bytes {
        self.0.inner.input()
    }

    /// Returns the value transferred in the transaction.
    pub fn value(&self) -> U256 {
        self.0.inner.value()
    }

    /// Returns the gas limit for the transaction.
    pub fn gas(&self) -> u64 {
        self.0.inner.gas_limit()
    }

    /// Returns the gas price for the transaction.
    pub fn gas_price(&self) -> Option<u128> {
        self.0.inner.gas_price()
    }

    /// Returns the transaction nonce.
    pub fn nonce(&self) -> u64 {
        self.0.inner.nonce()
    }

    /// Returns the hash of the block containing the transaction, or `None` if
    /// it's pending.
    pub fn block_hash(&self) -> Option<B256> {
        self.0.block_hash
    }

    /// Returns the number of the block containing the transaction, or `None` if
    /// it's pending.
    pub fn block_number(&self) -> Option<u64> {
        self.0.block_number
    }

    /// Returns the transaction's index position in the block, or `None` if it's
    /// pending.
    pub fn transaction_index(&self) -> Option<u64> {
        self.0.transaction_index
    }

    /// Returns the EIP-1559 max fee per gas, or `None` if it's a legacy
    /// transaction.
    pub fn max_fee_per_gas(&self) -> u128 {
        self.0.inner.max_fee_per_gas()
    }

    /// Returns the EIP-1559 max priority fee per gas, or `None` if it's a
    /// legacy transaction.
    pub fn max_priority_fee_per_gas(&self) -> Option<u128> {
        self.0.inner.max_priority_fee_per_gas()
    }

    /// Returns `true` if the transaction is a contract creation.
    pub fn is_contract_creation(&self) -> bool {
        self.0.inner.to().is_none()
    }

    /// Returns the chain ID for the transaction.
    pub fn chain_id(&self) -> Option<u64> {
        self.0.inner.chain_id()
    }

    /// Returns the transaction type byte (e.g. 0x00 legacy, 0x02 EIP-1559,
    /// 0x7e OP-stack deposit, 0x6a Orbit system transaction).
    pub fn transaction_type(&self) -> u8 {
        self.0.ty()
    }

    /// Returns the fee fields exposed by this transaction. Legacy transactions
    /// carry a single `gas_price`; EIP-1559 transactions carry max fees.
    /// Chain-specific types (OP-stack deposits, Orbit system transactions)
    /// carry no fee fields.
    pub fn fee_fields(&self) -> FeeFields {
        match self.transaction_type() {
            TX_TYPE_LEGACY => FeeFields::Legacy { gas_price: self.gas_price().map(U256::from) },
            TX_TYPE_EIP1559 => FeeFields::Eip1559 {
                max_fee_per_gas: U256::from(self.max_fee_per_gas()),
                max_priority_fee_per_gas: self.max_priority_fee_per_gas().map(U256::from),
            },
            _ => FeeFields::None,
        }
    }

    /// Projects the transaction (and optional receipt) into the `tx` object of action payloads.
    ///
    /// Potentially unbounded integers are decimal strings; bounded ones (`gas_limit`, `nonce`,
    /// `transaction_index`, `status`) stay JSON numbers. Optional fields are omitted when absent.
    pub fn details_json(&self, receipt: Option<&TransactionReceipt>) -> serde_json::Value {
        let mut map = serde_json::Map::new();

        if let Some(to) = self.to() {
            map.insert(KEY_TX_TO.to_string(), json!(to.to_checksum(None)));
        }
        map.insert(KEY_TX_FROM.to_string(), json!(self.from().to_checksum(None)));
        map.insert(KEY_TX_HASH.to_string(), json!(self.hash().to_string()));
        map.insert(KEY_TX_VALUE.to_string(), json!(self.value().to_string()));
        map.insert(KEY_TX_GAS_LIMIT.to_string(), json!(self.gas()));
        map.insert(KEY_TX_NONCE.to_string(), json!(self.nonce()));
        map.insert(KEY_TX_INPUT.to_string(), json!(format!("0x{}", hex::encode(self.input()))));

        if let Some(transaction_index) = self.transaction_index() {
            map.insert(KEY_TX_TRANSACTION_INDEX.to_string(), json!(transaction_index));
        }

        match self.fee_fields() {
            FeeFields::Legacy { gas_price } => {
                if let Some(gas_price) = gas_price {
                    map.insert(KEY_TX_GAS_PRICE.to_string(), json!(gas_price.to_string()));
                }
            }
            FeeFields::Eip1559 { max_fee_per_gas, max_priority_fee_per_gas } => {
                map.insert(KEY_TX_MAX_FEE_PER_GAS.to_string(), json!(max_fee_per_gas.to_string()));
                if let Some(max_priority_fee_per_gas) = max_priority_fee_per_gas {
                    map.insert(
                        KEY_TX_MAX_PRIORITY_FEE_PER_GAS.to_string(),
                        json!(max_priority_fee_per_gas.to_string()),
                    );
                }
            }
            FeeFields::None => {}
        }

        if let Some(receipt) = receipt {
            map.insert(KEY_TX_GAS_USED.to_string(), json!(receipt.gas_used.to_string()));
            map.insert(KEY_TX_STATUS.to_string(), json!(receipt.inner.inner.is_success() as u64));
            map.insert(
                KEY_TX_EFFECTIVE_GAS_PRICE.to_string(),
                json!(receipt.effective_gas_price.to_string()),
            );
        }

        serde_json::Value::Object(map)
    }
}

pub const KEY_TX_TO: &str = "to";
pub const KEY_TX_FROM: &str = "from";
pub const KEY_TX_HASH: &str = "hash";
pub const KEY_TX_VALUE: &str = "value";
pub const KEY_TX_GAS_LIMIT: &str = "gas_limit";
pub const KEY_TX_NONCE: &str = "nonce";
pub const KEY_TX_INPUT: &str = "input";
pub const KEY_TX_BLOCK_NUMBER: &str = "block_number";
pub const KEY_TX_TRANSACTION_INDEX: &str = "transaction_index";
pub const KEY_TX_TRANSACTION_TYPE: &str = "transaction_type";
pub const KEY_TX_GAS_PRICE: &str = "gas_price";
pub const KEY_TX_MAX_FEE_PER_GAS: &str = "max_fee_per_gas";
pub const KEY_TX_MAX_PRIORITY_FEE_PER_GAS: &str = "max_priority_fee_per_gas";
pub const KEY_TX_GAS_USED: &str = "gas_used";
pub const KEY_TX_STATUS: &str = "status";
pub const KEY_TX_EFFECTIVE_GAS_PRICE: &str = "effective_gas_price";

const TX_TYPE_LEGACY: u8 = TxType::Legacy as u8;
const TX_TYPE_EIP1559: u8 = TxType::Eip1559 as u8;

/// Fee fields exposed by a transaction, determined by its type byte.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeeFields {
    /// A legacy (type 0x00) transaction with a single gas price.
    Legacy { gas_price: Option<U256> },
    /// An EIP-1559 (type 0x02) transaction with max fees.
    Eip1559 { max_fee_per_gas: U256, max_priority_fee_per_gas: Option<U256> },
    /// A chain-specific type (deposit, system transaction) with no fee fields.
    None,
}

/// The conversion from the alloy type to our custom type is a zero-cost move.
impl From<AnyRpcTransaction> for Transaction {
    fn from(tx: AnyRpcTransaction) -> Self {
        Self(tx)
    }
}

impl From<Transaction> for AnyRpcTransaction {
    fn from(tx: Transaction) -> Self {
        tx.0
    }
}

#[cfg(test)]
mod tests {
    use alloy::{
        consensus::TxType,
        network::AnyRpcTransaction,
        primitives::{U256, address, b256},
    };

    use super::*;
    use crate::models::transaction_builder::TransactionBuilder;
    use crate::test_utils::ReceiptBuilder;
    use crate::test_utils::fixtures::{
        OP_DEPOSIT_RECEIPT_JSON, OP_DEPOSIT_TX_JSON, ORBIT_SYSTEM_TX_JSON,
    };
    use serde_json::json;

    #[test]
    fn fee_fields_by_transaction_type() {
        let legacy =
            TransactionBuilder::new().gas_price(U256::from(150)).tx_type(TxType::Legacy).build();
        assert_eq!(legacy.fee_fields(), FeeFields::Legacy { gas_price: Some(U256::from(150)) });

        let eip1559 = TransactionBuilder::new().tx_type(TxType::Eip1559).build();
        assert!(matches!(
            eip1559.fee_fields(),
            FeeFields::Eip1559 { max_fee_per_gas: _, max_priority_fee_per_gas: Some(_) }
        ));
    }

    #[test]
    fn parses_op_deposit_transaction() {
        let tx: Transaction = serde_json::from_str::<AnyRpcTransaction>(OP_DEPOSIT_TX_JSON)
            .expect("OP-stack deposit tx (0x7e) must parse")
            .into();

        assert_eq!(tx.transaction_type(), 0x7e);
        assert_eq!(
            tx.hash(),
            b256!("0x233ace96f255608781596edfe1520000bd25b69b122cc101be3abb6689a85322")
        );
        assert_eq!(tx.from(), address!("0xdeaddeaddeaddeaddeaddeaddeaddeaddead0001"));
        assert_eq!(tx.value(), U256::ZERO);
        assert_eq!(tx.fee_fields(), FeeFields::None);
    }

    #[test]
    fn details_json() {
        let tx = TransactionBuilder::new()
            .value(U256::MAX)
            .gas_limit(21000)
            .tx_type(TxType::Eip1559)
            .max_fee_per_gas(U256::from(u128::MAX))
            .build();
        let receipt = ReceiptBuilder::new()
            .gas_used(18500)
            .status(false)
            .effective_gas_price(u128::MAX)
            .build();
        let data = tx.details_json(Some(&receipt));

        assert_eq!(data["value"], json!(U256::MAX.to_string()));
        assert_eq!(data["max_fee_per_gas"], json!(u128::MAX.to_string()));
        assert_eq!(data["gas_used"], json!("18500"));
        assert_eq!(data["effective_gas_price"], json!(u128::MAX.to_string()));
        assert_eq!(data["gas_limit"], json!(21000));
        assert_eq!(data["status"], json!(0));
    }

    #[test]
    fn details_json_legacy_and_creation() {
        let large_gas_price = U256::from(u128::MAX);

        let tx = TransactionBuilder::new()
            .to(None)
            .gas_price(large_gas_price)
            .tx_type(TxType::Legacy)
            .build();

        let data = tx.details_json(None);

        assert!(data.get("to").is_none());
        assert!(data.get("max_fee_per_gas").is_none());
        assert!(data.get("gas_used").is_none());
        assert_eq!(data["gas_price"], json!(large_gas_price.to_string()));
    }

    #[test]
    fn parses_orbit_system_transaction() {
        let tx: Transaction = serde_json::from_str::<AnyRpcTransaction>(ORBIT_SYSTEM_TX_JSON)
            .expect("Orbit system tx (0x6a) must parse")
            .into();

        assert_eq!(tx.transaction_type(), 0x6a);
        assert!(!tx.input().is_empty(), "system tx carries an L1 message payload");
        assert_eq!(tx.value(), U256::ZERO);
        assert_eq!(tx.fee_fields(), FeeFields::None);
    }

    #[test]
    fn parses_op_deposit_receipt() {
        let receipt: crate::models::TransactionReceipt =
            serde_json::from_str(OP_DEPOSIT_RECEIPT_JSON)
                .expect("OP-stack deposit receipt (type 0x7e) must parse");

        assert!(receipt.inner.inner.is_success());
        assert_eq!(receipt.gas_used, 0xb48a);
        assert_eq!(receipt.effective_gas_price, 0);
    }
}
