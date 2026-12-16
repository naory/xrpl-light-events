//! Events and their JSON form.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::amount::Amount;

/// What happened. Serialized by its dotted name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Kind {
    #[serde(rename = "account.tx")]
    AccountTx,
    #[serde(rename = "payment.received")]
    PaymentReceived,
    #[serde(rename = "payment.sent")]
    PaymentSent,
    #[serde(rename = "balance.changed")]
    BalanceChanged,
    #[serde(rename = "trustline.changed")]
    TrustLineChanged,
    #[serde(rename = "security.changed")]
    SecurityChanged,
    #[serde(rename = "system.stalled")]
    SystemStalled,
    #[serde(rename = "system.recovered")]
    SystemRecovered,
    #[serde(rename = "system.gap")]
    SystemGap,
    #[serde(rename = "system.caught_up")]
    SystemCaughtUp,
}

impl Kind {
    /// The dotted name, e.g. `payment.received`.
    pub fn name(self) -> &'static str {
        match self {
            Kind::AccountTx => "account.tx",
            Kind::PaymentReceived => "payment.received",
            Kind::PaymentSent => "payment.sent",
            Kind::BalanceChanged => "balance.changed",
            Kind::TrustLineChanged => "trustline.changed",
            Kind::SecurityChanged => "security.changed",
            Kind::SystemStalled => "system.stalled",
            Kind::SystemRecovered => "system.recovered",
            Kind::SystemGap => "system.gap",
            Kind::SystemCaughtUp => "system.caught_up",
        }
    }

    /// Whether this is about the engine itself and not an account.
    pub fn is_system(self) -> bool {
        self.name().starts_with("system.")
    }

    /// Whether this is one side of a payment.
    pub fn is_payment(self) -> bool {
        matches!(self, Kind::PaymentReceived | Kind::PaymentSent)
    }
}

/// The part of an event that depends on its kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Details {
    AccountTx,
    Payment {
        /// What was delivered. `None` only if the ledger does not say.
        amount: Option<Amount>,
        /// The account on the other side.
        counterparty: String,
        destination_tag: Option<u32>,
        source_tag: Option<u32>,
    },
    System {
        first: Option<u32>,
        last: Option<u32>,
    },
}

impl Details {
    fn to_json(&self, kind: Kind) -> Value {
        match self {
            Details::AccountTx => json!({}),
            Details::Payment {
                amount,
                counterparty,
                destination_tag,
                source_tag,
            } => {
                let side = if kind == Kind::PaymentSent {
                    "to"
                } else {
                    "from"
                };
                json!({
                    "amount": amount.as_ref().map(Amount::to_json),
                    side: counterparty,
                    "destination_tag": destination_tag,
                    "source_tag": source_tag,
                })
            }
            Details::System {
                first: Some(first),
                last: Some(last),
            } => json!({ "first": first, "last": last }),
            Details::System { .. } => json!({}),
        }
    }
}

/// What one transaction did to one account, before it is given an id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Draft {
    pub kind: Kind,
    pub account: String,
    pub details: Details,
}

/// The transaction an event came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxRef {
    pub ledger_index: u32,
    pub ledger_hash: String,
    /// Unix seconds.
    pub close_time: u64,
    pub tx_index: u32,
    pub tx_hash: String,
    pub tx_type: String,
    pub result: String,
}

/// An event as consumers see it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    /// Stable across reprocessing; consumers deduplicate on it.
    pub event_id: String,
    pub kind: Kind,
    /// `None` for system events.
    pub account: Option<String>,
    /// `None` for system events.
    pub tx: Option<TxRef>,
    /// Came from backfill, so it may arrive after newer events.
    pub late: bool,
    pub details: Details,
}

impl Event {
    pub fn to_json(&self) -> Value {
        let mut v = json!({
            "event_id": self.event_id,
            "kind": self.kind,
            "late": self.late,
            "details": self.details.to_json(self.kind),
        });
        if let Some(account) = &self.account {
            v["account"] = json!(account);
        }
        if let Some(tx) = &self.tx {
            v["ledger_index"] = json!(tx.ledger_index);
            v["ledger_hash"] = json!(tx.ledger_hash);
            v["close_time"] = json!(tx.close_time);
            v["tx_index"] = json!(tx.tx_index);
            v["tx_hash"] = json!(tx.tx_hash);
            v["tx_type"] = json!(tx.tx_type);
            v["result"] = json!(tx.result);
        }
        v
    }
}
