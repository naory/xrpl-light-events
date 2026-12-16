//! What a subscriber asks for, and whether an event is it.

use std::collections::HashSet;

use bigdecimal::{BigDecimal, Zero};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::amount::{is_address, parse_asset, parse_decimal, Amount, Asset};
use crate::event::{BalanceAsset, Details, Event, Kind};

/// Most accounts one subscription may watch.
pub const MAX_ACCOUNTS: usize = 1000;

/// A subscription as the user writes it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub accounts: Vec<String>,
    pub kinds: Vec<Kind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination_tag: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asset: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_amount: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_url: Option<String>,
}

impl Spec {
    /// Checks everything that can be checked up front. A filter that could never apply is an
    /// error, because ignoring it would send, or hide, events the user did not expect.
    pub fn validate(self) -> Result<Rule, String> {
        if self.kinds.is_empty() {
            return Err("kinds must name at least one event kind".into());
        }
        if self.accounts.is_empty() && !self.kinds.iter().all(|k| k.is_system()) {
            return Err("accounts may be empty only if every kind is a system kind".into());
        }
        if self.accounts.len() > MAX_ACCOUNTS {
            return Err(format!("at most {MAX_ACCOUNTS} accounts are allowed"));
        }
        if let Some(bad) = self.accounts.iter().find(|a| !is_address(a)) {
            return Err(format!("{bad} is not a valid classic address"));
        }
        let only = |ok: fn(Kind) -> bool| self.kinds.iter().all(|&k| ok(k));
        if self.destination_tag.is_some() && !only(Kind::is_payment) {
            return Err("destination_tag applies to payment kinds only".into());
        }
        if self.asset.is_some() && !only(|k| k.is_payment() || k == Kind::BalanceChanged) {
            return Err("asset applies to payment kinds and balance.changed only".into());
        }
        let asset = self.asset.as_ref().map(parse_asset).transpose()?;
        let min_amount = match (&self.min_amount, &asset) {
            (None, _) => None,
            (Some(_), None) => return Err("min_amount needs an asset".into()),
            (Some(min), Some(asset)) => Some(parse_min(min, asset)?),
        };
        if let Some(url) = &self.webhook_url {
            check_url(url)?;
        }
        Ok(Rule {
            accounts: self.accounts.into_iter().collect(),
            kinds: self.kinds.into_iter().collect(),
            destination_tag: self.destination_tag,
            asset,
            min_amount,
        })
    }
}

fn parse_min(min: &str, asset: &Asset) -> Result<BigDecimal, String> {
    let n = parse_decimal(min)
        .filter(|n| *n >= BigDecimal::zero())
        .ok_or("min_amount must be a decimal number, zero or more")?;
    if *asset == Asset::Xrp && !n.is_integer() {
        return Err("min_amount for XRP is in drops, so it must be a whole number".into());
    }
    Ok(n)
}

fn check_url(url: &str) -> Result<(), String> {
    let ok = ureq::get(url)
        .request_url()
        .is_ok_and(|u| ["http", "https"].contains(&u.scheme()) && !u.host().is_empty());
    ok.then_some(())
        .ok_or_else(|| "webhook_url must be a full http or https URL".into())
}

/// A checked [`Spec`], ready to match.
#[derive(Debug, Clone)]
pub struct Rule {
    accounts: HashSet<String>,
    kinds: HashSet<Kind>,
    destination_tag: Option<u32>,
    asset: Option<Asset>,
    min_amount: Option<BigDecimal>,
}

impl Rule {
    /// Whether this event should be delivered. When the ledger does not say how much moved, the
    /// amount filters let the event through: a false alert is better than a missed one.
    pub fn matches(&self, event: &Event) -> bool {
        if !self.kinds.contains(&event.kind) {
            return false;
        }
        if event.kind.is_system() {
            return true;
        }
        let Some(account) = &event.account else {
            return false;
        };
        if !self.accounts.contains(account) {
            return false;
        }
        match &event.details {
            Details::Payment {
                amount,
                counterparty,
                destination_tag,
                ..
            } => {
                let recipient = match event.kind {
                    Kind::PaymentSent => counterparty,
                    _ => account,
                };
                let tag_ok =
                    self.destination_tag.is_none() || self.destination_tag == *destination_tag;
                let amount_ok = |a: &Amount| {
                    let wanted = self.asset.as_ref();
                    wanted.is_none_or(|w| paid_in(w, &a.asset, recipient))
                        && self.is_enough(&a.value)
                };
                tag_ok && amount.as_ref().is_none_or(amount_ok)
            }
            Details::Balance { asset, change, .. } => {
                self.asset
                    .as_ref()
                    .is_none_or(|want| same_asset(want, asset, account))
                    && change.as_ref().is_none_or(|c| self.is_enough(c))
            }
            _ => true,
        }
    }

    fn is_enough(&self, value: &BigDecimal) -> bool {
        self.min_amount
            .as_ref()
            .is_none_or(|min| value.abs() >= *min)
    }
}

/// A payment that still names the recipient as issuer could be in anyone's tokens, so only the
/// currency counts.
fn paid_in(want: &Asset, have: &Asset, recipient: &str) -> bool {
    match (want, have) {
        (Asset::Token { currency: w, .. }, Asset::Token { currency, issuer })
            if issuer == recipient =>
        {
            w == currency
        }
        _ => want == have,
    }
}

/// A trust line does not say which side is the issuer, so either may be.
fn same_asset(want: &Asset, have: &BalanceAsset, account: &str) -> bool {
    match (want, have) {
        (Asset::Xrp, BalanceAsset::Xrp) => true,
        (
            Asset::Token { currency, issuer },
            BalanceAsset::Token {
                currency: c,
                counterparty,
            },
        ) => currency == c && (issuer == counterparty || issuer == account),
        (Asset::Mpt { id }, BalanceAsset::Mpt { id: have }) => id == have,
        _ => false,
    }
}
