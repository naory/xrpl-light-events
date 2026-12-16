//! Exact assets and amounts. Nothing here is ever a float.

use std::str::FromStr;

use bigdecimal::BigDecimal;
use serde_json::{json, Value};
use xrpl_crypto::AccountId;

/// Largest power of ten, either way, accepted in a decimal. Token amounts stay within 96.
const MAX_SCALE: i64 = 200;

/// What an amount is denominated in. Currency codes and MPT ids are in ledger form.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Asset {
    Xrp,
    Token { currency: String, issuer: String },
    Mpt { id: String },
}

/// An exact amount. For XRP the value is in drops.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Amount {
    pub asset: Asset,
    pub value: BigDecimal,
}

impl Amount {
    /// Reads an amount as it appears in a transaction or its metadata.
    pub fn from_xrpl(v: &Value) -> Option<Amount> {
        if let Some(drops) = v.as_str() {
            return Some(Amount {
                asset: Asset::Xrp,
                value: parse_decimal(drops)?,
            });
        }
        let text = |k: &str| v.get(k).and_then(Value::as_str);
        let asset = match text("mpt_issuance_id") {
            Some(id) => Asset::Mpt {
                id: id.to_ascii_uppercase(),
            },
            None => Asset::Token {
                currency: text("currency")?.to_owned(),
                issuer: text("issuer")?.to_owned(),
            },
        };
        Some(Amount {
            asset,
            value: parse_decimal(text("value")?)?,
        })
    }

    /// The JSON used in events.
    pub fn to_json(&self) -> Value {
        let value = plain(&self.value);
        match &self.asset {
            Asset::Xrp => json!({ "currency": "XRP", "drops": value }),
            Asset::Token { currency, issuer } => {
                json!({ "currency": currency, "issuer": issuer, "value": value })
            }
            Asset::Mpt { id } => json!({ "mpt_issuance_id": id, "value": value }),
        }
    }
}

/// Parses an asset a user typed: `"XRP"`, `{"currency","issuer"}` or `{"mpt_issuance_id"}`.
pub fn parse_asset(v: &Value) -> Result<Asset, String> {
    if v.as_str() == Some("XRP") {
        return Ok(Asset::Xrp);
    }
    let Some(o) = v.as_object() else {
        return Err("asset must be \"XRP\" or an object".into());
    };
    if let Some(key) = o
        .keys()
        .find(|k| !["currency", "issuer", "mpt_issuance_id"].contains(&k.as_str()))
    {
        return Err(format!("asset has an unknown field {key}"));
    }
    let text = |k: &str| o.get(k).and_then(Value::as_str);
    match (text("currency"), text("issuer"), text("mpt_issuance_id")) {
        (Some("XRP"), None, None) if o.len() == 1 => Ok(Asset::Xrp),
        (Some("XRP"), Some(_), None) => Err("XRP has no issuer".into()),
        (Some(currency), Some(issuer), None) if o.len() == 2 => {
            if !is_address(issuer) {
                return Err(format!("asset issuer {issuer} is not a valid address"));
            }
            Ok(Asset::Token {
                currency: normalize_currency(currency)?,
                issuer: issuer.to_owned(),
            })
        }
        (None, None, Some(id)) if o.len() == 1 => {
            if id.len() != 48 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err("mpt_issuance_id must be 48 hex characters".into());
            }
            Ok(Asset::Mpt {
                id: id.to_ascii_uppercase(),
            })
        }
        _ => Err("asset needs currency and issuer, or mpt_issuance_id".into()),
    }
}

/// Turns a currency code as people write it (`RLUSD`, `USD`, or 40 hex characters) into the form
/// the ledger uses.
pub fn normalize_currency(code: &str) -> Result<String, String> {
    if code == "XRP" {
        return Err("XRP is not a token currency".into());
    }
    if !code.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(format!(
            "currency {code:?} has characters that are not allowed"
        ));
    }
    match code.len() {
        3 => Ok(code.to_owned()),
        40 if is_raw_letters(code) => {
            let letters = hex::decode(&code[24..30]).map_err(|e| e.to_string())?;
            normalize_currency(&String::from_utf8_lossy(&letters))
        }
        40 if code.bytes().all(|b| b.is_ascii_hexdigit()) => Ok(code.to_ascii_uppercase()),
        4..=20 => Ok(format!("{:0<40}", hex::encode_upper(code))),
        _ => Err(format!(
            "currency {code:?} must be 3 to 20 characters, or 40 hex characters"
        )),
    }
}

/// Whether this is the raw form of a three-letter code: the letters, with zeros around them.
fn is_raw_letters(code: &str) -> bool {
    let zeros = |s: &str| s.bytes().all(|b| b == b'0');
    zeros(&code[..24]) && zeros(&code[30..])
}

/// Parses a decimal, with or without an exponent.
pub fn parse_decimal(s: &str) -> Option<BigDecimal> {
    let d = BigDecimal::from_str(s).ok()?;
    (d.fractional_digit_count().abs() <= MAX_SCALE).then_some(d)
}

/// Prints a decimal with no exponent and no trailing zeros.
pub fn plain(d: &BigDecimal) -> String {
    d.normalized().to_plain_string()
}

/// Whether `s` is a classic address with a valid checksum.
pub fn is_address(s: &str) -> bool {
    AccountId::from_base58(s).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const RLUSD: &str = "524C555344000000000000000000000000000000";
    const ISSUER: &str = "rMxCKbEDwqr76QuheSUMdEGf4B9xJ8m5De";

    #[test]
    fn currency_codes_normalize_to_ledger_form() {
        assert_eq!(normalize_currency("RLUSD").unwrap(), RLUSD);
        assert_eq!(normalize_currency(&RLUSD.to_lowercase()).unwrap(), RLUSD);
        assert_eq!(normalize_currency("USD").unwrap(), "USD");
        // The raw form of a three-letter code, which the ledger always shows as letters.
        let raw = "0000000000000000000000005553440000000000";
        assert_eq!(normalize_currency(raw).unwrap(), "USD");
        for bad in ["", "AB", "XRP", "THIS-CODE-IS-TOO-LONG", "EU€", "US D€"] {
            assert!(normalize_currency(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn token_arithmetic_is_exact() {
        let d =
            parse_decimal("93.59688712158547").unwrap() - parse_decimal("0.0500000000007").unwrap();
        assert_eq!(plain(&d), "93.54688712158477");
    }

    #[test]
    fn never_prints_an_exponent() {
        assert_eq!(
            plain(&parse_decimal("1000000000000000e-3").unwrap()),
            "1000000000000"
        );
        let max = plain(&parse_decimal("9999999999999999e80").unwrap());
        assert_eq!(max.len(), 96);
        assert!(!max.to_lowercase().contains('e'));
        let min = plain(&parse_decimal("1000000000000000e-96").unwrap());
        assert!(min.starts_with("0.000") && min.ends_with('1'), "{min}");
        assert_eq!(plain(&parse_decimal("0.00").unwrap()), "0");
        assert_eq!(plain(&parse_decimal("-1.50").unwrap()), "-1.5");
    }

    #[test]
    fn absurd_exponents_are_rejected() {
        // Would otherwise expand to gigabytes of zeros when printed.
        assert!(parse_decimal("1e999999999").is_none());
        assert!(parse_decimal("1e-999999999").is_none());
        assert!(parse_decimal("ten").is_none());
    }

    #[test]
    fn json_shapes() {
        assert_eq!(
            Amount::from_xrpl(&json!("800010")).unwrap().to_json(),
            json!({"currency":"XRP","drops":"800010"})
        );
        let mpt = json!({"mpt_issuance_id":"0627B6859931344A3871ED63805BBF07DECBF03F9C2698BD","value":"95177701"});
        assert_eq!(Amount::from_xrpl(&mpt).unwrap().to_json(), mpt);
        let token = json!({"currency":RLUSD,"issuer":ISSUER,"value":"1.5"});
        assert_eq!(Amount::from_xrpl(&token).unwrap().to_json(), token);
        assert!(Amount::from_xrpl(&json!(5)).is_none());
    }

    #[test]
    fn user_assets_parse_strictly() {
        assert_eq!(parse_asset(&json!("XRP")).unwrap(), Asset::Xrp);
        assert_eq!(parse_asset(&json!({"currency":"XRP"})).unwrap(), Asset::Xrp);
        assert_eq!(
            parse_asset(&json!({"currency":"RLUSD","issuer":ISSUER})).unwrap(),
            Asset::Token {
                currency: RLUSD.into(),
                issuer: ISSUER.into()
            }
        );
        assert_eq!(
            parse_asset(
                &json!({"mpt_issuance_id":"0627b6859931344a3871ed63805bbf07decbf03f9c2698bd"})
            )
            .unwrap(),
            Asset::Mpt {
                id: "0627B6859931344A3871ED63805BBF07DECBF03F9C2698BD".into()
            }
        );
        for bad in [
            json!("USD"),
            json!({"currency":"USD"}),
            json!({"currency":"USD","issuer":"nope"}),
            json!({"currency":"XRP","issuer":ISSUER}),
            json!({"currency":"USD","issuer":ISSUER,"extra":1}),
            json!({"mpt_issuance_id":"AB"}),
        ] {
            assert!(parse_asset(&bad).is_err(), "{bad}");
        }
    }
}
