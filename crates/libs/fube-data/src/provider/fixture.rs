//! Qualification-only sample policies and callback observations, not recovery authority.
use super::ProviderSnapshot;
use crate::{Error, Result};
use serde::{Deserialize, Serialize};

pub const DATA_LOSS_POLICY_FILE: &str = "local-data-loss.json";
pub const DROP_REPLICATION_FROM_FILE: &str = "local-drop-replication-from";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DataLossPolicy {
    #[serde(deserialize_with = "boundary")]
    retain_through: i64,
}

impl DataLossPolicy {
    pub fn new(retain_through: i64) -> Result<Self> {
        Ok(Self {
            retain_through: checked_boundary(retain_through)?,
        })
    }

    pub fn retain_through(&self) -> i64 {
        self.retain_through
    }
}

fn checked_boundary(value: i64) -> Result<i64> {
    if value < 0 {
        return Err(Error::InvalidInput("qualification data-loss boundary"));
    }
    Ok(value)
}

fn boundary<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<i64, D::Error> {
    checked_boundary(i64::deserialize(deserializer)?).map_err(serde::de::Error::custom)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DataLossObservation {
    pub changed: bool,
    pub provider: ProviderSnapshot,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryProvider;
    use serde_json::json;

    #[test]
    fn policy_rejects_scalar_unknown_and_invalid_boundaries() {
        let policy = DataLossPolicy::new(5).unwrap();
        let value = serde_json::to_value(&policy).unwrap();
        assert_eq!(value, json!({"retain_through":5}));
        assert_eq!(
            serde_json::from_value::<DataLossPolicy>(value).unwrap(),
            policy
        );
        for invalid in [
            json!(5),
            json!({}),
            json!({"retain_through":-1}),
            json!({"retain_through":"5"}),
            json!({"retain_through":5,"approved":true}),
        ] {
            assert!(serde_json::from_value::<DataLossPolicy>(invalid).is_err());
        }
    }

    #[test]
    fn callback_observation_rejects_unknown_or_malformed_results() {
        let observation = DataLossObservation {
            changed: false,
            provider: MemoryProvider::new().snapshot(),
        };
        let value = serde_json::to_value(&observation).unwrap();
        assert_eq!(
            serde_json::from_value::<DataLossObservation>(value.clone()).unwrap(),
            observation
        );
        for (field, invalid) in [("changed", json!("false")), ("approved", json!(true))] {
            let mut malformed = value.clone();
            malformed[field] = invalid;
            assert!(serde_json::from_value::<DataLossObservation>(malformed).is_err());
        }
        let mut malformed = value;
        malformed["provider"]["last"] = json!("0");
        assert!(serde_json::from_value::<DataLossObservation>(malformed).is_err());
    }
}
