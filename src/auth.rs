use crate::topic;
use serde::{Deserialize, Deserializer};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    io,
};
use subtle::ConstantTimeEq;

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Account {
    username: String,
    #[serde(rename = "password", deserialize_with = "password_digest")]
    digest: [u8; 32],
    #[serde(default = "all_topics")]
    publish: Vec<String>,
    #[serde(default = "all_topics")]
    subscribe: Vec<String>,
}

fn all_topics() -> Vec<String> {
    vec!["#".to_owned()]
}

fn password_digest<'de, D: Deserializer<'de>>(de: D) -> Result<[u8; 32], D::Error> {
    let password = String::deserialize(de)?;
    if password.is_empty() || password.len() > u16::MAX as usize {
        return Err(serde::de::Error::custom("invalid MQTT password length"));
    }
    Ok(Sha256::digest(password.as_bytes()).into())
}

impl Account {
    pub fn may_publish(&self, name: &str) -> bool {
        self.publish
            .iter()
            .any(|filter| topic::matches(filter, name))
    }

    pub fn can_receive(&self, name: &str) -> bool {
        self.subscribe
            .iter()
            .any(|filter| topic::matches(filter, name))
    }

    pub fn may_subscribe(&self, requested: &str) -> bool {
        let requested = topic::shared_filter(requested).unwrap_or(requested);
        self.subscribe
            .iter()
            .any(|filter| covers(filter, requested))
    }
}

pub type Accounts = HashMap<String, Account>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub enabled: bool,
    #[serde(default)]
    accounts: Vec<Account>,
}

impl Config {
    pub fn into_accounts(self) -> Accounts {
        self.accounts
            .into_iter()
            .map(|a| (a.username.clone(), a))
            .collect()
    }

    pub fn validate(&self) -> io::Result<()> {
        let accounts = &self.accounts;
        let mut names = HashSet::new();
        if (self.enabled && accounts.is_empty())
            || accounts.iter().any(|a| {
                a.username.is_empty()
                    || a.username.contains('\0')
                    || a.username.len() > u16::MAX as usize
                    || !names.insert(&a.username)
                    || !a
                        .publish
                        .iter()
                        .chain(&a.subscribe)
                        .all(|f| topic::valid_filter(f))
            })
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid account username or ACL",
            ));
        }
        Ok(())
    }
}

pub fn authenticate<'a>(accounts: &'a Accounts, user: &str, password: &str) -> Option<&'a Account> {
    let account = accounts.get(user)?;
    let digest = Sha256::digest(password.as_bytes());
    bool::from(account.digest.ct_eq(&digest)).then_some(account)
}

// Both filters are validated before this check. A grant must cover the entire request.
fn covers(grant: &str, requested: &str) -> bool {
    if requested.starts_with('$') && grant.starts_with(['+', '#']) {
        return false;
    }
    let mut request = requested.split('/');
    for level in grant.split('/') {
        if level == "#" {
            return true;
        }
        match request.next() {
            Some(r) if r == level || (level == "+" && r != "#") => (),
            _ => return false,
        }
    }
    request.next().is_none()
}

#[cfg(test)]
mod tests {
    use super::{covers, Account};

    #[test]
    fn configured_password_and_default_permissions() {
        let config: super::Config = toml::from_str(
            r#"
            enabled = true
            [[accounts]]
            username = "compass"
            password = "test 密码"
            [[accounts]]
            username = "ota"
            password = "test"
            publish = []
        "#,
        )
        .unwrap();
        config.validate().unwrap();
        let accounts = config.into_accounts();
        assert!(super::authenticate(&accounts, "compass", "wrong").is_none());
        let compass = super::authenticate(&accounts, "compass", "test 密码").unwrap();
        assert!(compass.may_publish("navigation/status"));
        assert!(compass.may_subscribe("#"));
        assert!(compass.can_receive("map/update"));
        assert!(!compass.may_subscribe("$SYS/#"));
        let ota = &accounts["ota"];
        assert!(!ota.may_publish("navigation/status"));
        assert!(ota.may_subscribe("#"));
    }

    #[test]
    fn shared_subscription_authorizes_its_inner_filter() {
        let account = Account {
            username: String::new(),
            digest: [0; 32],
            publish: vec![],
            subscribe: vec!["jobs/+".into()],
        };
        assert!(account.may_subscribe("$share/g/jobs/+"));
        assert!(!account.may_subscribe("$share/g/jobs/#"));
        assert!(!account.may_subscribe("$share/jobs/private"));
    }

    #[test]
    fn checks_filter_containment() {
        for (grant, request, allowed) in [
            ("car/#", "car", true),
            ("car/#", "car/+", true),
            ("car/+", "car/#", false),
            ("car/a", "car/+", false),
            ("+/x", "/x", true),
            ("+/x", "$SYS/x", false),
            ("#", "$SYS/#", false),
            ("$SYS/#", "$SYS/+", true),
            ("car", "car/#", false),
            ("car/+", "car/", true),
        ] {
            assert_eq!(covers(grant, request), allowed, "{grant} {request}");
        }
    }
}
