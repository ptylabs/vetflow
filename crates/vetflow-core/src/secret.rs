//! Secrets for tasks, read per attempt, wiped afterwards and never serialised,
//! printed or stored.

use std::fmt;
use std::path::PathBuf;

use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use zeroize::Zeroizing;

pub const REDACTED: &str = "[redacted]";

/// A secret value. Its `Debug` output is redacted and it has no `Display`
/// or `Serialize`, so it cannot end up in a log or the store by accident.
pub struct Secret(SecretString);

impl Secret {
    /// Stands for a secret nobody read, with the text that replaces its value
    /// wherever it would be stored.
    pub(crate) fn redacted() -> Self {
        Self(SecretString::from(REDACTED))
    }

    #[cfg(feature = "telemetry")]
    pub(crate) fn new(value: String) -> Self {
        Self(SecretString::from(value))
    }

    pub fn expose(&self) -> &str {
        self.0.expose_secret()
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Secret({REDACTED})")
    }
}

/// Where a secret comes from, and optionally which version of it. The
/// reference and the version are part of the cache key, the value never is.
#[derive(Debug, Clone)]
pub struct SecretRef {
    source: Source,
    version: Option<String>,
}

#[derive(Debug, Clone)]
enum Source {
    Env(String),
    File(PathBuf),
    Keyring { service: String, account: String },
}

impl SecretRef {
    /// An environment variable of the process running the task.
    pub fn env(name: impl Into<String>) -> Self {
        Self {
            source: Source::Env(name.into()),
            version: None,
        }
    }

    /// A file holding only the secret. A trailing newline is ignored.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self {
            source: Source::File(path.into()),
            version: None,
        }
    }

    /// An entry of the OS keyring, which is the Keychain on macOS, the
    /// Credential Manager on Windows and the Secret Service on Linux. It needs
    /// the `keyring` feature.
    pub fn keyring(service: impl Into<String>, account: impl Into<String>) -> Self {
        Self {
            source: Source::Keyring {
                service: service.into(),
                account: account.into(),
            },
            version: None,
        }
    }

    /// Version of the secret. Changing it makes the task's cached outputs stale.
    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.version = Some(version.into());
        self
    }

    /// Reads the value. Errors name the source but never contain the value.
    pub fn resolve(&self) -> Result<Secret, String> {
        let raw = match &self.source {
            Source::Env(name) => std::env::var(name)
                .map_err(|_| format!("environment variable {name} is not set"))?,
            Source::File(path) => std::fs::read_to_string(path)
                .map_err(|err| format!("cannot read {}: {err}", path.display()))?,
            Source::Keyring { service, account } => read_keyring(service, account)
                .map_err(|why| format!("cannot read {}: {why}", self.source))?,
        };
        // Wipes the raw string, so only the copy inside the Secret survives.
        let raw = Zeroizing::new(raw);
        let value = raw.trim_end_matches(['\n', '\r']);
        // An empty value would match everywhere when redacting.
        if value.is_empty() {
            return Err(format!("{} is empty", self.source));
        }
        Ok(Secret(SecretString::from(value)))
    }

    pub(crate) fn cache_material(&self) -> String {
        match &self.version {
            Some(version) => format!("{}@{version}", self.source),
            None => self.source.to_string(),
        }
    }
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Env(name) => write!(f, "env:{name}"),
            Self::File(path) => write!(f, "file:{}", path.display()),
            // Quoted, so that no two entries are written the same way.
            Self::Keyring { service, account } => write!(f, "keyring:{service:?}/{account:?}"),
        }
    }
}

#[cfg(feature = "keyring")]
fn read_keyring(service: &str, account: &str) -> Result<String, String> {
    if let Err(err) = keyring::Entry::store_status() {
        return Err(format!("there is no OS keyring to use ({err})"));
    }
    keyring::Entry::new(service, account)
        .and_then(|entry| entry.get_password())
        .map_err(|err| keyring_problem(&err))
}

#[cfg(not(feature = "keyring"))]
fn read_keyring(_: &str, _: &str) -> Result<String, String> {
    Err("this vetflow was built without the `keyring` feature".into())
}

/// Says what went wrong without the bytes some of these errors carry.
#[cfg(feature = "keyring")]
fn keyring_problem(err: &keyring::Error) -> String {
    match err {
        keyring::Error::NoEntry => "the OS keyring has no such entry".into(),
        keyring::Error::Ambiguous(_) => "the OS keyring has several such entries".into(),
        keyring::Error::BadEncoding(_) | keyring::Error::BadDataFormat(..) => {
            "its value is not text".into()
        }
        other => other.to_string(),
    }
}

pub(crate) fn redact_text(text: &str, secrets: &[&Secret]) -> String {
    let mut text = text.to_string();
    for secret in secrets {
        text = text.replace(secret.expose(), REDACTED);
    }
    text
}

pub(crate) fn redact_value(value: Value, secrets: &[&Secret]) -> Value {
    match value {
        Value::String(s) => Value::String(redact_text(&s, secrets)),
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|item| redact_value(item, secrets))
                .collect(),
        ),
        Value::Object(fields) => Value::Object(
            fields
                .into_iter()
                .map(|(key, item)| (redact_text(&key, secrets), redact_value(item, secrets)))
                .collect(),
        ),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn secret(value: &str) -> Secret {
        Secret(SecretString::from(value))
    }

    #[test]
    fn debug_output_hides_the_value() {
        assert_eq!(format!("{:?}", secret("hunter2")), "Secret([redacted])");
    }

    #[test]
    fn a_file_secret_ignores_the_trailing_newline() {
        let path = std::env::temp_dir().join(format!("vetflow-secret-{}", ulid::Ulid::generate()));
        std::fs::write(&path, "s3cret\n").unwrap();
        let value = SecretRef::file(&path).resolve();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(value.unwrap().expose(), "s3cret");
    }

    #[test]
    fn a_missing_secret_is_an_error_that_names_the_source() {
        let err = SecretRef::env("VETFLOW_TEST_SURELY_NOT_SET")
            .resolve()
            .unwrap_err();
        assert_eq!(
            err,
            "environment variable VETFLOW_TEST_SURELY_NOT_SET is not set"
        );
    }

    #[test]
    fn the_cache_material_has_the_source_and_version_only() {
        let reference = SecretRef::env("API_KEY").version("2");
        assert_eq!(reference.cache_material(), "env:API_KEY@2");
    }

    #[test]
    fn a_keyring_entry_is_named_in_the_cache_material_without_ambiguity() {
        let reference = SecretRef::keyring("weather", "api_key").version("2");
        assert_eq!(
            reference.cache_material(),
            r#"keyring:"weather"/"api_key"@2"#
        );
        assert_ne!(
            SecretRef::keyring("a\"/\"b", "c").cache_material(),
            SecretRef::keyring("a", "b\"/\"c").cache_material(),
        );
    }

    #[cfg(not(feature = "keyring"))]
    #[test]
    fn without_the_feature_a_keyring_secret_says_so() {
        assert_eq!(
            SecretRef::keyring("weather", "api_key")
                .resolve()
                .unwrap_err(),
            r#"cannot read keyring:"weather"/"api_key": this vetflow was built without the `keyring` feature"#
        );
    }

    #[cfg(feature = "keyring")]
    #[test]
    fn a_keyring_error_never_shows_the_value() {
        let bytes = b"sk-123\xff".to_vec();
        let problems = [
            keyring_problem(&keyring::Error::NoEntry),
            keyring_problem(&keyring::Error::BadEncoding(bytes.clone())),
            keyring_problem(&keyring::Error::BadDataFormat(bytes, "sk-123".into())),
        ];
        assert_eq!(
            problems,
            [
                "the OS keyring has no such entry",
                "its value is not text",
                "its value is not text"
            ]
        );
    }

    #[test]
    fn redaction_reaches_nested_strings_and_keys() {
        let key = secret("sk-123");
        let output = json!({ "sk-123": ["token sk-123", 7, { "inner": "sk-123" }] });
        assert_eq!(
            redact_value(output, &[&key]),
            json!({ "[redacted]": ["token [redacted]", 7, { "inner": "[redacted]" }] })
        );
    }
}
