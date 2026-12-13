//! Secrets for tasks. A task declares where each secret comes from, the
//! engine reads the value when an attempt starts, and the value is wiped from
//! memory when the attempt ends. It is never serialised, printed or stored,
//! and it is removed from task errors and outputs before they are recorded.

use std::fmt;
use std::path::PathBuf;

use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use zeroize::Zeroizing;

/// Text that replaces a secret value in errors and outputs.
pub const REDACTED: &str = "[redacted]";

/// A secret value. Its `Debug` output is redacted and it has no `Display`
/// or `Serialize`, so it cannot end up in a log or the store by accident.
pub struct Secret(SecretString);

impl Secret {
    /// The value itself, for handing it to the code that needs it.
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

    /// Marks which version of the secret this is. Changing it makes cached
    /// outputs of the task stale, so rotating a key and bumping the version
    /// runs the task again.
    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.version = Some(version.into());
        self
    }

    /// Reads the value. Errors name the source but never contain the value.
    pub(crate) fn resolve(&self) -> Result<Secret, String> {
        let raw = match &self.source {
            Source::Env(name) => std::env::var(name)
                .map_err(|_| format!("environment variable {name} is not set"))?,
            Source::File(path) => std::fs::read_to_string(path)
                .map_err(|err| format!("cannot read {}: {err}", path.display()))?,
        };
        // The raw string is wiped when it goes out of scope. Only the copy
        // inside the Secret survives.
        let raw = Zeroizing::new(raw);
        let value = raw.trim_end_matches(['\n', '\r']);
        // An empty value would also break redaction, which would match it
        // everywhere.
        if value.is_empty() {
            return Err(format!("{} is empty", self.source));
        }
        Ok(Secret(SecretString::from(value)))
    }

    /// What goes into the cache key: the source and the version.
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
        }
    }
}

/// Replaces every secret value found in `text`.
pub(crate) fn redact_text(text: &str, secrets: &[&Secret]) -> String {
    let mut text = text.to_string();
    for secret in secrets {
        text = text.replace(secret.expose(), REDACTED);
    }
    text
}

/// Replaces every secret value found in the strings and keys of `value`.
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
    fn redaction_reaches_nested_strings_and_keys() {
        let key = secret("sk-123");
        let output = json!({ "sk-123": ["token sk-123", 7, { "inner": "sk-123" }] });
        assert_eq!(
            redact_value(output, &[&key]),
            json!({ "[redacted]": ["token [redacted]", 7, { "inner": "[redacted]" }] })
        );
    }
}
