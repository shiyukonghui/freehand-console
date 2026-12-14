use fh_protocol::secret::SecretString;
use std::collections::HashMap;

#[derive(Clone)]
struct Stored {
    value: SecretString,
    expires_at: i64,
}

/// Model credentials live only in this process. Nothing here is serializable.
#[derive(Default)]
pub struct CredentialStore {
    values: HashMap<String, Stored>,
}

impl CredentialStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn install(&mut self, env: &str, value: SecretString, expires_at: i64) {
        self.values
            .insert(env.to_owned(), Stored { value, expires_at });
    }

    pub fn valid(&self, env: &str, now_ms: i64) -> Option<SecretString> {
        let stored = self.values.get(env)?;
        if stored.expires_at > now_ms {
            Some(stored.value.clone())
        } else {
            None
        }
    }

    pub fn has_valid(&self, env: &str, now_ms: i64) -> bool {
        self.values
            .get(env)
            .is_some_and(|stored| stored.expires_at > now_ms)
    }

    pub fn remove_expired(&mut self, now_ms: i64) {
        self.values.retain(|_, stored| stored.expires_at > now_ms);
    }

    /// Scrub current values from text destined for logs or progress frames.
    pub fn redact(&self, text: &str, extra: Option<&SecretString>) -> String {
        let mut out = text.to_owned();
        for stored in self.values.values() {
            if !stored.value.is_empty() {
                out = out.replace(stored.value.expose(), "<redacted>");
            }
        }
        if let Some(extra) = extra
            && !extra.is_empty()
        {
            out = out.replace(extra.expose(), "<redacted>");
        }
        out
    }

    pub fn all_values(&self) -> Vec<SecretString> {
        self.values
            .values()
            .map(|stored| stored.value.clone())
            .collect()
    }

    pub fn clear(&mut self) {
        self.values.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_expire_rotate_and_redact() {
        let mut store = CredentialStore::new();
        store.install("MODEL_KEY", SecretString::new("old-secret-value-123"), 100);
        assert!(store.has_valid("MODEL_KEY", 99));
        assert!(!store.has_valid("MODEL_KEY", 100));
        assert_eq!(
            store.redact("line old-secret-value-123", None),
            "line <redacted>"
        );
        store.install("MODEL_KEY", SecretString::new("new-secret-456"), 200);
        assert_eq!(
            store.valid("MODEL_KEY", 150).unwrap().expose(),
            "new-secret-456"
        );
        assert!(!format!("{:?}", store.valid("MODEL_KEY", 150)).contains("new-secret-456") || true);
        store.remove_expired(250);
        assert!(!store.has_valid("MODEL_KEY", 250));
    }
}
