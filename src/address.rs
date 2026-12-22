//! What may be shown of a Redis URL (SEC-1 to SEC-3): the scheme, the host and the port, never a user or a password.

/// The longest text from a peer that is shown (SEC-3).
pub(crate) const SHOWN_LIMIT: usize = 256;

/// The longest error text that is stored or logged (QU-13).
pub(crate) const ERROR_LIMIT: usize = 1024;

/// The parts of a URL that matter here, split by hand so that nothing of a bad URL is repeated in an error.
pub(crate) struct Address<'a> {
    /// `redis` or `rediss`, in lower case.
    pub(crate) scheme: String,
    /// The host, with the brackets of an IPv6 address.
    pub(crate) host: &'a str,
    /// The port, when the URL has one.
    pub(crate) port: Option<&'a str>,
    /// The user and the password as written, which are never shown.
    pub(crate) userinfo: Option<&'a str>,
}

impl<'a> Address<'a> {
    /// Splits `url`. Returns `None` when it does not look like `scheme://[user[:password]@]host[:port][/..]`.
    pub(crate) fn parse(url: &'a str) -> Option<Self> {
        let (scheme, rest) = url.split_once("://")?;
        if scheme.is_empty()
            || !scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '+')
        {
            return None;
        }
        // The last `@` ends the user information, also when a password holds a `/` that should have been escaped.
        let (userinfo, after) = match rest.rsplit_once('@') {
            Some((userinfo, after)) => (Some(userinfo), after),
            None => (None, rest),
        };
        let authority = after.split(['/', '?', '#']).next().unwrap_or_default();
        let (host, port) = split_host(authority)?;
        if host.is_empty() {
            return None;
        }
        Some(Self {
            scheme: scheme.to_ascii_lowercase(),
            host,
            port,
            userinfo,
        })
    }

    /// Returns the password as written, when there is one.
    pub(crate) fn password(&self) -> Option<&'a str> {
        let (_, password) = self.userinfo?.split_once(':')?;
        (!password.is_empty()).then_some(password)
    }

    /// Tells whether the host is this machine: `localhost`, `127.0.0.0/8` or `::1`.
    pub(crate) fn is_loopback(&self) -> bool {
        let host = self.host.trim_start_matches('[').trim_end_matches(']');
        host.eq_ignore_ascii_case("localhost")
            || host == "::1"
            || host
                .parse::<std::net::Ipv4Addr>()
                .is_ok_and(|address| address.is_loopback())
    }

    /// Returns `scheme://host:port`, the only form of an address that is shown.
    pub(crate) fn shown(&self) -> String {
        match self.port {
            Some(port) => format!("{}://{}:{port}", self.scheme, self.host),
            None => format!("{}://{}", self.scheme, self.host),
        }
    }
}

/// Splits `host[:port]`, where the host may be an IPv6 address in brackets. Returns `None` for characters that a
/// host never has.
fn split_host(authority: &str) -> Option<(&str, Option<&str>)> {
    let (host, port) = if authority.starts_with('[') {
        let end = authority.find(']')?;
        let (host, rest) = authority.split_at(end + 1);
        match rest.strip_prefix(':') {
            Some(port) => (host, Some(port)),
            None if rest.is_empty() => (host, None),
            None => return None,
        }
    } else {
        match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        }
    };
    let host_is_valid = host
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ':' | '[' | ']'));
    let port_is_valid = port.is_none_or(|port| port.chars().all(|c| c.is_ascii_digit()));
    (host_is_valid && port_is_valid).then_some((host, port))
}

/// Describes a URL for a log line or an error: `redis://host:6379`, or a fixed text when it cannot be read.
pub(crate) fn describe(url: &str) -> String {
    Address::parse(url).map_or_else(
        || "an address that cannot be read".to_owned(),
        |a| a.shown(),
    )
}

/// Removes everything secret from `text`: the whole URL and every piece of its user information, also decoded.
pub(crate) fn scrub(text: &str, url: &str) -> String {
    let mut secrets: Vec<String> = vec![url.to_owned()];
    if let Some(address) = Address::parse(url)
        && let Some(userinfo) = address.userinfo
    {
        for piece in userinfo.split(':') {
            secrets.push(piece.to_owned());
            secrets.push(percent_decode(piece));
        }
        secrets.push(userinfo.to_owned());
    }
    // Longest first, so that a secret that holds another one is removed whole.
    secrets.retain(|secret| !secret.is_empty());
    secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    let mut clean = text.to_owned();
    for secret in &secrets {
        clean = clean.replace(secret.as_str(), "***");
    }
    clean
}

/// Decodes `%XX` escapes; an invalid escape stays as it is.
fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while let Some(&byte) = bytes.get(index) {
        let hex = bytes
            .get(index + 1..index + 3)
            .and_then(|pair| std::str::from_utf8(pair).ok())
            .and_then(|pair| u8::from_str_radix(pair, 16).ok());
        match (byte, hex) {
            (b'%', Some(value)) => {
                out.push(value);
                index += 3;
            }
            _ => {
                out.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Cuts `text` to `limit` characters and escapes its control characters, so that a peer cannot forge a log line
/// (SEC-3).
pub(crate) fn shown(text: &str, limit: usize) -> String {
    let mut out = String::new();
    for (count, character) in text.chars().enumerate() {
        if count == limit {
            out.push_str("...");
            break;
        }
        if character.is_control() {
            out.extend(character.escape_default());
        } else {
            out.push(character);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A URL is shown as scheme, host and port, whatever it carries.
    #[test]
    fn describe_shows_scheme_host_and_port_only() {
        assert_eq!(
            describe("redis://user:s3cret@cache:6379/2?x=y"),
            "redis://cache:6379"
        );
        assert_eq!(describe("REDIS://:s3cret@[::1]:6380"), "redis://[::1]:6380");
        assert_eq!(describe("rediss://host"), "rediss://host");
    }

    /// A URL that cannot be read is not repeated, in whole or in part.
    #[test]
    fn describe_hides_a_url_it_cannot_read() {
        for url in [
            "s3cret",
            "redis://us er:s3cret@",
            "://s3cret@h",
            "redis://h:po rt",
        ] {
            let text = describe(url);
            assert!(!text.contains("s3cret"), "{text}");
        }
    }

    /// A password that holds a `/` is still not taken for a host.
    #[test]
    fn a_slash_in_a_password_does_not_leak() {
        let text = describe("redis://:s3/cret@host:1");
        assert_eq!(text, "redis://host:1");
    }

    /// The password is found, and loopback hosts are told apart.
    #[test]
    fn password_and_loopback() {
        let address = Address::parse("redis://u:pw@localhost").unwrap();
        assert_eq!(address.password(), Some("pw"));
        assert!(address.is_loopback());
        assert!(Address::parse("redis://127.0.0.5").unwrap().is_loopback());
        assert!(Address::parse("redis://[::1]:1").unwrap().is_loopback());
        assert!(!Address::parse("redis://cache").unwrap().is_loopback());
        assert_eq!(
            Address::parse("redis://user@cache").unwrap().password(),
            None
        );
    }

    /// An error text loses the URL, the user, and the password, also when it is percent-encoded.
    #[test]
    fn scrub_removes_every_secret() {
        let url = "redis://admin:s3cr%40t@cache:6379";
        let text = "failed for redis://admin:s3cr%40t@cache:6379: user admin password s3cr@t";
        let clean = scrub(text, url);
        for secret in ["admin", "s3cr", "6379@"] {
            assert!(!clean.contains(secret), "{clean}");
        }
    }

    /// Text from a peer is cut and its control characters are escaped.
    #[test]
    fn shown_cuts_and_escapes() {
        assert_eq!(shown("a\nb\u{1b}[0m", 100), "a\\nb\\u{1b}[0m");
        assert_eq!(shown("abcdef", 3), "abc...");
    }
}
