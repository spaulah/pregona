//! Pipe definitions (`pipes/*.yaml`).
//!
//! Parsing keeps string values exactly as written; `${ENV_VAR}` references are
//! resolved later by [`resolve_target`], so `check` can report every missing
//! variable by name and secrets never pass through the YAML parser.

use crate::platform::Platform;
use crate::template;
use crate::time::parse_duration;
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Default polling interval when `every` is omitted.
pub const DEFAULT_EVERY: Duration = Duration::from_secs(600);
/// Shortest polling interval accepted, to be polite to feed hosts.
pub const MIN_EVERY: Duration = Duration::from_secs(60);

/// A parsed pipe definition.
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "RawPipe")]
pub struct PipeConfig {
    pub name: String,
    pub source: SourceConfig,
    pub filters: Filters,
    pub review: bool,
    pub enabled: bool,
    pub targets: Vec<TargetConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceConfig {
    /// Feed URL. May contain `${ENV_VAR}` references.
    pub feed: String,
    #[serde(default = "default_every")]
    pub every: Every,
}

fn default_every() -> Every {
    Every(DEFAULT_EVERY)
}

/// A polling interval written as `5m`, `1h`, etc.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Every(pub Duration);

impl<'de> Deserialize<'de> for Every {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        let dur = parse_duration(&s).map_err(serde::de::Error::custom)?;
        if dur < MIN_EVERY {
            return Err(serde::de::Error::custom(format!(
                "`every: {s}` is too short; the minimum is 1m"
            )));
        }
        Ok(Every(dur))
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Filters {
    /// Only post items that have at least one of these categories.
    #[serde(default)]
    pub include_categories: Vec<String>,
    /// Never post items that have any of these categories.
    #[serde(default)]
    pub exclude_categories: Vec<String>,
}

impl Filters {
    /// Returns `Some(reason)` if the item must not be posted.
    pub fn reject_reason(&self, categories: &[String]) -> Option<String> {
        let has = |wanted: &str| categories.iter().any(|c| c.eq_ignore_ascii_case(wanted));
        if let Some(c) = self.exclude_categories.iter().find(|c| has(c)) {
            return Some(format!("filtered: category `{c}` is excluded"));
        }
        if !self.include_categories.is_empty() && !self.include_categories.iter().any(|c| has(c)) {
            return Some("filtered: no included category".into());
        }
        None
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPipe {
    name: String,
    source: SourceConfig,
    #[serde(default)]
    filters: Filters,
    #[serde(default)]
    review: bool,
    #[serde(default = "yes")]
    enabled: bool,
    targets: Vec<TargetConfig>,
}

fn yes() -> bool {
    true
}

impl TryFrom<RawPipe> for PipeConfig {
    type Error = String;

    fn try_from(raw: RawPipe) -> Result<Self, Self::Error> {
        validate_name(&raw.name, "pipe name")?;
        if raw.targets.is_empty() {
            return Err("a pipe needs at least one target under `targets:`".into());
        }
        let mut seen = HashMap::new();
        for (i, t) in raw.targets.iter().enumerate() {
            if let Some(prev) = seen.insert(t.name.clone(), i) {
                return Err(format!(
                    "targets[{prev}] and targets[{i}] are both named `{}`; give one of them a different `name:`",
                    t.name
                ));
            }
        }
        if !raw.source.feed.contains("${") {
            check_url(&raw.source.feed, "source.feed")?;
        }
        Ok(PipeConfig {
            name: raw.name,
            source: raw.source,
            filters: raw.filters,
            review: raw.review,
            enabled: raw.enabled,
            targets: raw.targets,
        })
    }
}

/// One destination of a pipe.
#[derive(Clone, Deserialize)]
#[serde(try_from = "RawTarget")]
pub struct TargetConfig {
    /// Unique within the pipe. Defaults to the platform name.
    pub name: String,
    pub platform: Platform,
    pub template: String,
    /// Bluesky: attach a link card. Telegram and Discord: show the link preview.
    pub card: bool,
    /// Name of a credential stored with `pregona auth add`.
    pub auth: Option<String>,
    /// Override the platform API base URL (self-hosted servers, tests).
    pub api_base: Option<String>,
    pub x_monthly_cap_usd: Option<f64>,
    /// Platform-specific string fields, exactly as written (may contain `${VAR}`).
    pub fields: BTreeMap<String, String>,
}

impl fmt::Debug for TargetConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Field values may be literal secrets; print only the keys.
        f.debug_struct("TargetConfig")
            .field("name", &self.name)
            .field("platform", &self.platform)
            .field("template", &self.template)
            .field("card", &self.card)
            .field("auth", &self.auth)
            .field("fields", &self.fields.keys().collect::<Vec<_>>())
            .finish()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTarget {
    to: Platform,
    name: Option<String>,
    template: Option<String>,
    card: Option<bool>,
    auth: Option<String>,
    api_base: Option<String>,
    x_monthly_cap_usd: Option<f64>,
    // bluesky
    handle: Option<String>,
    password: Option<String>,
    service: Option<String>,
    // mastodon
    instance: Option<String>,
    token: Option<String>,
    visibility: Option<String>,
    // telegram
    bot_token: Option<String>,
    chat: Option<StringOrInt>,
    // discord
    webhook: Option<String>,
    username: Option<String>,
    // threads and x
    user_id: Option<StringOrInt>,
    access_token: Option<String>,
    // x
    consumer_key: Option<String>,
    consumer_secret: Option<String>,
    access_secret: Option<String>,
}

/// Telegram chat ids and Threads user ids are often written as bare numbers.
#[derive(Deserialize)]
#[serde(untagged)]
enum StringOrInt {
    S(String),
    I(i64),
}

impl StringOrInt {
    fn into_string(self) -> String {
        match self {
            StringOrInt::S(s) => s,
            StringOrInt::I(i) => i.to_string(),
        }
    }
}

impl TryFrom<RawTarget> for TargetConfig {
    type Error = String;

    fn try_from(raw: RawTarget) -> Result<Self, Self::Error> {
        let platform = raw.to;
        let given: Vec<(&'static str, Option<String>)> = vec![
            ("handle", raw.handle),
            ("password", raw.password),
            ("service", raw.service),
            ("instance", raw.instance),
            ("token", raw.token),
            ("visibility", raw.visibility),
            ("bot_token", raw.bot_token),
            ("chat", raw.chat.map(StringOrInt::into_string)),
            ("webhook", raw.webhook),
            ("username", raw.username),
            ("user_id", raw.user_id.map(StringOrInt::into_string)),
            ("access_token", raw.access_token),
            ("consumer_key", raw.consumer_key),
            ("consumer_secret", raw.consumer_secret),
            ("access_secret", raw.access_secret),
        ];
        let allowed: Vec<&str> = platform
            .required_fields()
            .iter()
            .chain(platform.optional_fields())
            .copied()
            .collect();
        let mut fields = BTreeMap::new();
        for (key, value) in given {
            let Some(value) = value else { continue };
            if !allowed.contains(&key) {
                return Err(format!(
                    "`{key}` is not a field of a {platform} target (allowed: {})",
                    allowed.join(", ")
                ));
            }
            fields.insert(key.to_string(), value);
        }

        let from_auth = platform.credential_fields();
        let missing: Vec<&str> = platform
            .required_fields()
            .iter()
            .filter(|f| !fields.contains_key(**f))
            .filter(|f| raw.auth.is_none() || !from_auth.contains(f))
            .copied()
            .collect();
        if !missing.is_empty() {
            let hint = if raw.auth.is_none() && missing.iter().all(|f| from_auth.contains(f)) {
                " (or store them with `pregona auth add` and set `auth: <name>`)"
            } else {
                ""
            };
            return Err(format!(
                "{platform} target is missing {}{hint}",
                missing
                    .iter()
                    .map(|f| format!("`{f}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }

        if raw.x_monthly_cap_usd.is_some() && platform != Platform::X {
            return Err("`x_monthly_cap_usd` is only valid for `to: x` targets".into());
        }
        if platform == Platform::X {
            match raw.x_monthly_cap_usd {
                None => {
                    return Err(
                        "x target needs `x_monthly_cap_usd` (posting to X costs $0.015 per post, $0.20 with a link)"
                            .into(),
                    );
                }
                Some(cap) if !(cap >= 0.0 && cap.is_finite()) => {
                    return Err("`x_monthly_cap_usd` must be a number of dollars, 0 or more".into());
                }
                Some(_) => {}
            }
        }
        if let Some(v) = fields.get("visibility")
            && !["public", "unlisted", "private", "direct"].contains(&v.as_str())
        {
            return Err(format!(
                "`visibility: {v}` must be one of public, unlisted, private, direct"
            ));
        }

        let name = raw.name.unwrap_or_else(|| platform.as_str().to_string());
        validate_name(&name, "target name")?;
        if let Some(a) = &raw.auth {
            validate_name(a, "auth name")?;
        }
        if let Some(base) = &raw.api_base
            && !base.contains("${")
        {
            check_url(base, "api_base")?;
        }
        for key in ["instance", "webhook", "service"] {
            if let Some(v) = fields.get(key)
                && !v.contains("${")
            {
                check_url(v, key)?;
            }
        }

        let template = raw
            .template
            .unwrap_or_else(|| platform.default_template().to_string());
        template::validate(&template).map_err(|e| format!("template: {e}"))?;

        Ok(TargetConfig {
            name,
            platform,
            template,
            card: raw.card.unwrap_or(true),
            auth: raw.auth,
            api_base: raw.api_base,
            x_monthly_cap_usd: raw.x_monthly_cap_usd,
            fields,
        })
    }
}

fn validate_name(name: &str, what: &str) -> Result<(), String> {
    let ok = !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.');
    if ok {
        Ok(())
    } else {
        Err(format!(
            "{what} `{name}` must be 1 to 64 characters of letters, digits, `-`, `_` or `.`"
        ))
    }
}

fn check_url(value: &str, field: &str) -> Result<(), String> {
    match url::Url::parse(value) {
        Ok(u) if matches!(u.scheme(), "http" | "https" | "file") => Ok(()),
        Ok(u) => Err(format!(
            "`{field}` must be an http or https URL, not `{}:`",
            u.scheme()
        )),
        Err(e) => Err(format!("`{field}` is not a valid URL: {e}")),
    }
}

/// A config problem, with a location when one is known.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ConfigError {
    pub file: PathBuf,
    pub line: Option<usize>,
    pub column: Option<usize>,
    pub message: String,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.file.display())?;
        if let Some(line) = self.line {
            write!(f, ":{line}")?;
            if let Some(col) = self.column {
                write!(f, ":{col}")?;
            }
        }
        write!(f, ": {}", self.message)
    }
}

/// A pipe and the file it came from.
#[derive(Debug, Clone)]
pub struct PipeFile {
    pub path: PathBuf,
    pub pipe: PipeConfig,
}

/// Parse one pipe from YAML text.
pub fn parse_pipe(path: &Path, text: &str) -> Result<PipeConfig, ConfigError> {
    serde_yaml_ng::from_str::<PipeConfig>(text).map_err(|e| yaml_error(path, &e))
}

fn yaml_error(path: &Path, e: &serde_yaml_ng::Error) -> ConfigError {
    let loc = e.location();
    let mut message = e.to_string();
    // The library appends " at line N column M"; we print the location ourselves.
    if loc.is_some()
        && let Some(idx) = message.rfind(" at line ")
    {
        message.truncate(idx);
    }
    ConfigError {
        file: path.to_path_buf(),
        line: loc.as_ref().map(|l| l.line()),
        column: loc.as_ref().map(|l| l.column()),
        message,
    }
}

/// Load every `*.yaml` / `*.yml` file in `dir`, sorted by file name.
///
/// Returns the pipes that parsed and every error found; callers decide whether
/// a partial config is usable.
pub fn load_dir(dir: &Path) -> (Vec<PipeFile>, Vec<ConfigError>) {
    let mut pipes = Vec::new();
    let mut errors = Vec::new();
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) => {
            errors.push(ConfigError {
                file: dir.to_path_buf(),
                line: None,
                column: None,
                message: format!(
                    "cannot read pipes directory: {e} (run `pregona init` to create it)"
                ),
            });
            return (pipes, errors);
        }
    };
    let mut paths: Vec<PathBuf> = entries
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.is_file()
                && matches!(
                    p.extension().and_then(|e| e.to_str()),
                    Some("yaml") | Some("yml")
                )
        })
        .collect();
    paths.sort();

    let mut names: HashMap<String, PathBuf> = HashMap::new();
    for path in paths {
        let text = match std::fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) => {
                errors.push(ConfigError {
                    file: path.clone(),
                    line: None,
                    column: None,
                    message: format!("cannot read file: {e}"),
                });
                continue;
            }
        };
        match parse_pipe(&path, &text) {
            Ok(pipe) => {
                if let Some(other) = names.insert(pipe.name.clone(), path.clone()) {
                    errors.push(ConfigError {
                        file: path.clone(),
                        line: None,
                        column: None,
                        message: format!(
                            "pipe name `{}` is also used in {}",
                            pipe.name,
                            other.display()
                        ),
                    });
                    continue;
                }
                pipes.push(PipeFile { path, pipe });
            }
            Err(e) => errors.push(e),
        }
    }
    (pipes, errors)
}

// ---------------------------------------------------------------------------
// Environment interpolation and resolution
// ---------------------------------------------------------------------------

/// Replace `${NAME}` with values from `lookup`. `$${` produces a literal `${`.
/// Unset and empty variables are reported as missing.
pub fn interpolate(
    input: &str,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<String, Vec<String>> {
    let mut out = String::with_capacity(input.len());
    let mut missing = Vec::new();
    let mut rest = input;
    while let Some(idx) = rest.find('$') {
        out.push_str(&rest[..idx]);
        let after = &rest[idx..];
        if let Some(stripped) = after.strip_prefix("$${") {
            out.push_str("${");
            rest = stripped;
            continue;
        }
        if let Some(body) = after.strip_prefix("${")
            && let Some(end) = body.find('}')
        {
            let name = &body[..end];
            if is_env_name(name) {
                match lookup(name) {
                    Some(v) if !v.is_empty() => out.push_str(&v),
                    _ => {
                        if !missing.iter().any(|m| m == name) {
                            missing.push(name.to_string());
                        }
                    }
                }
                rest = &body[end + 1..];
                continue;
            }
        }
        out.push('$');
        rest = &after[1..];
    }
    out.push_str(rest);
    if missing.is_empty() {
        Ok(out)
    } else {
        Err(missing)
    }
}

fn is_env_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Look variables up in the process environment.
pub fn process_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// Credentials stored with `pregona auth add`, decrypted, keyed by name.
pub type CredentialSet = HashMap<String, StoredCredential>;

#[derive(Clone)]
pub struct StoredCredential {
    pub platform: Platform,
    pub fields: BTreeMap<String, String>,
}

impl fmt::Debug for StoredCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoredCredential")
            .field("platform", &self.platform)
            .field("fields", &self.fields.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// A target with every value resolved and ready for an adapter.
#[derive(Clone)]
pub struct ResolvedTarget {
    pub pipe: String,
    pub name: String,
    pub platform: Platform,
    pub template: String,
    pub card: bool,
    pub api_base: Option<String>,
    pub x_monthly_cap_usd: Option<f64>,
    fields: BTreeMap<String, String>,
}

impl fmt::Debug for ResolvedTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedTarget")
            .field("pipe", &self.pipe)
            .field("name", &self.name)
            .field("platform", &self.platform)
            .field("account", &self.account())
            .finish_non_exhaustive()
    }
}

impl ResolvedTarget {
    /// Build directly from field values (used by `auth test` and tests).
    pub fn new(
        pipe: impl Into<String>,
        name: impl Into<String>,
        platform: Platform,
        fields: BTreeMap<String, String>,
    ) -> Self {
        ResolvedTarget {
            pipe: pipe.into(),
            name: name.into(),
            platform,
            template: platform.default_template().to_string(),
            card: true,
            api_base: None,
            x_monthly_cap_usd: None,
            fields,
        }
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.fields.get(key).map(String::as_str)
    }

    pub fn require(&self, key: &str) -> crate::Result<&str> {
        self.get(key).ok_or_else(|| {
            crate::CoreError::Config(format!(
                "{} target `{}` has no `{key}`",
                self.platform, self.name
            ))
        })
    }

    /// A non-secret label for the account this target posts as. Used for
    /// display and to share budgets between pipes posting to the same account.
    pub fn account(&self) -> String {
        let pick = |k: &str| self.get(k).unwrap_or_default().to_string();
        match self.platform {
            Platform::Bluesky => pick("handle"),
            Platform::Mastodon => {
                let instance = pick("instance");
                url::Url::parse(&instance)
                    .ok()
                    .and_then(|u| u.host_str().map(str::to_string))
                    .unwrap_or(instance)
            }
            Platform::Threads => pick("user_id"),
            Platform::Telegram => pick("chat"),
            Platform::Discord => {
                // The webhook URL is secret; its numeric id is not.
                let hook = self.get("webhook").unwrap_or_default();
                url::Url::parse(hook)
                    .ok()
                    .and_then(|u| {
                        let segs: Vec<&str> = u.path_segments()?.collect();
                        let i = segs.iter().position(|s| *s == "webhooks")?;
                        segs.get(i + 1).map(|id| format!("webhook {id}"))
                    })
                    .unwrap_or_else(|| "webhook".into())
            }
            // The X account is identified by its access token, which is secret.
            Platform::X => String::new(),
        }
    }
}

/// Why a target could not be resolved.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolveError {
    pub missing_env: Vec<String>,
    pub problems: Vec<String>,
}

impl fmt::Display for ResolveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut parts = Vec::new();
        if !self.missing_env.is_empty() {
            parts.push(format!(
                "missing environment variable{} {}",
                if self.missing_env.len() == 1 { "" } else { "s" },
                self.missing_env.join(", ")
            ));
        }
        parts.extend(self.problems.iter().cloned());
        f.write_str(&parts.join("; "))
    }
}

/// Resolve `${VAR}` references and merge stored credentials into a target.
pub fn resolve_target(
    pipe: &PipeConfig,
    target: &TargetConfig,
    env: &dyn Fn(&str) -> Option<String>,
    credentials: &CredentialSet,
) -> Result<ResolvedTarget, ResolveError> {
    let mut err = ResolveError::default();
    let mut fields = BTreeMap::new();

    if let Some(auth) = &target.auth {
        match credentials.get(auth) {
            Some(cred) if cred.platform == target.platform => {
                for (k, v) in &cred.fields {
                    fields.insert(k.clone(), v.clone());
                }
            }
            Some(cred) => err.problems.push(format!(
                "stored credential `{auth}` is for {}, not {}",
                cred.platform, target.platform
            )),
            None => err.problems.push(format!(
                "no stored credential named `{auth}` (add it with `pregona auth add {}` or check PREGONA_KEY)",
                target.platform
            )),
        }
    }

    let push_missing = |names: Vec<String>, err: &mut ResolveError| {
        for n in names {
            if !err.missing_env.contains(&n) {
                err.missing_env.push(n);
            }
        }
    };

    for (k, v) in &target.fields {
        match interpolate(v, env) {
            Ok(val) => {
                fields.insert(k.clone(), val);
            }
            Err(names) => push_missing(names, &mut err),
        }
    }
    let api_base = match &target.api_base {
        Some(b) => match interpolate(b, env) {
            Ok(v) => Some(v),
            Err(names) => {
                push_missing(names, &mut err);
                None
            }
        },
        None => None,
    };

    if err.missing_env.is_empty() && err.problems.is_empty() {
        for f in target.platform.required_fields() {
            if !fields.contains_key(*f) {
                err.problems.push(format!("`{f}` is not set"));
            }
        }
    }

    if !err.missing_env.is_empty() || !err.problems.is_empty() {
        err.missing_env.sort();
        return Err(err);
    }
    Ok(ResolvedTarget {
        pipe: pipe.name.clone(),
        name: target.name.clone(),
        platform: target.platform,
        template: target.template.clone(),
        card: target.card,
        api_base,
        x_monthly_cap_usd: target.x_monthly_cap_usd,
        fields,
    })
}

/// Resolve the feed URL of a pipe.
pub fn resolve_feed_url(
    pipe: &PipeConfig,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<String, ResolveError> {
    interpolate(&pipe.source.feed, env).map_err(|missing_env| ResolveError {
        missing_env,
        problems: vec![],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(name: &str) -> Option<String> {
        match name {
            "TOKEN" => Some("abc".into()),
            "EMPTY" => Some(String::new()),
            _ => None,
        }
    }

    #[test]
    fn interpolates() {
        assert_eq!(interpolate("x ${TOKEN} y", &env).unwrap(), "x abc y");
        assert_eq!(interpolate("$${TOKEN}", &env).unwrap(), "${TOKEN}");
        assert_eq!(interpolate("cost $5", &env).unwrap(), "cost $5");
        assert_eq!(
            interpolate("${A} ${EMPTY} ${A}", &env).unwrap_err(),
            vec!["A".to_string(), "EMPTY".to_string()]
        );
    }

    const GOOD: &str = r#"name: ledger-news
source: { feed: https://tidewaterledger.example/feed.xml, every: 5m }
filters: { exclude_categories: [sponsored] }
review: false
targets:
  - to: bluesky
    handle: tidewaterledger.example
    password: ${BSKY_APP_PASSWORD}
    template: "{{ title }} {{ link }}"
    card: true
  - to: telegram
    bot_token: ${TG_BOT_TOKEN}
    chat: "@tidewater_ledger"
  - to: x
    consumer_key: ${X_KEY}
    consumer_secret: ${X_SECRET}
    access_token: ${X_TOKEN}
    access_secret: ${X_TOKEN_SECRET}
    x_monthly_cap_usd: 25
"#;

    #[test]
    fn parses_example() {
        let p = parse_pipe(Path::new("p.yaml"), GOOD).unwrap();
        assert_eq!(p.name, "ledger-news");
        assert_eq!(p.source.every.0.as_secs(), 300);
        assert_eq!(p.targets.len(), 3);
        assert_eq!(p.targets[1].name, "telegram");
        assert_eq!(p.targets[2].x_monthly_cap_usd, Some(25.0));
    }

    #[test]
    fn unknown_field_has_location() {
        let text = GOOD.replace("    card: true", "    crad: true");
        let e = parse_pipe(Path::new("p.yaml"), &text).unwrap_err();
        assert_eq!(e.line, Some(10));
        assert_eq!(e.column, Some(5));
        assert!(e.message.contains("unknown field `crad`"), "{}", e.message);
    }

    #[test]
    fn wrong_platform_field_has_location() {
        let text = GOOD.replace("    chat: \"@tidewater_ledger\"", "    handle: nope");
        let e = parse_pipe(Path::new("p.yaml"), &text).unwrap_err();
        assert!(e.line.is_some());
        assert!(
            e.message
                .contains("`handle` is not a field of a telegram target"),
            "{}",
            e.message
        );
        assert!(e.message.contains("missing") || e.message.contains("handle"));
    }

    #[test]
    fn x_needs_cap() {
        let text = GOOD.replace("    x_monthly_cap_usd: 25\n", "");
        let e = parse_pipe(Path::new("p.yaml"), &text).unwrap_err();
        assert!(e.message.contains("x_monthly_cap_usd"), "{}", e.message);
    }

    #[test]
    fn bad_duration() {
        let text = GOOD.replace("every: 5m", "every: 5 minutes");
        let e = parse_pipe(Path::new("p.yaml"), &text).unwrap_err();
        assert_eq!(e.line, Some(2));
        assert!(e.message.contains("invalid duration"), "{}", e.message);
    }

    #[test]
    fn resolve_reports_missing_env() {
        let p = parse_pipe(Path::new("p.yaml"), GOOD).unwrap();
        let e = resolve_target(&p, &p.targets[2], &env, &CredentialSet::new()).unwrap_err();
        assert_eq!(
            e.missing_env,
            vec!["X_KEY", "X_SECRET", "X_TOKEN", "X_TOKEN_SECRET"]
        );
    }

    #[test]
    fn filters() {
        let f = Filters {
            include_categories: vec![],
            exclude_categories: vec!["Sponsored".into()],
        };
        assert!(f.reject_reason(&["sponsored".into()]).is_some());
        assert!(f.reject_reason(&["news".into()]).is_none());
    }

    #[test]
    fn debug_hides_values() {
        let p = parse_pipe(
            Path::new("p.yaml"),
            &GOOD.replace("${BSKY_APP_PASSWORD}", "hunter2"),
        )
        .unwrap();
        let dbg = format!("{:?}", p);
        assert!(!dbg.contains("hunter2"));
    }
}
