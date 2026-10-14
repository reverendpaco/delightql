// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! Build identity for DelightQL binaries.
//!
//! Depended on ONLY by binary crates (`dql`, `dql-test-ball-runner`) — never
//! by a library crate. There is deliberately no build.rs: `option_env!` is
//! tracked by rustc's dep-info, so when `DQL_BUILD_IDENT` is unset (every
//! dev build) nothing ever rebuilds, and when a release/CI wrapper sets it
//! (`DQL_BUILD_IDENT="<change_id>+<commit_id>"`, computed from `jj log -r @`,
//! never from the lagging colocated git HEAD) only this crate and the
//! binaries recompile.
//!
//! Identity contract: dev builds report "dev" —
//! in monorepo mode, build-from-source IS the attribution. Supplied mode
//! (CI, releases, conformance consumers) must refuse binaries that report
//! "dev".

/// Crate version (workspace-wide).
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Burned identity, if any: `<change_id>+<commit_id>` from the release/CI
/// wrapper. `None` for dev builds.
pub const IDENT: Option<&str> = option_env!("DQL_BUILD_IDENT");

/// Burned adapter digests, if any: `profile=sha256hex;profile=sha256hex`,
/// set by the release build AFTER it builds an adapter and BEFORE it builds
/// the CLI for the same target — the CLI carries the expected hashes of its
/// own version+triple's adapters, so `dql target verify` checks against a
/// manifest that cannot drift from the binary. A release may carry digests
/// for some profiles and not others. `None` for dev builds, same contract as
/// IDENT: dev builds verify nothing and say so.
pub const FATBOY_DIGESTS: Option<&str> = option_env!("DQL_FATBOY_DIGESTS");

/// The release this build is a candidate for (`alpha.1`), burned by the
/// release build from release.toml. A name, never a version: it says which
/// publication the build was made for, not that the publication happened.
/// `None` for dev builds, whatever release.toml says in the checkout.
pub const RELEASE: Option<&str> = option_env!("DQL_RELEASE");

/// The components this build contains, each with its version and source
/// fingerprint, burned by the release build:
/// `name=version@sha256hex;name=version@sha256hex`. The fingerprint covers
/// the component's declared source inputs and external crates, computed
/// before compilation; it is not a hash of this binary, which only the
/// external release record holds. `None` for dev builds.
pub const COMPONENTS: Option<&str> = option_env!("DQL_COMPONENTS");

/// One burned component: `(name, version, source_sha256)`.
pub fn components() -> impl Iterator<Item = (&'static str, &'static str, &'static str)> {
    COMPONENTS.into_iter().flat_map(parse_components)
}

/// The burn's spelling, `name=version@sha256hex;...`, as components; a
/// malformed part is skipped, never guessed at.
pub fn parse_components(all: &str) -> impl Iterator<Item = (&str, &str, &str)> {
    all.split(';').filter_map(|part| {
        let (name, rest) = part.split_once('=')?;
        let (version, sha) = rest.split_once('@')?;
        Some((name, version, sha))
    })
}

/// A burned component's version by name, if this build carries it.
pub fn component_version(name: &str) -> Option<&'static str> {
    components().find_map(|(n, version, _)| (n == name).then_some(version))
}

/// The burned sha256 (lowercase hex) for one adapter profile, if this
/// binary carries digests and knows the profile.
pub fn fatboy_digest(profile: &str) -> Option<&'static str> {
    FATBOY_DIGESTS?.split(';').find_map(|pair| {
        let (p, hex) = pair.split_once('=')?;
        (p == profile).then_some(hex)
    })
}

/// The identity string: the burned value, or "dev".
pub fn identity() -> &'static str {
    IDENT.unwrap_or("dev")
}

#[cfg(test)]
mod tests {
    //! A build that carries no burn claims nothing: this crate's own test
    //! build has no DQL_RELEASE or DQL_COMPONENTS, so what a from-source
    //! build (a developer's, a public checkout's) reports is observed here.
    use super::*;

    #[test]
    fn an_unburned_build_claims_no_release_and_no_components() {
        assert_eq!(RELEASE, None);
        assert_eq!(components().count(), 0);
        assert_eq!(component_version("core"), None);
        assert!(human().contains("(dev, "), "{}", human());
        let json = json();
        assert!(json.contains("\"release\":null"), "{}", json);
        assert!(json.contains("\"components\":null"), "{}", json);
        assert!(json.contains("\"identity\":\"dev\""), "{}", json);
    }

    #[test]
    fn the_burn_format_is_name_version_at_fingerprint() {
        let parsed: Vec<_> = parse_components("cli_book=0.2.3@ab12;core=0.1.0@cd34;junk").collect();
        assert_eq!(parsed, vec![("cli_book", "0.2.3", "ab12"), ("core", "0.1.0", "cd34")]);
    }
}

pub fn profile() -> &'static str {
    if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    }
}

/// Human-oriented version line, e.g. `0.1.0 (dev, debug, linux/aarch64)`;
/// a release build names its release first: `0.1.0 (alpha.1 <ident>, ...)`.
pub fn human() -> String {
    let release = RELEASE.map(|r| format!("{} ", r)).unwrap_or_default();
    format!(
        "{} ({}{}, {}, {}/{})",
        VERSION,
        release,
        identity(),
        profile(),
        std::env::consts::OS,
        std::env::consts::ARCH
    )
}

/// `human()` as a `&'static str` — what clap's `version =` attribute
/// wants without enabling clap's `string` feature.
pub fn human_static() -> &'static str {
    static S: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    S.get_or_init(human)
}

/// Machine-readable identity. Hand-rolled JSON: the values are
/// compile-time constants and platform tokens (no quoting hazards), and
/// this crate stays dependency-free by design.
pub fn json() -> String {
    // fatboy_digests: the raw burned string ([a-z0-9=;] only — no
    // quoting hazard) or JSON null for dev builds.
    let digests = match FATBOY_DIGESTS {
        Some(d) => format!("\"{}\"", d),
        None => "null".to_string(),
    };
    // release and components: burned values ([A-Za-z0-9.=@;_-] only) or
    // null for dev builds.
    let release = match RELEASE {
        Some(r) => format!("\"{}\"", r),
        None => "null".to_string(),
    };
    let components = match COMPONENTS {
        Some(_) => format!(
            "{{{}}}",
            components()
                .map(|(name, version, sha)| format!(
                    "\"{}\":{{\"version\":\"{}\",\"source_sha256\":\"{}\"}}",
                    name, version, sha
                ))
                .collect::<Vec<_>>()
                .join(",")
        ),
        None => "null".to_string(),
    };
    format!(
        "{{\"version\":\"{}\",\"identity\":\"{}\",\"profile\":\"{}\",\"os\":\"{}\",\"arch\":\"{}\",\"fatboy_digests\":{},\"release\":{},\"components\":{}}}",
        VERSION,
        identity(),
        profile(),
        std::env::consts::OS,
        std::env::consts::ARCH,
        digests,
        release,
        components
    )
}
