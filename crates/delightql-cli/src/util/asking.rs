// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Daniel Eklund
//! What a command shows and asks at the terminal before it writes to disk:
//! a directory as the user reads it, and the one rule for a yes.

use std::path::Path;

/// `dir` as the user reads it: under the home directory as `~/…`, and
/// always ending in `/`.
pub fn shown_dir(dir: &Path) -> String {
    let home = directories::BaseDirs::new().map(|b| b.home_dir().to_path_buf());
    shown_dir_under(dir, home.as_deref())
}

fn shown_dir_under(dir: &Path, home: Option<&Path>) -> String {
    let text = match home.and_then(|h| dir.strip_prefix(h).ok()) {
        Some(rest) if rest.as_os_str().is_empty() => "~".to_string(),
        Some(rest) => format!("~/{}", rest.display()),
        None => dir.display().to_string(),
    };
    if text.ends_with('/') {
        text
    } else {
        format!("{text}/")
    }
}

/// Whether a typed answer consents: only y or yes, in any case. Anything
/// else, an empty line included, is no.
pub fn consents(answer: &str) -> bool {
    matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_directory_under_home_is_shown_with_a_tilde_and_a_trailing_slash() {
        let home = Path::new("/home/someone");
        let shown = |dir: &str| shown_dir_under(Path::new(dir), Some(home));
        assert_eq!(shown("/home/someone/tmp"), "~/tmp/");
        assert_eq!(shown("/home/someone/a/b/"), "~/a/b/");
        assert_eq!(shown("/home/someone"), "~/");
        assert_eq!(shown("/srv/out"), "/srv/out/");
        assert_eq!(shown("/home/someoneelse"), "/home/someoneelse/");
        assert_eq!(shown("out"), "out/");
        assert_eq!(shown_dir_under(Path::new("/srv/out"), None), "/srv/out/");
    }

    #[test]
    fn only_y_or_yes_consents() {
        for yes in ["y\n", "Y\n", "yes\n", " YES \n", "y"] {
            assert!(consents(yes), "{yes:?}");
        }
        for no in ["n\n", "\n", "", "no\n", "yep\n", "sure\n"] {
            assert!(!consents(no), "{no:?}");
        }
    }
}
