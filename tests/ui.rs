//! Misuse: every file in `tests/ui` must fail to compile with exactly the errors in its `.stderr` file.

use std::{fs, io, path::Path, process::Command};

/// Compiler that wrote the `.stderr` files, in any patch release. Messages differ between minor versions.
const PINNED: &str = "rustc 1.100.";

/// Environment variable that turns a skipped misuse suite into a failure (set it in CI).
const REQUIRE: &str = "PRAVEL_REQUIRE_UI";

/// The programs that must not compile, with the messages they must give.
const RECORDED: &str = "tests/ui";

/// A copy of `RECORDED` for this machine, which Git ignores.
const COPY: &str = "tests/ui-run";

/// Runs a program and returns its trimmed standard output, which is empty when it cannot run.
fn output(program: &str, args: &[&str]) -> String {
    let output = Command::new(program).args(args).output();
    let stdout = output.map(|o| o.stdout).unwrap_or_default();
    String::from_utf8_lossy(&stdout).trim().to_string()
}

/// Returns the folder in which Cargo keeps the repository of `pravel`. The compiler names its files with this path, so
/// the recorded messages have `$PRAVEL` in its place. Empty when Cargo does not say.
fn framework() -> String {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned());
    let metadata = output(&cargo, &["metadata", "--format-version", "1", "--offline"]);
    let end = "/crates/core/Cargo.toml\"";
    let before = metadata.split(end).next().unwrap_or_default();
    match before.rsplit_once('"') {
        Some((_, folder)) if metadata.contains(end) => folder.to_owned(),
        _ => String::new(),
    }
}

/// Copies the files of `from` to `to`, and replaces texts in the recorded messages. Fails when a file cannot be read or
/// written.
fn copy(from: &str, to: &str, only_messages: bool, texts: [(&str, &str); 2]) -> io::Result<()> {
    fs::create_dir_all(to)?;
    for entry in fs::read_dir(from)? {
        let path = entry?.path();
        let message = path.extension().is_some_and(|e| e == "stderr");
        let Some(name) = path.file_name().filter(|_| message || !only_messages) else {
            continue;
        };
        let mut text = fs::read_to_string(&path)?;
        if message {
            for (old, new) in texts {
                text = text.replace(old, new);
            }
        }
        fs::write(Path::new(to).join(name), text)?;
    }
    Ok(())
}

/// Compares the errors, or skips the comparison under another compiler.
///
/// With `PRAVEL_REQUIRE_UI` set, a skip fails instead. After a deliberate change of a message, run it with
/// `TRYBUILD=overwrite` and read the difference.
#[test]
fn misuse() {
    let required = std::env::var_os(REQUIRE).is_some();
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_owned());
    let version = output(&rustc, &["--version"]);
    if !version.starts_with(PINNED) {
        let message = format!("the misuse suite needs {PINNED}x, this is {version}");
        assert!(
            !required,
            "{REQUIRE} is set and the suite would be skipped: {message}"
        );
        println!("SKIPPED: {message} (set {REQUIRE} to make a skip an error)");
        return;
    }
    let framework = framework();
    assert!(!framework.is_empty(), "Cargo does not know pravel-core");
    fs::remove_dir_all(COPY).ok();
    let here = [
        ("$PRAVEL", framework.as_str()),
        ("tests/ui/", "tests/ui-run/"),
    ];
    copy(RECORDED, COPY, false, here).unwrap();
    if std::env::var("TRYBUILD").is_ok_and(|mode| mode == "overwrite") {
        // Written when the suite ends, which is when `cases` is dropped.
        let cases = trybuild::TestCases::new();
        cases.compile_fail("tests/ui-run/*.rs");
        drop(cases);
        let back = [
            (framework.as_str(), "$PRAVEL"),
            ("tests/ui-run/", "tests/ui/"),
        ];
        copy(COPY, RECORDED, true, back).unwrap();
        return;
    }
    trybuild::TestCases::new().compile_fail("tests/ui-run/*.rs");
}
