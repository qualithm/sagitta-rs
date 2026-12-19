//! What crates.io receives: the published crate carries its licence text and leaves out the
//! benches, which need the workspace to build.

use std::process::Command;

fn packaged_files() -> Vec<String> {
  let output = Command::new(env!("CARGO"))
    .args([
      "package",
      "--list",
      "--allow-dirty",
      "--offline",
      "-p",
      "sagitta",
    ])
    .current_dir(env!("CARGO_MANIFEST_DIR"))
    .output()
    .expect("cargo runs");
  assert!(
    output.status.success(),
    "cargo package --list failed: {}",
    String::from_utf8_lossy(&output.stderr)
  );
  String::from_utf8(output.stdout)
    .expect("file list is UTF-8")
    .lines()
    .map(str::to_owned)
    .collect()
}

#[test]
fn the_published_crate_carries_its_licence_and_no_benches() {
  let files = packaged_files();
  assert!(
    files.iter().any(|f| f == "LICENSE"),
    "LICENSE missing from {files:?}"
  );
  assert!(
    files.iter().any(|f| f == "README.md"),
    "README.md missing from {files:?}"
  );
  assert!(
    !files.iter().any(|f| f.starts_with("benches/")),
    "benches packaged: {files:?}"
  );
}
