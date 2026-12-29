//! The binary refuses a config it cannot load before it binds.
#![cfg(feature = "cli")]

use std::process::{Command, Output};

fn sagitta(args: &[&str], config_env: Option<&str>) -> Output {
  let mut command = Command::new(env!("CARGO_BIN_EXE_sagitta"));
  command.args(args).env_remove("SAGITTA_CONFIG");
  if let Some(path) = config_env {
    command.env("SAGITTA_CONFIG", path);
  }
  command.output().expect("failed to run sagitta")
}

#[test]
fn missing_sagitta_config_file_exits_naming_the_path() {
  let dir = tempfile::tempdir().unwrap();
  let missing = dir.path().join("config.toml");
  let missing = missing.to_str().unwrap();

  let output = sagitta(&[], Some(missing));
  assert!(!output.status.success());
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(stderr.contains(missing), "{stderr}");
}

#[test]
fn invalid_config_exits_before_binding() {
  let dir = tempfile::tempdir().unwrap();
  for (content, expected) in [
    ("listen_addr = \"not-an-address\"\n", "listen_addr"),
    ("[server]\nmax_conections = 100\n", "max_conections"),
    ("[logging]\nformat = \"text\"\n", "format"),
    ("[logging]\nlevel = \"sagitta=loud\"\n", "logging.level"),
  ] {
    let path = dir.path().join("sagitta.toml");
    std::fs::write(&path, content).unwrap();
    let path = path.to_str().unwrap();

    let output = sagitta(&["--config", path], None);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(path), "{stderr}");
    assert!(stderr.contains(expected), "{stderr}");
  }
}
