#![cfg(windows)]

use leangz::TempFile;
use std::{fs, io::Write, os::windows::ffi::OsStrExt};

#[test]
fn persist_long_paths() -> std::io::Result<()> {
  let cwd = std::env::current_dir()?;
  let tmp = tempfile::tempdir_in(&cwd)?;
  let mut dir = tmp.path().join("Lean cache").join("ü");
  // Exercise an archive's "./" prefix, a long temporary name, then both names.
  for (n, target_len) in [(220, 258usize), (250, 252), (280, 282)] {
    while dir.as_os_str().encode_wide().count() < n {
      dir.push("Mathlib");
    }
    fs::create_dir_all(&dir)?;
    let len = dir.as_os_str().encode_wide().count();
    let name = "x".repeat(target_len.saturating_sub(len + 1).max(1));
    let path = dir.join(".").join(name);
    let mut file = TempFile::new(path.clone())?;
    file.write_all(b"first")?;
    assert_eq!(file.save()?, path);
    assert_eq!(fs::read(&path)?, b"first");
    let relative = path.strip_prefix(&cwd).unwrap();
    let mut file = TempFile::new(relative.to_owned())?;
    file.write_all(b"second")?;
    assert_eq!(file.stage().save()?, relative);
    // Aborting a staged extraction must leave the previous version intact.
    drop(TempFile::new(path.clone())?.stage());
    assert_eq!(fs::read(&path)?, b"second");
    assert_eq!(fs::read_dir(&dir)?.count(), 1);
  }
  tmp.close()
}
