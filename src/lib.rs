use std::{
  fs::File,
  io,
  path::{Path, PathBuf},
};
use tempfile::NamedTempFile;

pub mod lgz;
pub mod ltar;

pub struct TempFile {
  file: NamedTempFile,
  path: OutputPath,
}

// Keep the caller's path for rollback, even when persistence needs a verbatim path.
struct OutputPath {
  original: PathBuf,
  #[cfg(windows)]
  verbatim: Option<PathBuf>,
}

impl OutputPath {
  fn new(original: PathBuf) -> io::Result<Self> {
    // tempfile calls SetFileAttributesW and MoveFileExW directly. If either
    // name could reach MAX_PATH, use a verbatim path for both operations.
    #[cfg(windows)]
    let verbatim = {
      // Measure the path as passed to Win32. Normalising away an archive's
      // leading "./" can hide a path that reaches the limit during persist.
      let absolute;
      let full = if original.is_absolute() {
        &original
      } else {
        absolute = std::env::current_dir()?.join(&original);
        &absolute
      };
      let parent = full.parent().ok_or(io::ErrorKind::InvalidInput)?;
      // Allow for a separator and tempfile's .tmpXXXXXX name. The encoded
      // byte length is an upper bound on the number of UTF-16 code units.
      let temp_len = parent.as_os_str().len() + 1 + ".tmpXXXXXX".len();
      if full.as_os_str().len() >= 260 || temp_len >= 260 {
        let name = full.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        Some(parent.canonicalize()?.join(name))
      } else {
        None
      }
    };
    Ok(Self {
      original,
      #[cfg(windows)]
      verbatim,
    })
  }

  fn destination(&self) -> &Path {
    #[cfg(windows)]
    if let Some(path) = &self.verbatim {
      return path
    }
    &self.original
  }
}

impl std::ops::Deref for TempFile {
  type Target = File;
  fn deref(&self) -> &Self::Target { self.file.as_file() }
}
impl std::ops::DerefMut for TempFile {
  fn deref_mut(&mut self) -> &mut Self::Target { self.file.as_file_mut() }
}

impl TempFile {
  pub fn new(path: PathBuf) -> io::Result<Self> {
    let path = OutputPath::new(path)?;
    let dest = path.destination();
    let dir = dest.parent().unwrap_or(dest);
    Ok(TempFile { file: NamedTempFile::new_in(dir)?, path })
  }

  pub fn save(self) -> io::Result<PathBuf> {
    self.file.persist(self.path.destination()).map_err(|e| e.error)?;
    Ok(self.path.original)
  }

  /// Stage the fully written file for commit, closing the file handle and
  /// keeping only the temp path for the final rename.
  pub fn stage(self) -> StagedFile {
    StagedFile { temp: self.file.into_temp_path(), path: self.path }
  }
}

/// A file fully written under a temporary name, staged for commit. `save`
/// renames it into place; dropping it unsaved deletes it.
pub struct StagedFile {
  temp: tempfile::TempPath,
  path: OutputPath,
}

impl StagedFile {
  pub fn save(self) -> io::Result<PathBuf> {
    self.temp.persist(self.path.destination()).map_err(|e| e.error)?;
    Ok(self.path.original)
  }
}
