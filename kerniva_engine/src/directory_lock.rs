use std::fs::{File, OpenOptions, TryLockError};
use std::path::Path;

use crate::error::{EngineError, Result};

#[derive(Debug)]
pub(crate) struct DirectoryLock {
    file: File,
}

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        // Duplicated or inherited descriptors can outlive the lock owner.
        let _ = self.file.unlock();
    }
}

pub(crate) fn acquire(data_dir: &Path, name: &str) -> Result<DirectoryLock> {
    let path = data_dir.join(name);
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    match file.try_lock() {
        Ok(()) => Ok(DirectoryLock { file }),
        Err(TryLockError::WouldBlock) => Err(EngineError::Locked(data_dir.display().to_string())),
        Err(TryLockError::Error(err)) => Err(EngineError::Io(err)),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::acquire;
    use crate::error::EngineError;

    #[test]
    fn releases_with_duplicate_descriptor() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let data_dir = std::env::temp_dir().join(format!(
            "kerniva_directory_lock_duplicate_{}_{nonce}",
            std::process::id()
        ));
        fs::create_dir(&data_dir).unwrap();

        let lock = acquire(&data_dir, "maintenance.lock").unwrap();
        let duplicate = lock.file.try_clone().unwrap();
        assert!(matches!(
            acquire(&data_dir, "maintenance.lock"),
            Err(EngineError::Locked(_))
        ));
        drop(lock);

        let reopened = acquire(&data_dir, "maintenance.lock");
        let error = reopened.as_ref().err().map(ToString::to_string);
        drop(duplicate);
        drop(reopened);
        fs::remove_dir_all(&data_dir).unwrap();

        assert!(
            error.is_none(),
            "directory lock outlived its owner: {error:?}"
        );
    }
}
