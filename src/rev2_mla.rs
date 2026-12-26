#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MlaTmpfsError {
    NotFound,
    CapacityExceeded,
    AccessDenied,
    Lost,
    AlreadyExists,
    InvalidInput,
    NotTmpfs,
    IoError(String),
}

impl std::fmt::Display for MlaTmpfsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MlaTmpfsError::NotFound => write!(f, "NotFound"),
            MlaTmpfsError::CapacityExceeded => write!(f, "CapacityExceeded"),
            MlaTmpfsError::AccessDenied => write!(f, "AccessDenied"),
            MlaTmpfsError::Lost => write!(f, "Lost"),
            MlaTmpfsError::AlreadyExists => write!(f, "AlreadyExists"),
            MlaTmpfsError::InvalidInput => write!(f, "InvalidInput"),
            MlaTmpfsError::NotTmpfs => write!(f, "NotTmpfs"),
            MlaTmpfsError::IoError(msg) => write!(f, "IoError: {}", msg),
        }
    }
}

impl std::error::Error for MlaTmpfsError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MlaTmpfsStatus {
    pub capacity_bytes: u64,
    pub used_bytes: u64,
    pub available_bytes: u64,
    pub allocation_count: usize,
    pub is_tmpfs: bool,
}

pub trait LangTmpfsPort: Send + Sync {
    fn allocate(&self, id: &str, size: u64, owner: &str) -> Result<(), MlaTmpfsError>;
    fn write(&self, id: &str, offset: u64, data: &[u8], owner: &str) -> Result<(), MlaTmpfsError>;
    fn read(&self, id: &str, offset: u64, len: u64, owner: &str) -> Result<Vec<u8>, MlaTmpfsError>;
    fn free(&self, id: &str, owner: &str) -> Result<(), MlaTmpfsError>;
    fn status(&self) -> MlaTmpfsStatus;
}

#[cfg(feature = "mla-tmpfs-core")]
fn map_error(err: memlib2ai_core::lang_tmpfs::LangTmpfsError) -> MlaTmpfsError {
    use memlib2ai_core::lang_tmpfs::LangTmpfsError as E;
    match err {
        E::NotFound => MlaTmpfsError::NotFound,
        E::CapacityExceeded => MlaTmpfsError::CapacityExceeded,
        E::AccessDenied => MlaTmpfsError::AccessDenied,
        E::Lost => MlaTmpfsError::Lost,
        E::AlreadyExists => MlaTmpfsError::AlreadyExists,
        E::InvalidInput => MlaTmpfsError::InvalidInput,
        E::NotTmpfs => MlaTmpfsError::NotTmpfs,
        E::IoError(msg) => MlaTmpfsError::IoError(msg),
    }
}

#[cfg(feature = "mla-tmpfs-core")]
fn map_status(status: memlib2ai_core::lang_tmpfs::LangTmpfsStatus) -> MlaTmpfsStatus {
    MlaTmpfsStatus {
        capacity_bytes: status.capacity_bytes,
        used_bytes: status.used_bytes,
        available_bytes: status.available_bytes,
        allocation_count: status.allocation_count,
        is_tmpfs: status.is_tmpfs,
    }
}

#[cfg(feature = "mla-tmpfs-core")]
impl LangTmpfsPort for memlib2ai_core::lang_tmpfs::LangTmpfs {
    fn allocate(&self, id: &str, size: u64, owner: &str) -> Result<(), MlaTmpfsError> {
        memlib2ai_core::lang_tmpfs::LangTmpfsContract::allocate(self, id, size, owner)
            .map_err(map_error)
    }
    fn write(&self, id: &str, offset: u64, data: &[u8], owner: &str) -> Result<(), MlaTmpfsError> {
        memlib2ai_core::lang_tmpfs::LangTmpfsContract::write(self, id, offset, data, owner)
            .map_err(map_error)
    }
    fn read(&self, id: &str, offset: u64, len: u64, owner: &str) -> Result<Vec<u8>, MlaTmpfsError> {
        memlib2ai_core::lang_tmpfs::LangTmpfsContract::read(self, id, offset, len, owner)
            .map_err(map_error)
    }
    fn free(&self, id: &str, owner: &str) -> Result<(), MlaTmpfsError> {
        memlib2ai_core::lang_tmpfs::LangTmpfsContract::free(self, id, owner)
            .map_err(map_error)
    }
    fn status(&self) -> MlaTmpfsStatus {
        map_status(memlib2ai_core::lang_tmpfs::LangTmpfsContract::detailed_status(self))
    }
}

pub struct MlaTmpfsRegion<P: LangTmpfsPort> {
    port: P,
    owner: String,
}

impl<P: LangTmpfsPort> MlaTmpfsRegion<P> {
    pub fn new(port: P, owner: impl Into<String>) -> Self {
        Self {
            port,
            owner: owner.into(),
        }
    }

    pub fn put(&self, id: &str, data: &[u8]) -> Result<(), MlaTmpfsError> {
        self.port
            .allocate(id, data.len() as u64, &self.owner)?;
        if let Err(e) = self.port.write(id, 0, data, &self.owner) {
            let _ = self.port.free(id, &self.owner);
            return Err(e);
        }
        Ok(())
    }

    pub fn get(&self, id: &str, len: u64) -> Result<Vec<u8>, MlaTmpfsError> {
        self.port.read(id, 0, len, &self.owner)
    }

    pub fn release(&self, id: &str) -> Result<(), MlaTmpfsError> {
        self.port.free(id, &self.owner)
    }

    pub fn status(&self) -> MlaTmpfsStatus {
        self.port.status()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    struct MockPort {
        capacity: u64,
        data: Mutex<BTreeMap<String, Vec<u8>>>,
        fail_write: Mutex<bool>,
        lost: Mutex<bool>,
    }

    impl MockPort {
        fn new(capacity: u64) -> Self {
            Self {
                capacity,
                data: Mutex::new(BTreeMap::new()),
                fail_write: Mutex::new(false),
                lost: Mutex::new(false),
            }
        }
        fn set_fail_write(&self, v: bool) {
            *self.fail_write.lock().unwrap() = v;
        }
        fn set_lost(&self, v: bool) {
            *self.lost.lock().unwrap() = v;
        }
    }

    impl LangTmpfsPort for MockPort {
        fn allocate(&self, id: &str, size: u64, _owner: &str) -> Result<(), MlaTmpfsError> {
            let mut guard = self.data.lock().unwrap();
            if guard.contains_key(id) {
                return Err(MlaTmpfsError::AlreadyExists);
            }
            let used: u64 = guard.values().map(|v| v.len() as u64).sum();
            if used + size > self.capacity {
                return Err(MlaTmpfsError::CapacityExceeded);
            }
            guard.insert(id.to_string(), vec![0u8; size as usize]);
            Ok(())
        }

        fn write(&self, id: &str, offset: u64, data: &[u8], _owner: &str) -> Result<(), MlaTmpfsError> {
            if *self.fail_write.lock().unwrap() {
                return Err(MlaTmpfsError::IoError("injected write failure".to_string()));
            }
            let mut guard = self.data.lock().unwrap();
            let entry = guard.get_mut(id).ok_or(MlaTmpfsError::NotFound)?;
            let end = offset.checked_add(data.len() as u64).ok_or(MlaTmpfsError::InvalidInput)?;
            if end as usize > entry.len() {
                return Err(MlaTmpfsError::InvalidInput);
            }
            entry[offset as usize..end as usize].copy_from_slice(data);
            Ok(())
        }

        fn read(&self, id: &str, offset: u64, len: u64, _owner: &str) -> Result<Vec<u8>, MlaTmpfsError> {
            if *self.lost.lock().unwrap() {
                return Err(MlaTmpfsError::Lost);
            }
            let guard = self.data.lock().unwrap();
            let entry = guard.get(id).ok_or(MlaTmpfsError::NotFound)?;
            let end = offset.checked_add(len).ok_or(MlaTmpfsError::InvalidInput)?;
            if end as usize > entry.len() {
                return Err(MlaTmpfsError::InvalidInput);
            }
            Ok(entry[offset as usize..end as usize].to_vec())
        }

        fn free(&self, id: &str, _owner: &str) -> Result<(), MlaTmpfsError> {
            let mut guard = self.data.lock().unwrap();
            guard.remove(id).ok_or(MlaTmpfsError::NotFound)?;
            Ok(())
        }

        fn status(&self) -> MlaTmpfsStatus {
            let guard = self.data.lock().unwrap();
            let used: u64 = guard.values().map(|v| v.len() as u64).sum();
            MlaTmpfsStatus {
                capacity_bytes: self.capacity,
                used_bytes: used,
                available_bytes: self.capacity.saturating_sub(used),
                allocation_count: guard.len(),
                is_tmpfs: true,
            }
        }
    }

    #[test]
    fn put_get_release_status() {
        let region = MlaTmpfsRegion::new(MockPort::new(1024), "relay");
        region.put("a", b"hello").unwrap();
        assert_eq!(region.get("a", 5).unwrap(), b"hello".to_vec());
        let st = region.status();
        assert_eq!(st.capacity_bytes, 1024);
        assert_eq!(st.used_bytes, 5);
        assert_eq!(st.available_bytes, 1019);
        assert_eq!(st.allocation_count, 1);
        assert!(st.is_tmpfs);
        region.release("a").unwrap();
        assert_eq!(region.status().allocation_count, 0);
        assert_eq!(region.status().used_bytes, 0);
        assert!(matches!(region.get("a", 5), Err(MlaTmpfsError::NotFound)));
    }

    #[test]
    fn capacity_exceeded_rejected() {
        let region = MlaTmpfsRegion::new(MockPort::new(4), "relay");
        assert!(matches!(
            region.put("big", b"12345"),
            Err(MlaTmpfsError::CapacityExceeded)
        ));
        assert_eq!(region.status().allocation_count, 0);
    }

    #[test]
    fn write_failure_cleans_up() {
        let port = MockPort::new(1024);
        port.set_fail_write(true);
        let region = MlaTmpfsRegion::new(port, "relay");
        assert!(matches!(
            region.put("x", b"data"),
            Err(MlaTmpfsError::IoError(_))
        ));
        // Allocation must have been freed by cleanup.
        assert_eq!(region.status().allocation_count, 0);
        assert_eq!(region.status().used_bytes, 0);
    }

    impl<P: LangTmpfsPort> LangTmpfsPort for std::sync::Arc<P> {
        fn allocate(&self, id: &str, size: u64, owner: &str) -> Result<(), MlaTmpfsError> { (**self).allocate(id, size, owner) }
        fn write(&self, id: &str, offset: u64, data: &[u8], owner: &str) -> Result<(), MlaTmpfsError> { (**self).write(id, offset, data, owner) }
        fn read(&self, id: &str, offset: u64, len: u64, owner: &str) -> Result<Vec<u8>, MlaTmpfsError> { (**self).read(id, offset, len, owner) }
        fn free(&self, id: &str, owner: &str) -> Result<(), MlaTmpfsError> { (**self).free(id, owner) }
        fn status(&self) -> MlaTmpfsStatus { (**self).status() }
    }

    #[test]
    fn lost_propagates() {
        let port = std::sync::Arc::new(MockPort::new(1024));
        let region = MlaTmpfsRegion::new(std::sync::Arc::clone(&port), "relay");
        region.put("y", b"abc").unwrap();
        port.set_lost(true);
        assert!(matches!(region.get("y", 3), Err(MlaTmpfsError::Lost)));
    }

    #[cfg(feature = "mla-tmpfs-core")]
    #[test]
    fn real_mla_lang_tmpfs_integration() {
        let root = std::env::temp_dir().join(format!(
            "cosm_relay_mla_tmpfs_it_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let cfg = memlib2ai_core::lang_tmpfs::LangTmpfsConfig::new(
            root.clone(),
            memlib2ai_core::lang_tmpfs::DEFAULT_CAPACITY_BYTES,
            "relay",
        )
        .with_require_tmpfs(memlib2ai_core::lang_tmpfs::is_path_on_tmpfs(&std::env::temp_dir()));
        let tmpfs = memlib2ai_core::lang_tmpfs::LangTmpfs::with_config(cfg).unwrap();
        let region = MlaTmpfsRegion::new(tmpfs, "relay");
        let payload = b"opaque-langp-frame-bytes";
        region.put("frame-0", payload).unwrap();
        assert_eq!(region.get("frame-0", payload.len() as u64).unwrap(), payload);
        assert_eq!(region.status().used_bytes, payload.len() as u64);
        assert_eq!(region.status().allocation_count, 1);
        region.release("frame-0").unwrap();
        assert_eq!(region.status().used_bytes, 0);
        assert_eq!(region.status().allocation_count, 0);
        let _ = std::fs::remove_dir_all(&root);
    }
}
