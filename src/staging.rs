//! P4: MLA `LangTmpfsContract` staging adapter.
//!
//! Holds ONLY in-flight message transaction bytes. Releases allocations
//! immediately once delivery finishes — never retained for CLEAR acks.

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StagingError {
    NotFound,
    CapacityExceeded,
    AccessDenied,
    Lost,
    AlreadyExists,
    InvalidInput,
    NotTmpfs,
    IoError(String),
}

impl std::fmt::Display for StagingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self)
    }
}

impl std::error::Error for StagingError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagingStatus {
    pub capacity_bytes: u64,
    pub used_bytes: u64,
    pub available_bytes: u64,
    pub allocation_count: usize,
    pub is_tmpfs: bool,
}

pub trait LangTmpfsPort: Send + Sync {
    fn allocate(&self, id: &str, size: u64, owner: &str) -> Result<(), StagingError>;
    fn write(&self, id: &str, offset: u64, data: &[u8], owner: &str) -> Result<(), StagingError>;
    fn read(&self, id: &str, offset: u64, len: u64, owner: &str) -> Result<Vec<u8>, StagingError>;
    fn free(&self, id: &str, owner: &str) -> Result<(), StagingError>;
    fn status(&self) -> StagingStatus;
}

#[cfg(feature = "mla-tmpfs-core")]
fn map_error(err: memlib2ai_core::lang_tmpfs::LangTmpfsError) -> StagingError {
    use memlib2ai_core::lang_tmpfs::LangTmpfsError as E;
    match err {
        E::NotFound => StagingError::NotFound,
        E::CapacityExceeded => StagingError::CapacityExceeded,
        E::AccessDenied => StagingError::AccessDenied,
        E::Lost => StagingError::Lost,
        E::AlreadyExists => StagingError::AlreadyExists,
        E::InvalidInput => StagingError::InvalidInput,
        E::NotTmpfs => StagingError::NotTmpfs,
        E::IoError(msg) => StagingError::IoError(msg),
    }
}

#[cfg(feature = "mla-tmpfs-core")]
impl LangTmpfsPort for memlib2ai_core::lang_tmpfs::LangTmpfs {
    fn allocate(&self, id: &str, size: u64, owner: &str) -> Result<(), StagingError> {
        memlib2ai_core::lang_tmpfs::LangTmpfsContract::allocate(self, id, size, owner)
            .map_err(map_error)
    }
    fn write(&self, id: &str, offset: u64, data: &[u8], owner: &str) -> Result<(), StagingError> {
        memlib2ai_core::lang_tmpfs::LangTmpfsContract::write(self, id, offset, data, owner)
            .map_err(map_error)
    }
    fn read(&self, id: &str, offset: u64, len: u64, owner: &str) -> Result<Vec<u8>, StagingError> {
        memlib2ai_core::lang_tmpfs::LangTmpfsContract::read(self, id, offset, len, owner)
            .map_err(map_error)
    }
    fn free(&self, id: &str, owner: &str) -> Result<(), StagingError> {
        memlib2ai_core::lang_tmpfs::LangTmpfsContract::free(self, id, owner).map_err(map_error)
    }
    fn status(&self) -> StagingStatus {
        let s = memlib2ai_core::lang_tmpfs::LangTmpfsContract::detailed_status(self);
        StagingStatus {
            capacity_bytes: s.capacity_bytes,
            used_bytes: s.used_bytes,
            available_bytes: s.available_bytes,
            allocation_count: s.allocation_count,
            is_tmpfs: s.is_tmpfs,
        }
    }
}

pub struct MlaStaging<P: LangTmpfsPort> {
    port: P,
    owner: String,
}

impl<P: LangTmpfsPort> MlaStaging<P> {
    pub fn new(port: P, owner: impl Into<String>) -> Self {
        Self {
            port,
            owner: owner.into(),
        }
    }

    pub fn stage_tx(&self, tx_id: &str, bytes: &[u8]) -> Result<(), StagingError> {
        self.port.allocate(tx_id, bytes.len() as u64, &self.owner)?;
        if let Err(e) = self.port.write(tx_id, 0, bytes, &self.owner) {
            let _ = self.port.free(tx_id, &self.owner);
            return Err(e);
        }
        Ok(())
    }

    pub fn read_tx(&self, tx_id: &str, len: u64) -> Result<Vec<u8>, StagingError> {
        self.port.read(tx_id, 0, len, &self.owner)
    }

    pub fn release_tx(&self, tx_id: &str) -> Result<(), StagingError> {
        self.port.free(tx_id, &self.owner)
    }

    pub fn status(&self) -> StagingStatus {
        self.port.status()
    }
}
