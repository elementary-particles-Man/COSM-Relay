//! Rev.2 P3: MLA managed-region interface (deterministic, OS-independent).
//!
//! Relay does not manage tmpfs or OS-specific storage. It only asks the
//! region to reserve/release bytes and suppresses admission when full.

pub trait MlaRegion {
    fn capacity(&self) -> usize;
    fn used(&self) -> usize;
    fn available(&self) -> usize;
    fn reserve(&mut self, bytes: usize) -> bool;
    fn release(&mut self, bytes: usize);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryMlaRegion {
    capacity: usize,
    used: usize,
}

impl MemoryMlaRegion {
    pub fn new(capacity: usize) -> Self {
        Self { capacity, used: 0 }
    }
}

impl MlaRegion for MemoryMlaRegion {
    fn capacity(&self) -> usize {
        self.capacity
    }
    fn used(&self) -> usize {
        self.used
    }
    fn available(&self) -> usize {
        self.capacity.saturating_sub(self.used)
    }
    fn reserve(&mut self, bytes: usize) -> bool {
        if bytes > self.available() {
            return false;
        }
        self.used += bytes;
        true
    }
    fn release(&mut self, bytes: usize) {
        self.used = self.used.saturating_sub(bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_suppresses_admission() {
        let mut region = MemoryMlaRegion::new(10);
        assert!(region.reserve(6));
        assert!(!region.reserve(5));
        region.release(6);
        assert!(region.reserve(10));
    }
}
