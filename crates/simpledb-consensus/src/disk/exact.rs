//! Avoid extending EOF with fallocate. With absolute-consistency recovery a process
//! kill would leave untrimmed zeroes indistinguishable from a damaged record.
//! Keep checksum and truncation failures fatal, including in the last segment.
use raft_engine::env::{DefaultFileSystem, FileSystem, Permission, WriteExt};
use std::{
    io::{Result, Seek, SeekFrom, Write},
    path::Path,
    sync::Arc,
};

pub(super) struct Exact;
pub(super) struct Writer(<DefaultFileSystem as FileSystem>::Writer);

impl FileSystem for Exact {
    type Handle = <DefaultFileSystem as FileSystem>::Handle;
    type Reader = <DefaultFileSystem as FileSystem>::Reader;
    type Writer = Writer;
    fn open<P: AsRef<Path>>(&self, p: P, perm: Permission) -> Result<Self::Handle> {
        DefaultFileSystem.open(p, perm)
    }
    fn create<P: AsRef<Path>>(&self, p: P) -> Result<Self::Handle> {
        DefaultFileSystem.create(p)
    }
    fn delete<P: AsRef<Path>>(&self, p: P) -> Result<()> {
        DefaultFileSystem.delete(p)
    }
    fn rename<P: AsRef<Path>>(&self, src: P, dst: P) -> Result<()> {
        DefaultFileSystem.rename(src, dst)
    }
    fn new_reader(&self, h: Arc<Self::Handle>) -> Result<Self::Reader> {
        DefaultFileSystem.new_reader(h)
    }
    fn new_writer(&self, h: Arc<Self::Handle>) -> Result<Self::Writer> {
        DefaultFileSystem.new_writer(h).map(Writer)
    }
}
impl WriteExt for Writer {
    fn allocate(&mut self, _offset: usize, _size: usize) -> Result<()> {
        Ok(())
    }
    fn truncate(&mut self, offset: usize) -> Result<()> {
        self.0.truncate(offset)
    }
}
impl Write for Writer {
    fn write(&mut self, b: &[u8]) -> Result<usize> {
        self.0.write(b)
    }
    fn flush(&mut self) -> Result<()> {
        self.0.flush()
    }
}
impl Seek for Writer {
    fn seek(&mut self, pos: SeekFrom) -> Result<u64> {
        self.0.seek(pos)
    }
}
