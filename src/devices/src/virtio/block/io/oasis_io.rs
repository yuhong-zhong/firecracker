use std::collections::VecDeque;
use std::fs::File;
use std::io::{Seek, SeekFrom, Write};

use utils::eventfd::EventFd;
use vm_memory::{Bytes, GuestAddress, GuestMemoryError, GuestMemoryMmap};

use crate::virtio::block::io::UserDataError;

#[derive(Debug)]
pub enum Error {
    EventFd(std::io::Error),
    Flush(std::io::Error),
    Seek(std::io::Error),
    SyncAll(std::io::Error),
    Transfer(GuestMemoryError),
}

pub struct OasisFileEngine<T> {
    file: File,
    completions: VecDeque<(T, u32)>,
    completion_evt: EventFd,
}

unsafe impl<T> Send for OasisFileEngine<T> {}

impl<T: Send + 'static> OasisFileEngine<T> {
    pub fn from_file(file: File) -> Result<OasisFileEngine<T>, Error> {
        let completion_evt = EventFd::new(libc::EFD_NONBLOCK).map_err(Error::EventFd)?;

        Ok(OasisFileEngine {
            file,
            completions: VecDeque::new(),
            completion_evt,
        })
    }

    #[cfg(test)]
    pub fn file(&self) -> &File {
        &self.file
    }

    pub fn completion_evt(&self) -> &EventFd {
        &self.completion_evt
    }

    pub fn push_read(
        &mut self,
        offset: u64,
        mem: &GuestMemoryMmap,
        addr: GuestAddress,
        count: u32,
        user_data: T,
    ) -> Result<(), UserDataError<T, Error>> {
        // Perform I/O synchronously
        if let Err(e) = self.file.seek(SeekFrom::Start(offset)) {
            return Err(UserDataError {
                user_data,
                error: Error::Seek(e),
            });
        }

        let bytes_read = match mem.read_from(addr, &mut self.file, count as usize) {
            Ok(count) => count as u32,
            Err(e) => {
                return Err(UserDataError {
                    user_data,
                    error: Error::Transfer(e),
                });
            }
        };

        // Queue the completion
        self.completions.push_back((user_data, bytes_read));

        // Signal completion event
        self.completion_evt.write(1).map_err(|e| UserDataError {
            user_data: self.completions.pop_back().unwrap().0,
            error: Error::EventFd(e),
        })?;

        Ok(())
    }

    pub fn push_write(
        &mut self,
        offset: u64,
        mem: &GuestMemoryMmap,
        addr: GuestAddress,
        count: u32,
        user_data: T,
    ) -> Result<(), UserDataError<T, Error>> {
        // Perform I/O synchronously
        if let Err(e) = self.file.seek(SeekFrom::Start(offset)) {
            return Err(UserDataError {
                user_data,
                error: Error::Seek(e),
            });
        }

        let bytes_written = match mem.write_to(addr, &mut self.file, count as usize) {
            Ok(count) => count as u32,
            Err(e) => {
                return Err(UserDataError {
                    user_data,
                    error: Error::Transfer(e),
                });
            }
        };

        // Queue the completion
        self.completions.push_back((user_data, bytes_written));

        // Signal completion event
        self.completion_evt.write(1).map_err(|e| UserDataError {
            user_data: self.completions.pop_back().unwrap().0,
            error: Error::EventFd(e),
        })?;

        Ok(())
    }

    pub fn push_flush(&mut self, user_data: T) -> Result<(), UserDataError<T, Error>> {
        // Perform flush synchronously
        if let Err(e) = self.file.flush() {
            return Err(UserDataError {
                user_data,
                error: Error::Flush(e),
            });
        }

        if let Err(e) = self.file.sync_all() {
            return Err(UserDataError {
                user_data,
                error: Error::SyncAll(e),
            });
        }

        // Queue the completion (count = 0 for flush)
        self.completions.push_back((user_data, 0));

        // Signal completion event
        self.completion_evt.write(1).map_err(|e| UserDataError {
            user_data: self.completions.pop_back().unwrap().0,
            error: Error::EventFd(e),
        })?;

        Ok(())
    }

    pub fn pop(&mut self) -> Result<Option<(T, u32)>, Error> {
        Ok(self.completions.pop_front())
    }

    pub fn drain(&mut self, _discard: bool) -> Result<(), Error> {
        // All I/O is already completed, nothing to drain
        Ok(())
    }

    pub fn drain_and_flush(&mut self, _discard: bool) -> Result<(), Error> {
        // Perform a final flush to ensure all data is synced
        self.file.flush().map_err(Error::Flush)?;
        self.file.sync_all().map_err(Error::SyncAll)
    }
}
