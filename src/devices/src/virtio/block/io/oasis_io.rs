use std::collections::VecDeque;
use std::fs::File;
use std::io::{Seek, SeekFrom, Write};
use std::sync::mpsc::{channel, Receiver, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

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
    ThreadSpawn(std::io::Error),
    ChannelSend,
}

pub struct OasisFileEngine<T> {
    file: File,
    completions: Arc<Mutex<VecDeque<(T, u32)>>>,
    completion_evt: Arc<EventFd>,
    notification_tx: Option<Sender<(T, u32)>>,
    worker_thread: Option<JoinHandle<()>>,
}

unsafe impl<T> Send for OasisFileEngine<T> {}

impl<T: Send + 'static> OasisFileEngine<T> {
    pub fn from_file(file: File) -> Result<OasisFileEngine<T>, Error> {
        let completion_evt = Arc::new(EventFd::new(libc::EFD_NONBLOCK).map_err(Error::EventFd)?);
        let completions = Arc::new(Mutex::new(VecDeque::new()));
        let (notification_tx, notification_rx) = channel::<(T, u32)>();

        // Spawn the busy polling worker thread
        let worker_thread = thread::Builder::new()
            .name("oasis_completion_worker".to_string())
            .spawn({
                let completions = Arc::clone(&completions);
                let completion_evt = Arc::clone(&completion_evt);
                move || {
                    Self::worker_loop(notification_rx, completions, completion_evt);
                }
            })
            .map_err(Error::ThreadSpawn)?;

        Ok(OasisFileEngine {
            file,
            completions,
            completion_evt,
            notification_tx: Some(notification_tx),
            worker_thread: Some(worker_thread),
        })
    }

    fn worker_loop(
        notification_rx: Receiver<(T, u32)>,
        completions: Arc<Mutex<VecDeque<(T, u32)>>>,
        completion_evt: Arc<EventFd>,
    ) {
        // Busy polling loop - continuously check for completion notifications
        loop {
            match notification_rx.try_recv() {
                Ok((user_data, count)) => {
                    // Add completion to the queue (thread-safe)
                    {
                        let mut queue = completions.lock().unwrap();
                        queue.push_back((user_data, count));
                    }

                    // Signal the completion event to wake up the event loop
                    if let Err(e) = completion_evt.write(1) {
                        // Log error but continue - this shouldn't stop the worker
                        eprintln!("Failed to signal completion event: {:?}", e);
                    }
                }
                Err(TryRecvError::Empty) => {
                    // Busy poll - continue immediately without blocking
                    std::hint::spin_loop();
                    continue;
                }
                Err(TryRecvError::Disconnected) => {
                    // Channel closed, exit the worker thread
                    break;
                }
            }
        }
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
        // Perform I/O synchronously in the calling thread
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

        // Notify the busy polling thread about the completion
        if let Some(ref tx) = self.notification_tx {
            tx.send((user_data, bytes_read))
                .map_err(|e| UserDataError {
                    user_data: e.0.0,
                    error: Error::ChannelSend,
                })?;
        }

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
        // Perform I/O synchronously in the calling thread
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

        // Notify the busy polling thread about the completion
        if let Some(ref tx) = self.notification_tx {
            tx.send((user_data, bytes_written))
                .map_err(|e| UserDataError {
                    user_data: e.0.0,
                    error: Error::ChannelSend,
                })?;
        }

        Ok(())
    }

    pub fn push_flush(&mut self, user_data: T) -> Result<(), UserDataError<T, Error>> {
        // Perform flush synchronously in the calling thread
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

        // Notify the busy polling thread about the completion (count = 0 for flush)
        if let Some(ref tx) = self.notification_tx {
            tx.send((user_data, 0))
                .map_err(|e| UserDataError {
                    user_data: e.0.0,
                    error: Error::ChannelSend,
                })?;
        }

        Ok(())
    }

    pub fn pop(&mut self) -> Result<Option<(T, u32)>, Error> {
        // Thread-safe access to completions queue
        let mut queue = self.completions.lock().unwrap();
        Ok(queue.pop_front())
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

impl<T> Drop for OasisFileEngine<T> {
    fn drop(&mut self) {
        // Explicitly drop the sender to signal the worker thread to exit
        // This causes the worker thread to receive TryRecvError::Disconnected
        drop(self.notification_tx.take());

        // Wait for the worker thread to finish
        // The thread will exit when it receives Disconnected on try_recv()
        if let Some(handle) = self.worker_thread.take() {
            let _ = handle.join();
        }
    }
}
