use crate::message::Message;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

pub struct Log {
    pub path: PathBuf,
    pub file: File,
    pub next_offset: u64,
}

impl Log {
    pub fn open(path: PathBuf) -> Result<Self, std::io::Error> {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)?;

        let next_offset = Self::find_next_offset(&mut file)?;

        Ok(Log {
            path,
            file,
            next_offset,
        })
    }

    fn find_next_offset(file: &mut File) -> Result<u64, std::io::Error> {
        let mut current_offset = 0u64;
        let mut len_buf = [0u8; 4];

        loop {
            match file.read_exact(&mut len_buf) {
                Ok(_) => {
                    let msg_len = u32::from_le_bytes(len_buf) as usize;
                    let mut buffer = vec![0u8; msg_len];
                    match file.read_exact(&mut buffer) {
                        Ok(_) => {
                            current_offset += 1;
                        }
                        Err(_) => break,
                    }
                }
                Err(_) => break,
            }
        }

        Ok(current_offset)
    }

    pub fn append(&mut self, message: &Message) -> Result<u64, std::io::Error> {
        let bytes = message
            .encode()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))?;
        let len_bytes = (bytes.len() as u32).to_le_bytes();

        self.file.write_all(&len_bytes)?;
        self.file.write_all(&bytes)?;
        self.file.sync_all()?;

        let offset = self.next_offset;
        self.next_offset += 1;

        Ok(offset)
    }

    pub fn read(&mut self, offset: u64) -> Result<Option<Message>, std::io::Error> {
        self.file.seek(SeekFrom::Start(0))?;

        let mut current_offset = 0u64;

        loop {
            let mut len_buf = [0u8; 4];
            match self.file.read_exact(&mut len_buf) {
                Ok(_) => {
                    let msg_len = u32::from_le_bytes(len_buf) as usize;
                    let mut buffer = vec![0u8; msg_len];
                    match self.file.read_exact(&mut buffer) {
                        Ok(_) => {
                            if current_offset == offset {
                                let msg = Message::decode(&buffer).map_err(|e| {
                                    std::io::Error::new(std::io::ErrorKind::Other, e.to_string())
                                })?;
                                return Ok(Some(msg));
                            }
                            current_offset += 1;
                        }
                        Err(_) => break,
                    }
                }
                Err(_) => break,
            }
        }

        Ok(None)
    }

    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }
}
