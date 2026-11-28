use std::{
    fs::{File, OpenOptions},
    io,
    os::{
        fd::AsRawFd,
        unix::fs::{FileExt, OpenOptionsExt},
    },
    path::Path,
};

use memmap2::MmapMut;

pub(super) struct Shadow(File);

impl Shadow {
    pub fn create(path: &Path, size: u64) -> io::Result<Self> {
        if size > i64::MAX as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "export size exceeds off_t",
            ));
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_DIRECT)
            .open(path)?;
        // SAFETY: file is open for the entire call and the offset and size fit off_t.
        let code = unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, size as libc::off_t) };
        let provision = if code == 0 {
            // Exercise actual direct I/O before making the export available.
            let page = MmapMut::map_anon(dmf_protocol::PAGE);
            page.and_then(|page| file.write_all_at(&page, 0))
                .and_then(|_| file.sync_data())
        } else {
            Err(io::Error::from_raw_os_error(code))
        };
        if let Err(error) = provision {
            drop(file);
            let _ = std::fs::remove_file(path);
            return Err(error);
        }
        Ok(Self(file))
    }

    pub fn read(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        self.0.read_exact_at(output, offset)
    }

    pub fn write(&self, offset: u64, input: &[u8], fua: bool) -> io::Result<()> {
        self.0.write_all_at(input, offset)?;
        if fua {
            self.flush()?;
        }
        Ok(())
    }

    pub fn flush(&self) -> io::Result<()> {
        self.0.sync_data()
    }

    #[cfg(test)]
    pub(crate) fn from_file(file: File) -> Self {
        Self(file)
    }
}
