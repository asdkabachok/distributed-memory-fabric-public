use std::{io, mem::size_of, path::Path, ptr::null_mut, time::Duration};

use anyhow::Result;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::windows::named_pipe::{ClientOptions, NamedPipeServer, ServerOptions},
    time::{sleep, timeout},
};
use windows_sys::Win32::{
    Foundation::{ERROR_PIPE_BUSY, LocalFree},
    Security::{
        Authorization::{ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1},
        SECURITY_ATTRIBUTES,
    },
    System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX},
};

const MAX_STATUS_BYTES: usize = 256 * 1024;

pub(crate) fn available_ram() -> Result<u64> {
    let mut status = MEMORYSTATUSEX {
        dwLength: size_of::<MEMORYSTATUSEX>() as u32,
        ..Default::default()
    };
    // SAFETY: status is writable and its size field matches the structure.
    if unsafe { GlobalMemoryStatusEx(&mut status) } == 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(status.ullAvailPhys)
}

fn pipe_path(path: &Path) -> io::Result<&Path> {
    let name = path
        .to_str()
        .and_then(|path| path.strip_prefix(r"\\.\pipe\"));
    if !name.is_some_and(|name| {
        !name.is_empty()
            && name.len() <= 200
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
    }) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            r"expected a local named pipe such as \\.\pipe\dmf-status",
        ));
    }
    Ok(path)
}

pub(crate) fn status_listener(path: &Path) -> io::Result<NamedPipeServer> {
    let path = pipe_path(path)?;
    // Restrict access to the pipe owner, local administrators and LocalSystem.
    let sddl: Vec<u16> = "D:P(A;;GA;;;OW)(A;;GA;;;BA)(A;;GA;;;SY)\0"
        .encode_utf16()
        .collect();
    let mut descriptor = null_mut();
    // SAFETY: sddl is NUL-terminated and the output pointer is writable.
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let mut attributes = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor,
        bInheritHandle: 0,
    };
    // SAFETY: attributes and its descriptor live through the Win32 create call.
    let result = unsafe {
        ServerOptions::new()
            .reject_remote_clients(true)
            .first_pipe_instance(true)
            .max_instances(1)
            .create_with_security_attributes_raw(
                path,
                (&mut attributes as *mut SECURITY_ATTRIBUTES).cast(),
            )
    };
    // SAFETY: the conversion API allocated descriptor with LocalAlloc.
    unsafe { LocalFree(descriptor) };
    result
}

pub(crate) async fn send_status(pipe: &mut NamedPipeServer, bytes: &[u8]) -> io::Result<()> {
    let _ = timeout(Duration::from_secs(1), async {
        pipe.write_u32(bytes.len() as u32).await?;
        pipe.write_all(bytes).await?;
        // DisconnectNamedPipe drops unread bytes. Wait until the client consumes them.
        pipe.read_u8().await.map(|_| ())
    })
    .await;
    pipe.disconnect()
}

pub(crate) async fn read_status(path: &Path) -> io::Result<Vec<u8>> {
    let path = pipe_path(path)?;
    let mut pipe = loop {
        match ClientOptions::new().open(path) {
            Ok(pipe) => break pipe,
            Err(error) if error.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                sleep(Duration::from_millis(20)).await;
            }
            Err(error) => return Err(error),
        }
    };
    let length = pipe.read_u32().await? as usize;
    if length > MAX_STATUS_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "status response is too large",
        ));
    }
    let mut bytes = vec![0; length];
    pipe.read_exact(&mut bytes).await?;
    pipe.write_u8(0).await?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reconnect_to_status_pipe() {
        let name = format!(r"\\.\pipe\dmf-status-test-{}", std::process::id());
        let path = Path::new(&name);
        timeout(Duration::from_secs(5), async {
            let mut listener = status_listener(path).unwrap();
            assert!(status_listener(path).is_err());
            let server = tokio::spawn(async move {
                for payload in [b"first", b"again"] {
                    listener.connect().await.unwrap();
                    send_status(&mut listener, payload).await.unwrap();
                }
            });
            assert_eq!(read_status(path).await.unwrap(), b"first");
            assert_eq!(read_status(path).await.unwrap(), b"again");
            server.await.unwrap();
        })
        .await
        .expect("status pipe timed out");
    }
}
