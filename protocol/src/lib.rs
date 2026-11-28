use std::io::{self, ErrorKind};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub mod batch;
pub use batch::MAX_BATCH;

pub const PAGE: usize = 4096;
pub const PROBE: usize = 256 * 1024;
pub const ALPN: &[u8] = b"dmf/1";
pub const ALPN_V2: &[u8] = b"dmf/2";
pub const MAX_FRAME: usize = PROBE + 1;

pub fn negotiated_version(alpn: Option<&[u8]>) -> io::Result<u8> {
    match alpn {
        Some(ALPN) => Ok(1),
        Some(ALPN_V2) => Ok(2),
        _ => Err(invalid()),
    }
}
pub const PING: u8 = 1;
pub const PROBE_DOWN: u8 = 2;
pub const PROBE_UP: u8 = 3;
pub const PUT: u8 = 4;
pub const GET: u8 = 5;
pub const FREE: u8 = 6;
pub const OK: u8 = 0;
pub const FULL: u8 = 1;
pub const MISSING: u8 = 2;

pub fn invalid() -> io::Error {
    io::Error::new(ErrorKind::InvalidData, "invalid DMF message")
}

pub async fn send(stream: &mut (impl AsyncWrite + Unpin), data: &[u8]) -> io::Result<()> {
    if data.is_empty() || data.len() > MAX_FRAME {
        return Err(invalid());
    }
    if data.len() <= 64 {
        let mut frame = [0; 68];
        frame[..4].copy_from_slice(&(data.len() as u32).to_be_bytes());
        frame[4..4 + data.len()].copy_from_slice(data);
        stream.write_all(&frame[..4 + data.len()]).await?;
    } else {
        stream.write_u32(data.len() as u32).await?;
        stream.write_all(data).await?;
    }
    stream.flush().await
}

pub async fn recv(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    let length = stream.read_u32().await? as usize;
    if !(1..=MAX_FRAME).contains(&length) {
        return Err(invalid());
    }
    let mut message = vec![0; length];
    stream.read_exact(&mut message).await?;
    Ok(message)
}

pub fn encode_page(page: &[u8], out: &mut Vec<u8>) {
    assert_eq!(page.len(), PAGE);
    use lz4_flex::block::{compress_into, get_maximum_output_size};
    let mut compressed = [0; get_maximum_output_size(PAGE)];
    let length = compress_into(page, &mut compressed).expect("LZ4 maximum output size");
    if length < PAGE {
        out.push(1);
        out.extend_from_slice(&compressed[..length]);
    } else {
        out.push(0);
        out.extend_from_slice(page);
    }
}

pub fn decode_page(data: &[u8]) -> io::Result<[u8; PAGE]> {
    let mut page = [0; PAGE];
    match data.split_first() {
        Some((0, raw)) if raw.len() == PAGE => page.copy_from_slice(raw),
        Some((1, compressed)) if compressed.len() < PAGE => {
            let len =
                lz4_flex::block::decompress_into(compressed, &mut page).map_err(|_| invalid())?;
            if len != PAGE {
                return Err(invalid());
            }
        }
        _ => return Err(invalid()),
    }
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compresses_and_round_trips() {
        let page = [42; PAGE];
        let mut wire = Vec::new();
        encode_page(&page, &mut wire);
        assert!(wire.len() < PAGE);
        assert_eq!(decode_page(&wire).unwrap(), page);
        assert!(decode_page(&wire[..4]).is_err());
        assert!(decode_page(&[0; PAGE]).is_err());
    }

    #[tokio::test]
    async fn oversized_frame_rejected_before_payload() {
        let (mut left, mut right) = tokio::io::duplex(32);
        left.write_u32(u32::MAX).await.unwrap();
        assert_eq!(
            recv(&mut right).await.unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
}
