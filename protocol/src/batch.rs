use std::io;

use super::{FULL, MISSING, OK, PAGE, decode_page, encode_page, invalid};

pub const MAX_BATCH: usize = 32;
pub const GET_BATCH: u8 = 7;
pub const PUT_BATCH: u8 = 8;
pub const FREE_BATCH: u8 = 9;

pub type Page = [u8; PAGE];

pub enum Request {
    Get(Vec<u64>),
    Put(Vec<(u64, Page)>),
    Free(Vec<u64>),
}

fn count(n: usize) -> io::Result<u8> {
    if (1..=MAX_BATCH).contains(&n) {
        Ok(n as u8)
    } else {
        Err(invalid())
    }
}

pub fn encode_keys(operation: u8, keys: &[u64]) -> io::Result<Vec<u8>> {
    if !matches!(operation, GET_BATCH | FREE_BATCH) {
        return Err(invalid());
    }
    let n = count(keys.len())?;
    if keys
        .iter()
        .enumerate()
        .any(|(index, key)| keys[..index].contains(key))
    {
        return Err(invalid());
    }
    let mut message = Vec::with_capacity(2 + keys.len() * 8);
    message.extend_from_slice(&[operation, n]);
    for key in keys {
        message.extend_from_slice(&key.to_be_bytes());
    }
    Ok(message)
}

pub fn encode_put(pages: &[(u64, &Page)]) -> io::Result<Vec<u8>> {
    let n = count(pages.len())?;
    if repeated_put_key(pages) {
        return Err(invalid());
    }
    let mut message = Vec::with_capacity(2 + pages.len() * (8 + 2 + PAGE + 1));
    message.extend_from_slice(&[PUT_BATCH, n]);
    for (key, page) in pages {
        message.extend_from_slice(&key.to_be_bytes());
        append_page(page, &mut message);
    }
    Ok(message)
}

pub fn repeated_put_key(pages: &[(u64, &Page)]) -> bool {
    pages
        .iter()
        .enumerate()
        .any(|(index, (key, _))| pages[..index].iter().any(|(previous, _)| previous == key))
}

pub fn decode_request(message: &[u8]) -> io::Result<Request> {
    let mut reader = Reader(message);
    let operation = reader.byte()?;
    let n = reader.count()?;
    let request = match operation {
        GET_BATCH | FREE_BATCH => {
            let mut keys = Vec::with_capacity(n);
            for _ in 0..n {
                let key = reader.key()?;
                if keys.contains(&key) {
                    return Err(invalid());
                }
                keys.push(key);
            }
            if operation == GET_BATCH {
                Request::Get(keys)
            } else {
                Request::Free(keys)
            }
        }
        PUT_BATCH => {
            let mut pages = Vec::with_capacity(n);
            for _ in 0..n {
                let key = reader.key()?;
                if pages.iter().any(|&(previous, _)| previous == key) {
                    return Err(invalid());
                }
                pages.push((key, reader.page()?));
            }
            Request::Put(pages)
        }
        _ => return Err(invalid()),
    };
    reader.finish()?;
    Ok(request)
}

pub fn encode_get_reply(pages: &[Option<Page>]) -> io::Result<Vec<u8>> {
    let n = count(pages.len())?;
    let mut message = Vec::with_capacity(1 + pages.len() * (PAGE + 4));
    message.push(n);
    for page in pages {
        if let Some(page) = page {
            message.push(OK);
            append_page(page, &mut message);
        } else {
            message.push(MISSING);
        }
    }
    Ok(message)
}

pub fn decode_get_reply(message: &[u8], expected: usize) -> io::Result<Vec<Option<Page>>> {
    let mut reader = Reader(message);
    if reader.count()? != expected {
        return Err(invalid());
    }
    let mut pages = Vec::with_capacity(expected);
    for _ in 0..expected {
        pages.push(match reader.byte()? {
            OK => Some(reader.page()?),
            MISSING => None,
            _ => return Err(invalid()),
        });
    }
    reader.finish()?;
    Ok(pages)
}

pub fn encode_status_reply(
    success: &[bool],
    unavailable: u8,
    free_pages: u64,
) -> io::Result<Vec<u8>> {
    if !matches!(unavailable, FULL | MISSING) {
        return Err(invalid());
    }
    let mut message = Vec::with_capacity(1 + success.len() + 8);
    message.push(count(success.len())?);
    message.extend(
        success
            .iter()
            .map(|result| if *result { OK } else { unavailable }),
    );
    message.extend_from_slice(&free_pages.to_be_bytes());
    Ok(message)
}

pub fn decode_status_reply(
    message: &[u8],
    expected: usize,
    unavailable: u8,
) -> io::Result<(Vec<bool>, u64)> {
    if !matches!(unavailable, FULL | MISSING) {
        return Err(invalid());
    }
    let mut reader = Reader(message);
    if reader.count()? != expected {
        return Err(invalid());
    }
    let mut statuses = Vec::with_capacity(expected);
    for _ in 0..expected {
        statuses.push(match reader.byte()? {
            OK => true,
            code if code == unavailable => false,
            _ => return Err(invalid()),
        });
    }
    let free_pages = reader.key()?;
    reader.finish()?;
    Ok((statuses, free_pages))
}

fn append_page(page: &Page, message: &mut Vec<u8>) {
    let length = message.len();
    message.extend_from_slice(&[0, 0]);
    encode_page(page, message);
    let page_len = (message.len() - length - 2) as u16;
    message[length..length + 2].copy_from_slice(&page_len.to_be_bytes());
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        let (head, tail) = self.0.split_at_checked(n).ok_or_else(invalid)?;
        self.0 = tail;
        Ok(head)
    }

    fn byte(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn count(&mut self) -> io::Result<usize> {
        count(self.byte()? as usize).map(usize::from)
    }

    fn key(&mut self) -> io::Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn page(&mut self) -> io::Result<Page> {
        let length = u16::from_be_bytes(self.take(2)?.try_into().unwrap()) as usize;
        if !(2..=PAGE + 1).contains(&length) {
            return Err(invalid());
        }
        decode_page(self.take(length)?)
    }

    fn finish(self) -> io::Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(invalid())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clamps_batches_and_rejects_bad_members_before_issuing_a_request() {
        assert!(encode_keys(GET_BATCH, &[]).is_err());
        assert!(encode_keys(GET_BATCH, &[0; MAX_BATCH + 1]).is_err());
        assert!(decode_request(&[GET_BATCH, 0]).is_err());
        assert!(decode_request(&[GET_BATCH, (MAX_BATCH + 1) as u8]).is_err());
        assert!(encode_keys(GET_BATCH, &[5, 5]).is_err());
        let mut duplicate = encode_keys(GET_BATCH, &[5, 6]).unwrap();
        duplicate[10..].copy_from_slice(&5u64.to_be_bytes());
        assert!(decode_request(&duplicate).is_err());

        let page = [3; PAGE];
        let mut put = encode_put(&[(1, &page), (2, &page)]).unwrap();
        let Request::Put(batch) = decode_request(&put).unwrap() else {
            panic!("unexpected operation");
        };
        assert_eq!(batch, [(1, page), (2, page)]);
        assert!(decode_request(&put[..put.len() - 1]).is_err());
        put.push(0);
        assert!(decode_request(&put).is_err());
    }

    #[test]
    fn preserves_partial_results_and_rejects_wrong_reply_lengths() {
        let pages = [Some([4; PAGE]), None, Some([5; PAGE])];
        let reply = encode_get_reply(&pages).unwrap();
        assert_eq!(decode_get_reply(&reply, 3).unwrap(), pages);
        assert!(decode_get_reply(&reply, 2).is_err());
        assert!(decode_get_reply(&reply[..reply.len() - 1], 3).is_err());

        let statuses = encode_status_reply(&[true, false], FULL, 0).unwrap();
        assert_eq!(
            decode_status_reply(&statuses, 2, FULL).unwrap(),
            (vec![true, false], 0)
        );
        assert!(decode_status_reply(&statuses, 2, MISSING).is_err());
    }
}
