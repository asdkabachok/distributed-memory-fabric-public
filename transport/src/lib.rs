mod client;
mod discovery;
mod server;
mod tls;

pub use client::{Link, LinkSnapshot};
pub use discovery::Discovery;
pub use server::{Capacity, Provider};
pub use tls::configs;

fn probe_payload(command: u8) -> std::io::Result<Vec<u8>> {
    let mut probe = vec![command; dmf_protocol::PROBE + 1];
    getrandom::getrandom(&mut probe[1..]).map_err(std::io::Error::other)?;
    Ok(probe)
}
