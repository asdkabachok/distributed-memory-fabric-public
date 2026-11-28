use std::{fs::File, io::BufReader, path::Path, sync::Arc};

use anyhow::{Context, Result};
use tokio_rustls::rustls::{
    ClientConfig, RootCertStore, ServerConfig, server::WebPkiClientVerifier,
};

pub fn configs(
    ca: &Path,
    cert: &Path,
    key: &Path,
) -> Result<(Arc<ClientConfig>, Arc<ServerConfig>)> {
    let mut roots = RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut BufReader::new(File::open(ca)?)) {
        roots.add(cert?)?;
    }
    let chain = rustls_pemfile::certs(&mut BufReader::new(File::open(cert)?))
        .collect::<Result<Vec<_>, _>>()?;
    let private_key = rustls_pemfile::private_key(&mut BufReader::new(File::open(key)?))?
        .context("no private key in PEM file")?;
    let verifier = WebPkiClientVerifier::builder(Arc::new(roots.clone())).build()?;
    let versions = &[&tokio_rustls::rustls::version::TLS13];
    let mut server = ServerConfig::builder_with_protocol_versions(versions)
        .with_client_cert_verifier(verifier)
        .with_single_cert(chain.clone(), private_key.clone_key())?;
    let mut client = ClientConfig::builder_with_protocol_versions(versions)
        .with_root_certificates(roots)
        .with_client_auth_cert(chain, private_key)?;
    client.alpn_protocols = vec![dmf_protocol::ALPN_V2.to_vec(), dmf_protocol::ALPN.to_vec()];
    server.alpn_protocols = client.alpn_protocols.clone();
    Ok((Arc::new(client), Arc::new(server)))
}
