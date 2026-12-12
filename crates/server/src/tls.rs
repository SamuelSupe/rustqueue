use crate::config::TlsConfig;
use anyhow::{bail, Context};
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use rustls::{RootCertStore, ServerConfig};
use std::fs::File;
use std::sync::Arc;
use tokio_rustls::TlsAcceptor;
use x509_parser::prelude::{FromDer, X509Certificate};

pub fn acceptor(config: Option<&TlsConfig>) -> anyhow::Result<Option<TlsAcceptor>> {
    let Some(config) = config else {
        return Ok(None);
    };
    Ok(Some(TlsAcceptor::from(server_config(config)?)))
}

pub fn server_config(config: &TlsConfig) -> anyhow::Result<Arc<ServerConfig>> {
    let certificates = load_certificates(&config.certificate_file)?;
    let private_key = load_private_key(&config.private_key_file)?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?;
    let mut server = if config.require_client_certificate {
        let ca_path = config
            .client_ca_file
            .as_ref()
            .context("client CA is required for mTLS")?;
        let mut roots = RootCertStore::empty();
        for certificate in load_certificates(ca_path)? {
            roots
                .add(certificate)
                .context("add client CA certificate")?;
        }
        let verifier =
            rustls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .context("build client certificate verifier")?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certificates, private_key)
            .context("build mTLS server configuration")?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certificates, private_key)
            .context("build TLS server configuration")?
    };
    server.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(Arc::new(server))
}

pub fn peer_common_name(stream: &tokio_rustls::server::TlsStream<tokio::net::TcpStream>) -> String {
    stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .and_then(|certificate| X509Certificate::from_der(certificate.as_ref()).ok())
        .and_then(|(_, certificate)| {
            certificate
                .subject()
                .iter_common_name()
                .next()
                .and_then(|name| name.as_str().ok())
                .map(str::to_owned)
        })
        .unwrap_or_default()
}

fn load_certificates(path: &std::path::Path) -> anyhow::Result<Vec<CertificateDer<'static>>> {
    let file = File::open(path).with_context(|| format!("open certificate {}", path.display()))?;
    let certificates: Vec<_> = CertificateDer::pem_reader_iter(file)
        .collect::<Result<_, _>>()
        .with_context(|| format!("parse certificate {}", path.display()))?;
    if certificates.is_empty() {
        bail!(
            "certificate file {} contains no certificates",
            path.display()
        );
    }
    Ok(certificates)
}

fn load_private_key(path: &std::path::Path) -> anyhow::Result<PrivateKeyDer<'static>> {
    let file = File::open(path).with_context(|| format!("open private key {}", path.display()))?;
    PrivateKeyDer::pem_reader_iter(file)
        .next()
        .transpose()
        .with_context(|| format!("parse private key {}", path.display()))?
        .with_context(|| format!("private key file {} contains no key", path.display()))
}
