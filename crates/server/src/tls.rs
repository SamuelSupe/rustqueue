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
    Ok(Some(TlsAcceptor::from(tcp_server_config(config)?)))
}

pub fn http_acceptor(config: Option<&TlsConfig>) -> anyhow::Result<Option<TlsAcceptor>> {
    let Some(config) = config else {
        return Ok(None);
    };
    Ok(Some(TlsAcceptor::from(http_server_config(config)?)))
}

pub fn tcp_server_config(config: &TlsConfig) -> anyhow::Result<Arc<ServerConfig>> {
    build_server_config(config, false)
}

pub fn http_server_config(config: &TlsConfig) -> anyhow::Result<Arc<ServerConfig>> {
    build_server_config(config, true)
}

fn build_server_config(
    config: &TlsConfig,
    enable_http_alpn: bool,
) -> anyhow::Result<Arc<ServerConfig>> {
    let certificates = load_certificates(&config.certificate_file)?;
    let private_key = load_private_key(&config.private_key_file)?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?;
    let mut server = if let Some(ca_path) = config.client_ca_file.as_ref() {
        let mut roots = RootCertStore::empty();
        for certificate in load_certificates(ca_path)? {
            roots
                .add(certificate)
                .context("add client CA certificate")?;
        }
        let verifier_builder =
            rustls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider);
        let verifier = if config.require_client_certificate {
            verifier_builder
                .build()
                .context("build client certificate verifier")?
        } else {
            verifier_builder
                .allow_unauthenticated()
                .build()
                .context("build optional client certificate verifier")?
        };
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certificates, private_key)
            .context("build mTLS server configuration")?
    } else if config.require_client_certificate {
        bail!("client CA is required for mTLS");
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certificates, private_key)
            .context("build TLS server configuration")?
    };
    if enable_http_alpn {
        server.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    }
    Ok(Arc::new(server))
}

pub fn peer_common_name<T>(stream: &tokio_rustls::server::TlsStream<T>) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn dev_tls_config(require_client_certificate: bool, with_ca: bool) -> TlsConfig {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../deploy/dev-certs");
        TlsConfig {
            certificate_file: root.join("node-1.pem"),
            private_key_file: root.join("node-1.key"),
            client_ca_file: with_ca.then(|| root.join("ca.pem")),
            require_client_certificate,
            required: true,
        }
    }

    #[test]
    fn tcp_tls_config_omits_http_alpn_while_http_tls_config_enables_it() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let config = dev_tls_config(false, false);
        let tcp = tcp_server_config(&config).unwrap();
        assert!(tcp.alpn_protocols.is_empty());

        let http = http_server_config(&config).unwrap();
        assert_eq!(
            http.alpn_protocols,
            vec![b"h2".to_vec(), b"http/1.1".to_vec()]
        );
    }

    fn client_connector(with_client_cert: bool) -> tokio_rustls::TlsConnector {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../deploy/dev-certs");
        let mut roots = RootCertStore::empty();
        for cert in load_certificates(&root.join("ca.pem")).unwrap() {
            roots.add(cert).unwrap();
        }
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots);
        let config = if with_client_cert {
            let certs = load_certificates(&root.join("node-1.pem")).unwrap();
            let key = load_private_key(&root.join("node-1.key")).unwrap();
            builder.with_client_auth_cert(certs, key).unwrap()
        } else {
            builder.with_no_client_auth()
        };
        tokio_rustls::TlsConnector::from(Arc::new(config))
    }

    async fn handshake(
        server_config: Arc<ServerConfig>,
        with_client_cert: bool,
    ) -> anyhow::Result<String> {
        let acceptor = TlsAcceptor::from(server_config);
        let connector = client_connector(with_client_cert);
        let (server_io, client_io) = tokio::io::duplex(64 * 1024);
        let server_name = rustls::pki_types::ServerName::try_from("rustqueue-1").unwrap();
        let (server_res, client_res) = tokio::join!(
            acceptor.accept(server_io),
            connector.connect(server_name, client_io),
        );
        let server_stream = server_res?;
        let _client_stream = client_res?;
        Ok(peer_common_name(&server_stream))
    }

    #[tokio::test]
    async fn optional_client_ca_verifies_presented_cert_without_requiring_it() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let optional = tcp_server_config(&dev_tls_config(false, true)).unwrap();
        // Client presenting a valid cert gets verified and exposes CN
        let cn = handshake(Arc::clone(&optional), true).await.unwrap();
        assert_eq!(cn, "rustqueue-1");
        // Client presenting no cert is still allowed when require_client_certificate = false
        let cn = handshake(optional, false).await.unwrap();
        assert_eq!(cn, "");

        let mandatory = tcp_server_config(&dev_tls_config(true, true)).unwrap();
        assert_eq!(
            handshake(Arc::clone(&mandatory), true).await.unwrap(),
            "rustqueue-1"
        );
        assert!(handshake(mandatory, false).await.is_err());
    }
}
