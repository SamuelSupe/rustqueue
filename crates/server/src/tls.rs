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
pub(crate) fn generate_test_certs() -> tempfile::TempDir {
    use std::process::Command;

    fn run_openssl(args: &[&str]) {
        let output = Command::new("openssl")
            .args(args)
            .output()
            .expect("invoke openssl to generate test certificates");
        assert!(
            output.status.success(),
            "openssl {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let dir = tempfile::tempdir().expect("create temp dir for test certs");
    let root = dir.path();
    let ca_key = root.join("ca.key");
    let ca_pem = root.join("ca.pem");
    let node_key = root.join("node-1.key");
    let node_csr = root.join("node-1.csr");
    let node_pem = root.join("node-1.pem");
    let extensions = root.join("extensions.cnf");

    let ca_key_s = ca_key.to_str().unwrap();
    let ca_pem_s = ca_pem.to_str().unwrap();
    let node_key_s = node_key.to_str().unwrap();
    let node_csr_s = node_csr.to_str().unwrap();
    let node_pem_s = node_pem.to_str().unwrap();
    let extensions_s = extensions.to_str().unwrap();

    run_openssl(&[
        "ecparam",
        "-name",
        "prime256v1",
        "-genkey",
        "-noout",
        "-out",
        ca_key_s,
    ]);
    run_openssl(&[
        "req",
        "-x509",
        "-new",
        "-sha256",
        "-days",
        "1",
        "-key",
        ca_key_s,
        "-out",
        ca_pem_s,
        "-subj",
        "/CN=RustQueue Test CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
    ]);
    run_openssl(&[
        "ecparam",
        "-name",
        "prime256v1",
        "-genkey",
        "-noout",
        "-out",
        node_key_s,
    ]);
    run_openssl(&[
        "req",
        "-new",
        "-key",
        node_key_s,
        "-out",
        node_csr_s,
        "-subj",
        "/CN=rustqueue-1",
    ]);
    std::fs::write(
        &extensions,
        "subjectAltName=DNS:rustqueue-1,DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n",
    )
    .expect("write certificate extensions");
    run_openssl(&[
        "x509",
        "-req",
        "-sha256",
        "-days",
        "1",
        "-in",
        node_csr_s,
        "-CA",
        ca_pem_s,
        "-CAkey",
        ca_key_s,
        "-CAcreateserial",
        "-out",
        node_pem_s,
        "-extfile",
        extensions_s,
    ]);
    dir
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn test_tls_config(root: &Path, require_client_certificate: bool, with_ca: bool) -> TlsConfig {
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
        let certs = generate_test_certs();
        let config = test_tls_config(certs.path(), false, false);
        let tcp = tcp_server_config(&config).unwrap();
        assert!(tcp.alpn_protocols.is_empty());

        let http = http_server_config(&config).unwrap();
        assert_eq!(
            http.alpn_protocols,
            vec![b"h2".to_vec(), b"http/1.1".to_vec()]
        );
    }

    fn client_connector(root: &Path, with_client_cert: bool) -> tokio_rustls::TlsConnector {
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
        root: &Path,
        server_config: Arc<ServerConfig>,
        with_client_cert: bool,
    ) -> anyhow::Result<String> {
        let acceptor = TlsAcceptor::from(server_config);
        let connector = client_connector(root, with_client_cert);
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
        let certs = generate_test_certs();
        let optional = tcp_server_config(&test_tls_config(certs.path(), false, true)).unwrap();
        // Client presenting a valid cert gets verified and exposes CN
        let cn = handshake(certs.path(), Arc::clone(&optional), true)
            .await
            .unwrap();
        assert_eq!(cn, "rustqueue-1");
        // Client presenting no cert is still allowed when require_client_certificate = false
        let cn = handshake(certs.path(), optional, false).await.unwrap();
        assert_eq!(cn, "");

        let mandatory = tcp_server_config(&test_tls_config(certs.path(), true, true)).unwrap();
        assert_eq!(
            handshake(certs.path(), Arc::clone(&mandatory), true)
                .await
                .unwrap(),
            "rustqueue-1"
        );
        assert!(handshake(certs.path(), mandatory, false).await.is_err());
    }
}
