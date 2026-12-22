use axum::Router;
use hyper::server::conn::http1;
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use std::error::Error;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::TlsAcceptor;
use tracing::{debug, warn};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Both arguments may name the same PEM file.
pub fn acceptor(cert: &Path, key: &Path) -> Result<TlsAcceptor, Box<dyn Error>> {
    let failed = |path: &Path, error: &dyn std::fmt::Display| {
        format!("cannot use the TLS file {}: {error}", path.display())
    };
    let chain = CertificateDer::pem_file_iter(cert)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|error| failed(cert, &error))?;
    let private = PrivateKeyDer::from_pem_file(key).map_err(|error| failed(key, &error))?;
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(chain, private)
        .map_err(|error| failed(cert, &error))?;
    Ok(Arc::new(config).into())
}

pub async fn serve(listener: TcpListener, acceptor: TlsAcceptor, app: Router) {
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => {
                warn!(%error, "Cannot accept a connection");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        let (acceptor, app) = (acceptor.clone(), app.clone());
        tokio::spawn(async move {
            let handshake = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream));
            let Ok(Ok(stream)) = handshake.await else {
                debug!("TLS handshake failed");
                return;
            };
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), TowerToHyperService::new(app))
                .await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proxy::{is_certificate_refused, upstream_client};
    use crate::window::tests::temp_file;
    use axum::routing::get;
    use std::path::PathBuf;

    fn identity() -> PathBuf {
        let made = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let path = temp_file();
        let pem = made.signing_key.serialize_pem() + &made.cert.pem();
        std::fs::write(&path, pem).unwrap();
        path
    }

    async fn served(pem: &Path) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let app = Router::new().route("/", get(|| async { "secret" }));
        tokio::spawn(serve(listener, acceptor(pem, pem).unwrap(), app));
        format!("https://localhost:{port}/")
    }

    #[tokio::test]
    async fn only_a_client_that_trusts_this_certificate_gets_an_answer() {
        let (mine, other) = (identity(), identity());
        let url = served(&mine).await;
        for health in [false, true] {
            let ask = |ca: Option<&Path>| upstream_client(true, health, ca).unwrap().get(&url);
            let answer = ask(Some(&mine)).send().await.unwrap();
            assert_eq!(answer.text().await.unwrap(), "secret");
            for untrusted in [Some(&*other), None] {
                let error = ask(untrusted).send().await.unwrap_err();
                assert!(is_certificate_refused(&error), "{error:?}");
            }
        }
    }

    #[tokio::test]
    async fn a_server_certificate_marked_as_an_authority_is_refused_with_a_reason() {
        let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let key = rcgen::KeyPair::generate().unwrap();
        let pem = temp_file();
        let certificate = params.self_signed(&key).unwrap().pem();
        std::fs::write(&pem, key.serialize_pem() + &certificate).unwrap();
        let client = upstream_client(true, false, Some(&pem)).unwrap();
        let error = client.get(served(&pem).await).send().await.unwrap_err();
        assert!(is_certificate_refused(&error), "{error:?}");
    }

    #[tokio::test]
    async fn a_client_with_its_own_certificate_never_speaks_plain_http() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let client = upstream_client(true, false, Some(&identity())).unwrap();
        assert!(client.get(url).send().await.unwrap_err().is_builder());
    }

    #[tokio::test]
    async fn a_stalled_handshake_does_not_block_other_clients() {
        let pem = identity();
        let url = served(&pem).await;
        let port = reqwest::Url::parse(&url).unwrap().port().unwrap();
        let _silent = tokio::net::TcpStream::connect(("localhost", port)).await;
        let client = upstream_client(true, true, Some(&pem)).unwrap();
        assert!(client.get(&url).send().await.unwrap().status().is_success());
    }

    #[test]
    fn a_file_without_a_key_or_certificate_is_refused_by_name() {
        let (pem, empty) = (identity(), temp_file());
        std::fs::write(&empty, "").unwrap();
        for (cert, key) in [(&pem, &empty), (&empty, &pem)] {
            let error = acceptor(cert, key).map(|_| ()).unwrap_err().to_string();
            assert!(error.contains("cannot use the TLS file"), "{error}");
        }
        assert!(upstream_client(true, false, Some(&empty)).is_err());
    }
}
