//! TLS for `stomps://` and `wss://` connections, on `rustls`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::crypto::{
    CryptoProvider, aws_lc_rs, verify_tls12_signature, verify_tls13_signature,
};
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use tokio_rustls::rustls::{
    AlertDescription, ClientConfig, DigitallySignedStruct, Error as RustlsError, RootCertStore,
    SignatureScheme,
};

use crate::connection::ConnError;
use crate::transport::BoxedStream;

/// TLS settings for a `stomps://` or `wss://` connection.
///
/// The defaults suit a broker whose certificate is signed by an authority
/// the operating system trusts: nothing needs setting, and
/// [`Connection::connect_url`](crate::Connection::connect_url) can be called
/// without a `TlsOptions` at all.
///
/// The system trust store is always consulted. The `SSL_CERT_FILE` and
/// `SSL_CERT_DIR` environment variables, if set, take its place.
///
/// Files named here are read once, when connecting. Reconnects reuse what was
/// read, so a renewed certificate is picked up by a new `Connection`.
///
/// # Example
///
/// ```no_run
/// use iridium_stomp::{ConnectOptions, Connection, TlsOptions};
///
/// # async fn example() -> Result<(), iridium_stomp::ConnError> {
/// let tls = TlsOptions::new()
///     .ca_file("/etc/ssl/corp-ca.pem")
///     .client_cert("client.pem", "client.key");
///
/// let conn = Connection::connect_url(
///     "stomps://broker.example.com:61614",
///     "user",
///     "passcode",
///     Connection::DEFAULT_HEARTBEAT,
///     ConnectOptions::new().tls(tls),
/// ).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Default)]
pub struct TlsOptions {
    ca_files: Vec<PathBuf>,
    server_name: Option<String>,
    client_cert: Option<(PathBuf, PathBuf)>,
    accept_invalid_certs: bool,
}

impl TlsOptions {
    /// Create a `TlsOptions` with the default settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Trust the certificate authorities in this PEM file, as well as the
    /// system's (builder style). May be called more than once.
    ///
    /// This is for the authority that signed the broker's certificate. A
    /// self-signed certificate can be given directly only if it is not itself
    /// marked as an authority, which `openssl req -x509` does by default.
    pub fn ca_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.ca_files.push(path.into());
        self
    }

    /// Expect the broker's certificate to be for this name, instead of the
    /// host in the URL (builder style).
    ///
    /// For a broker reached by an address its certificate does not cover,
    /// such as through a port forward. The name is also sent to the broker as
    /// SNI, unless it is an IP address.
    pub fn server_name(mut self, name: impl Into<String>) -> Self {
        self.server_name = Some(name.into());
        self
    }

    /// Present a client certificate, for brokers that require mutual TLS
    /// (builder style).
    ///
    /// Both files are PEM. `cert` holds the certificate followed by any
    /// intermediates; `key` holds its private key, unencrypted.
    pub fn client_cert(mut self, cert: impl Into<PathBuf>, key: impl Into<PathBuf>) -> Self {
        self.client_cert = Some((cert.into(), key.into()));
        self
    }

    /// Accept any certificate the broker presents (builder style).
    ///
    /// **This removes the protection TLS gives against an impostor.** The
    /// connection is encrypted, but to whoever answered: anyone on the
    /// network path can read the passcode and every message. It is for
    /// development against a throwaway broker; otherwise use
    /// [`ca_file`](Self::ca_file). A warning is logged for each `Connection`
    /// made with it.
    pub fn danger_accept_invalid_certs(mut self, accept: bool) -> Self {
        self.accept_invalid_certs = accept;
        self
    }
}

/// `TlsOptions` made ready to use: files read, trust decided.
pub(crate) struct TlsClient {
    connector: TlsConnector,
    server_name: ServerName<'static>,
}

impl TlsClient {
    /// Read the files `options` names and settle what to trust. `host` is the
    /// broker's host from the URL.
    pub(crate) async fn new(options: TlsOptions, host: &str) -> Result<Self, ConnError> {
        let name = options.server_name.as_deref().unwrap_or(host).to_string();
        let server_name = ServerName::try_from(name)
            .map_err(|_| ConnError::Tls("the server name is not a valid DNS name or IP".into()))?;
        // Reading the trust store is file I/O, and on some systems slow. On a
        // thread of its own rather than `spawn_blocking`: the runtime waits
        // for those when it shuts down, so a read that never returns would
        // keep the process from exiting after `connect_timeout` gave up on it.
        let (tx, rx) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name("stomp-tls-setup".into())
            .spawn(move || {
                let _ = tx.send(client_config(&options));
            })?;
        let config = rx
            .await
            .map_err(|_| ConnError::Tls("could not prepare TLS".into()))??;
        Ok(TlsClient {
            connector: TlsConnector::from(Arc::new(config)),
            server_name,
        })
    }

    pub(crate) async fn handshake(
        &self,
        stream: BoxedStream,
    ) -> Result<TlsStream<BoxedStream>, ConnError> {
        let stream = self
            .connector
            .connect(self.server_name.clone(), stream)
            .await?;
        // The broker has a say in both, and an older one settles for less
        // than we offer without any other sign of it.
        let (_, session) = stream.get_ref();
        tracing::info!(
            version = ?session.protocol_version(),
            key_exchange = ?session.negotiated_key_exchange_group().map(|group| group.name()),
            "TLS established",
        );
        Ok(stream)
    }
}

fn client_config(options: &TlsOptions) -> Result<ClientConfig, ConnError> {
    // The application's choice of provider, if it installed one.
    let provider = CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(aws_lc_rs::default_provider()));
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| ConnError::Tls(e.to_string()))?;

    let builder = if options.accept_invalid_certs {
        tracing::warn!("TLS certificate verification is disabled; the broker is not authenticated");
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAnyCert(provider)))
    } else {
        builder.with_root_certificates(trusted_roots(&options.ca_files)?)
    };

    match &options.client_cert {
        Some((cert, key)) => {
            let chain = read_certs(cert)?;
            let key_der = PrivateKeyDer::from_pem_file(key).map_err(|e| unreadable(key, e))?;
            builder
                .with_client_auth_cert(chain, key_der)
                .map_err(|e| ConnError::Tls(format!("client certificate {}: {e}", cert.display())))
        }
        None => Ok(builder.with_no_client_auth()),
    }
}

fn trusted_roots(ca_files: &[PathBuf]) -> Result<RootCertStore, ConnError> {
    let mut roots = RootCertStore::empty();
    for path in ca_files {
        for cert in read_certs(path)? {
            roots
                .add(cert)
                .map_err(|e| ConnError::Tls(format!("{}: {e}", path.display())))?;
        }
    }

    let system = rustls_native_certs::load_native_certs();
    for error in &system.errors {
        tracing::warn!(%error, "could not read part of the system trust store");
    }
    // System stores hold the odd certificate too old to parse; skip those.
    roots.add_parsable_certificates(system.certs);

    if roots.is_empty() {
        return Err(ConnError::Tls(
            "no trusted certificate authorities: the system trust store is empty and no CA file was given"
                .into(),
        ));
    }
    Ok(roots)
}

/// Every certificate in a PEM file. A file without one is an error: it was
/// named for a reason, and would otherwise fail much later as distrust.
fn read_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, ConnError> {
    let certs = CertificateDer::pem_file_iter(path)
        .and_then(|certs| certs.collect::<Result<Vec<_>, _>>())
        .map_err(|e| unreadable(path, e))?;
    if certs.is_empty() {
        return Err(ConnError::Tls(format!(
            "{}: no certificate in the file",
            path.display()
        )));
    }
    Ok(certs)
}

fn unreadable(path: &Path, error: impl std::fmt::Display) -> ConnError {
    ConnError::Tls(format!("{}: {error}", path.display()))
}

/// Turn an I/O error that is really a refused certificate, the broker's or
/// ours, into `ConnError::Tls`. Trying again would present the same
/// certificates, so unlike other I/O errors it is not worth a retry.
///
/// Applied to the whole connection attempt, not only the TLS handshake: under
/// TLS 1.3 the client's side of the handshake is over before the broker has
/// judged the client certificate, so a refusal arrives on the first read.
pub(crate) fn surface_refused_cert(error: ConnError) -> ConnError {
    let ConnError::Io(io) = &error else {
        return error;
    };
    match io.get_ref().and_then(|e| e.downcast_ref::<RustlsError>()) {
        Some(e @ RustlsError::InvalidCertificate(_)) => {
            ConnError::Tls(format!("the broker's certificate was not accepted: {e}"))
        }
        Some(RustlsError::AlertReceived(alert)) if is_cert_refusal(*alert) => ConnError::Tls(
            format!("the broker did not accept the client certificate, or requires one: {alert:?}"),
        ),
        _ => error,
    }
}

fn is_cert_refusal(alert: AlertDescription) -> bool {
    matches!(
        alert,
        AlertDescription::CertificateRequired
            | AlertDescription::NoCertificate
            | AlertDescription::BadCertificate
            | AlertDescription::UnsupportedCertificate
            | AlertDescription::CertificateRevoked
            | AlertDescription::CertificateExpired
            | AlertDescription::CertificateUnknown
            | AlertDescription::UnknownCA
            | AlertDescription::AccessDenied
    )
}

/// Trusts whatever certificate it is shown. The handshake signatures are
/// still checked, so the peer does hold the key for what it presented.
#[derive(Debug)]
struct AcceptAnyCert(Arc<CryptoProvider>);

impl ServerCertVerifier for AcceptAnyCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}
