//! The HTTP requests of a `wasm` task. The component asks for them through
//! `wasi:http` and vetflow makes them, only to the hosts that the task allows, so
//! the component never opens a connection or looks up a name.

use std::sync::Arc;
use std::time::Duration;

use hyper::Request;
use hyper::client::conn::http1;
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use wasmtime_wasi::runtime::{AbortOnDropJoinHandle, spawn};
use wasmtime_wasi_http::bindings::http::types::ErrorCode;
use wasmtime_wasi_http::body::HyperOutgoingBody;
use wasmtime_wasi_http::io::TokioIo;
use wasmtime_wasi_http::types::{
    HostFutureIncomingResponse, IncomingResponse, OutgoingRequestConfig,
};
use wasmtime_wasi_http::{HttpResult, hyper_request_error};

use http_body_util::BodyExt as _;

use crate::{Allow, Logger};

/// Makes the requests that `allow` allows and says in the log which ones it does not.
pub(crate) struct Requests {
    pub allow: Allow,
    pub logger: Logger,
}

impl Requests {
    pub fn send(
        &self,
        request: Request<HyperOutgoingBody>,
        config: OutgoingRequestConfig,
    ) -> HttpResult<HostFutureIncomingResponse> {
        let uri = request.uri();
        let name = uri.host().ok_or(ErrorCode::HttpRequestUriInvalid)?;
        let default_port = if config.use_tls { 443 } else { 80 };
        let address = format!("{name}:{}", uri.port_u16().unwrap_or(default_port));
        let listed = |host: &String| host.eq_ignore_ascii_case(&address);
        if !self.allow.network && !self.allow.hosts.iter().any(listed) {
            self.logger.log(format!(
                "refused a request to {address}, which the task does not allow"
            ));
            return Err(ErrorCode::HttpRequestDenied.into());
        }
        let name = name.trim_matches(['[', ']']).to_string();
        let logger = self.logger.clone();
        let response =
            spawn(async move { Ok(send(request, &name, &address, config, &logger).await) });
        Ok(HostFutureIncomingResponse::pending(response))
    }
}

async fn send(
    mut request: Request<HyperOutgoingBody>,
    name: &str,
    address: &str,
    config: OutgoingRequestConfig,
    logger: &Logger,
) -> Result<IncomingResponse, ErrorCode> {
    // The component only gets a code, and the log says what happened.
    let explained = |code, err: std::io::Error| {
        logger.log(format!("cannot connect to {address}: {err}"));
        code
    };
    let connect = async {
        let stream = TcpStream::connect(address)
            .await
            .map_err(|err| explained(ErrorCode::ConnectionRefused, err))?;
        if !config.use_tls {
            return start(stream).await;
        }
        let tls = crate::tls::client().map_err(|err| ErrorCode::InternalError(Some(err)))?;
        let name =
            ServerName::try_from(name.to_string()).map_err(|_| ErrorCode::HttpRequestUriInvalid)?;
        let stream = TlsConnector::from(Arc::new(tls))
            .connect(name, stream)
            .await
            .map_err(|err| explained(ErrorCode::TlsProtocolError, err))?;
        start(stream).await
    };
    let (mut sender, connection) = within(config.connect_timeout, connect)
        .await
        .ok_or(ErrorCode::ConnectionTimeout)??;

    // The host goes in its header, which `wasi:http` has already written, and here only
    // the path is left.
    let path = request
        .uri()
        .path_and_query()
        .map_or("/", |path| path.as_str());
    let path = path.parse().map_err(|_| ErrorCode::HttpRequestUriInvalid)?;
    *request.uri_mut() = path;
    let response = within(config.first_byte_timeout, sender.send_request(request))
        .await
        .ok_or(ErrorCode::ConnectionReadTimeout)?
        .map_err(hyper_request_error)?;
    Ok(IncomingResponse {
        resp: response.map(|body| body.map_err(hyper_request_error).boxed()),
        worker: Some(connection),
        between_bytes_timeout: config.between_bytes_timeout,
    })
}

type Sender = http1::SendRequest<HyperOutgoingBody>;

/// Speaks HTTP over a connection, which goes on while the second value is kept.
async fn start(
    stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
) -> Result<(Sender, AbortOnDropJoinHandle<()>), ErrorCode> {
    let (sender, connection) = http1::handshake(TokioIo::new(stream))
        .await
        .map_err(hyper_request_error)?;
    // An error of the connection also reaches whoever reads the response.
    let connection = spawn(async move { drop(connection.await) });
    Ok((sender, connection))
}

async fn within<T>(limit: Duration, work: impl Future<Output = T>) -> Option<T> {
    tokio::time::timeout(limit, work).await.ok()
}
