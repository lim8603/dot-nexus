//! Dual HTTP and HTTPS/WSS hub server listener (`axum` + `tokio-rustls` + `hyper-util`,
//! `ADR-002` §3, `TASK-004`).
//!
//! Supports graceful shutdown via `CancellationToken` and HTTP/1.1 WebSocket upgrades over both
//! plaintext loopback and TLS-encrypted LAN sockets.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
use hyper_util::service::TowerToHyperService;
use nexus_protocol::{DomainError, ErrorCode};
use rustls::ServerConfig;
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;

/// A hub listener bound to a TCP socket and ready to serve HTTP or HTTPS/WSS traffic.
pub struct BoundHubServer {
    listener: TcpListener,
    local_addr: SocketAddr,
    router: Router,
    tls: Option<Arc<ServerConfig>>,
}

impl BoundHubServer {
    /// Binds a TCP listener on `bind_host:port` for the given `axum` router and optional TLS config.
    pub async fn bind(
        bind_host: &str,
        port: u16,
        router: Router,
        tls: Option<Arc<ServerConfig>>,
    ) -> Result<Self, DomainError> {
        let addr_str = if bind_host.contains(':') && !bind_host.starts_with('[') {
            format!("[{bind_host}]:{port}")
        } else {
            format!("{bind_host}:{port}")
        };
        let listener = TcpListener::bind(&addr_str).await.map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Failed to bind hub TCP listener on '{addr_str}': {err}"),
            )
        })?;
        let local_addr = listener.local_addr().map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Failed to inspect bound hub TCP address: {err}"),
            )
        })?;

        Ok(Self {
            listener,
            local_addr,
            router,
            tls,
        })
    }

    /// Returns the actual bound local socket address (resolving ephemeral port `0`).
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Returns `true` when this server terminates TLS (`https://` / `wss://`).
    #[must_use]
    pub fn tls_enabled(&self) -> bool {
        self.tls.is_some()
    }

    /// Serves incoming connections until `shutdown` is cancelled, then drains cleanly.
    pub async fn serve_until(self, shutdown: CancellationToken) -> Result<(), DomainError> {
        match self.tls {
            None => {
                axum::serve(self.listener, self.router)
                    .with_graceful_shutdown(shutdown.cancelled_owned())
                    .await
                    .map_err(|err| {
                        DomainError::new(
                            ErrorCode::ErrInternal,
                            format!("Hub HTTP server terminated with error: {err}"),
                        )
                    })?;
                Ok(())
            }
            Some(server_config) => {
                serve_tls_loop(self.listener, self.router, server_config, shutdown).await
            }
        }
    }
}

async fn serve_tls_loop(
    listener: TcpListener,
    router: Router,
    server_config: Arc<ServerConfig>,
    shutdown: CancellationToken,
) -> Result<(), DomainError> {
    let acceptor = TlsAcceptor::from(server_config);
    let mut conns: JoinSet<()> = JoinSet::new();

    loop {
        tokio::select! {
            biased;

            () = shutdown.cancelled() => {
                break;
            }

            Some(_) = conns.join_next(), if !conns.is_empty() => {}

            accept_res = listener.accept() => {
                let (tcp_stream, peer_addr) = match accept_res {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::warn!(error = %err, "hub TLS TCP accept failed");
                        continue;
                    }
                };
                let _ = tcp_stream.set_nodelay(true);
                let acceptor_clone = acceptor.clone();
                let router_clone = router.clone();
                let conn_shutdown = shutdown.clone();

                conns.spawn(async move {
                    let tls_stream = match acceptor_clone.accept(tcp_stream).await {
                        Ok(stream) => stream,
                        Err(err) => {
                            tracing::debug!(peer = %peer_addr, error = %err, "TLS handshake failed");
                            return;
                        }
                    };
                    let io = TokioIo::new(tls_stream);
                    let service = TowerToHyperService::new(router_clone);
                    let builder = AutoConnBuilder::new(TokioExecutor::new());
                    let conn = builder.serve_connection_with_upgrades(io, service);
                    tokio::pin!(conn);

                    tokio::select! {
                        res = conn.as_mut() => {
                            if let Err(err) = res {
                                tracing::debug!(peer = %peer_addr, error = %err, "TLS HTTP connection closed with error");
                            }
                        }
                        () = conn_shutdown.cancelled() => {
                            conn.as_mut().graceful_shutdown();
                            let _ = tokio::time::timeout(
                                std::time::Duration::from_secs(2),
                                conn.as_mut(),
                            )
                            .await;
                        }
                    }
                });
            }
        }
    }

    // Give active connections a brief grace period to finish closing cleanly.
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while conns.join_next().await.is_some() {}
    })
    .await;
    conns.abort_all();

    Ok(())
}
