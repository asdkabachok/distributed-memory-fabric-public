use std::{fmt::Write, io, net::Ipv4Addr, path::PathBuf};

use anyhow::Result;
use axum::{
    Json, Router,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use tokio::net::TcpListener;

pub(crate) async fn run(socket: PathBuf, port: u16) -> Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    let authority = listener.local_addr()?.to_string();
    let mut token = [0; 16];
    getrandom::getrandom(&mut token).map_err(io::Error::other)?;
    let mut prefix = String::from("/");
    for byte in token {
        write!(&mut prefix, "{byte:02x}")?;
    }
    let app = Router::new()
        .route(
            &format!("{prefix}/"),
            get(|| async {
                asset(
                    "text/html; charset=utf-8",
                    include_str!("dashboard/index.html"),
                )
            }),
        )
        .route(
            &format!("{prefix}/app.css"),
            get(|| async { asset("text/css; charset=utf-8", include_str!("dashboard/app.css")) }),
        )
        .route(
            &format!("{prefix}/app.js"),
            get(|| async {
                asset(
                    "text/javascript; charset=utf-8",
                    include_str!("dashboard/app.js"),
                )
            }),
        )
        .route(&format!("{prefix}/api/status"), get(status))
        .with_state(socket)
        .layer(middleware::from_fn_with_state(
            authority.clone(),
            local_only,
        ));
    eprintln!("DMF dashboard: http://{authority}{prefix}/");
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

async fn local_only(State(authority): State<String>, request: Request, next: Next) -> Response {
    if request.headers().get_all(header::HOST).iter().count() != 1
        || request
            .headers()
            .get(header::HOST)
            .and_then(|host| host.to_str().ok())
            != Some(&authority)
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let mut response = next.run(request).await;
    response.headers_mut().extend(HeaderMap::from_iter([
        (header::CACHE_CONTROL, "no-store".parse().unwrap()),
        (header::REFERRER_POLICY, "no-referrer".parse().unwrap()),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff".parse().unwrap()),
        (
            header::CONTENT_SECURITY_POLICY,
            "default-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'"
                .parse()
                .unwrap(),
        ),
    ]));
    response
}

fn asset(content_type: &'static str, body: &'static str) -> impl IntoResponse {
    ([(header::CONTENT_TYPE, content_type)], body)
}

async fn status(State(socket): State<PathBuf>) -> Response {
    match crate::read_status(&socket).await {
        Ok(value) => Json(value).into_response(),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({ "error": "Node status unavailable" })),
        )
            .into_response(),
    }
}
