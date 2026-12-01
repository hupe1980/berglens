//! The UI at /ui: hardened headers, exact-name file serving, and the redirect from /.
#![cfg(feature = "ui")]

mod support;

use berglens::server::{AppState, router};
use support::Lake;

#[tokio::test]
async fn ui_is_served_with_hardened_headers() {
    let lake = Lake::new().await;
    let app = router(AppState::new(&lake.config(None)).unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let r = client.get(format!("{base}/")).send().await.unwrap();
    assert_eq!(r.headers()["location"], "/ui/");
    let r = client.get(format!("{base}/ui/")).send().await.unwrap();
    assert_eq!(r.status(), 200);
    let csp = r.headers()["content-security-policy"]
        .to_str()
        .unwrap()
        .to_string();
    assert!(
        csp.contains("default-src 'self'")
            && csp.contains("script-src 'self'")
            && csp.contains("frame-ancestors 'none'"),
        "{csp}"
    );
    assert_eq!(r.headers()["x-content-type-options"], "nosniff");
    assert_eq!(r.headers()["referrer-policy"], "no-referrer");
    assert_eq!(
        client
            .get(format!("{base}/ui/..%2FCargo.toml"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
}

/// The Svelte sources never render data as markup.
#[test]
fn ui_sources_render_text_only() {
    fn walk(dir: &std::path::Path, out: &mut Vec<(String, String)>) {
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(&p, out);
            } else if matches!(
                p.extension().and_then(|x| x.to_str()),
                Some("svelte" | "ts")
            ) && !p.to_string_lossy().contains(".test.")
            {
                out.push((
                    p.display().to_string(),
                    std::fs::read_to_string(&p).unwrap(),
                ));
            }
        }
    }
    let mut files = Vec::new();
    walk(
        std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/ui/src")),
        &mut files,
    );
    assert!(!files.is_empty());
    for (path, text) in files {
        for bad in [
            "{@html",
            "innerHTML",
            "outerHTML",
            "insertAdjacentHTML",
            "document.write",
            "eval(",
            "localStorage",
            "document.cookie",
        ] {
            assert!(!text.contains(bad), "{path} uses {bad}");
        }
    }
}
