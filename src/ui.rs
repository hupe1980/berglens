//! The UI at `/ui`: `ui/dist`, embedded at compile time and served publicly.
//!
//! It holds no authority: every request it makes carries the signed-in caller's credential and is
//! authorized like any client's. Its files get their own CSP (this origin only, never framed); API
//! responses keep `default-src 'none'`. A file is served by its exact name or not at all.

use axum::Router;
use axum::extract::Path;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;

mod bundle {
    include!(concat!(env!("OUT_DIR"), "/ui_bundle.rs"));
}

/// What the UI may load and where it may send: this origin, and nothing else.
pub const CONTENT_SECURITY_POLICY: &str = "default-src 'self'; script-src 'self'; \
     style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; font-src 'self'; \
     object-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

/// Shown by a build compiled while `ui/dist` was empty. A build that ships refuses to compile instead
/// (`BERGLENS_REQUIRE_UI=1`, see `build.rs`).
const NOT_BUILT: &str = "<!doctype html><meta charset=utf-8><title>berglens</title>\
<body style=\"font:15px/1.5 -apple-system,system-ui,sans-serif;max-width:36rem;margin:15vh auto;padding:0 1rem\">\
<h1 style=\"font-weight:600\">The UI is not built</h1>\
<p>This binary was compiled without it. Build it, then rebuild the server:</p>\
<pre style=\"background:#f2f2f7;padding:12px;border-radius:8px\">just ui\ncargo build</pre></body>";

/// The `/ui` routes.
pub fn routes<S: Clone + Send + Sync + 'static>() -> Router<S> {
    Router::new()
        .route(
            "/",
            get(|| async { axum::response::Redirect::temporary("/ui/") }),
        )
        .route("/ui", get(index))
        .route("/ui/", get(index))
        .route("/ui/{file}", get(file))
}

async fn index() -> Response {
    match find("index.html") {
        Some(bytes) => serve("index.html", bytes),
        None => serve("index.html", NOT_BUILT.as_bytes()),
    }
}

async fn file(Path(name): Path<String>) -> Response {
    match find(&name) {
        Some(bytes) => serve(&name, bytes),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

fn find(name: &str) -> Option<&'static [u8]> {
    bundle::BUNDLE
        .iter()
        .find(|(file, _)| *file == name)
        .map(|(_, bytes)| *bytes)
}

fn serve(name: &str, bytes: &'static [u8]) -> Response {
    (
        [
            (
                header::CONTENT_SECURITY_POLICY,
                HeaderValue::from_static(CONTENT_SECURITY_POLICY),
            ),
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static(content_type(name)),
            ),
            (
                header::CACHE_CONTROL,
                HeaderValue::from_static(cache_control(name)),
            ),
            (
                header::X_CONTENT_TYPE_OPTIONS,
                HeaderValue::from_static("nosniff"),
            ),
            (
                header::REFERRER_POLICY,
                HeaderValue::from_static("no-referrer"),
            ),
        ],
        bytes,
    )
        .into_response()
}

/// `index.html` is revalidated every time, so it always names the current build's files. Every other
/// file carries a content hash in its name — a new build has new names — so it can be cached for good,
/// and a browser holding an old one can never mix it into a new UI after an upgrade.
fn cache_control(name: &str) -> &'static str {
    if name == "index.html" {
        "no-cache"
    } else {
        "public, max-age=31536000, immutable"
    }
}

fn content_type(name: &str) -> &'static str {
    match name.rsplit('.').next() {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("json") => "application/json",
        Some("woff2") => "font/woff2",
        _ => "application/octet-stream",
    }
}

/// `</tag` in any letter case becomes `<\/tag`, which neither HTML nor JS/CSS reads as an end tag.
fn escape_end_tag(text: &str, tag: &str) -> String {
    let lower = text.to_ascii_lowercase();
    let mut out = String::with_capacity(text.len());
    let mut last = 0;
    for (at, _) in lower.match_indices(tag) {
        out.push_str(&text[last..at]);
        out.push_str("<\\/");
        last = at + 2;
    }
    out.push_str(&text[last..]);
    out
}

/// The MCP app view (`ui://berglens/answer`) as one self-contained HTML page — `view.js` and
/// `view.css` inlined, since hosts allow the view no network — or `None` when the UI is not built.
pub fn app_view() -> Option<String> {
    let js = std::str::from_utf8(find("view.js")?).ok()?;
    let css = std::str::from_utf8(find("view.css")?).ok()?;
    // Inline text must not end its own element — in any letter case.
    let js = escape_end_tag(js, "</script");
    let css = escape_end_tag(css, "</style");
    let version = env!("CARGO_PKG_VERSION");
    Some(format!(
        "<!doctype html><html lang=\"en\" data-version=\"{version}\"><head><meta charset=\"utf-8\">\
<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\
<title>berglens</title><style>{css}</style></head><body><div id=\"app\"></div>\
<script>{js}</script></body></html>"
    ))
}

#[cfg(test)]
mod tests {
    #[test]
    fn end_tags_are_escaped_in_any_case() {
        assert_eq!(
            super::escape_end_tag("a</script>b</SCRIPT x>", "</script"),
            "a<\\/script>b<\\/SCRIPT x>"
        );
        assert_eq!(super::escape_end_tag("no tag", "</script"), "no tag");
    }
}
