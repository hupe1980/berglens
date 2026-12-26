//! Embeds the built UI (`ui/dist`) when the `ui` feature is on.
//!
//! Without a bundle, a build that ships (`BERGLENS_REQUIRE_UI=1`: release workflow, image)
//! fails; any other build warns and serves a page saying how to build it, so CI stays Node-free.
//! Without the feature there is no `/ui` at all.

use std::path::Path;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    if std::env::var_os("CARGO_FEATURE_UI").is_none() {
        return;
    }
    println!("cargo:rerun-if-changed=ui/dist");
    println!("cargo:rerun-if-env-changed=BERGLENS_REQUIRE_UI");

    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let dist = root.join("ui/dist");
    let mut files: Vec<String> = std::fs::read_dir(&dist)
        .map(|entries| {
            entries
                .flatten()
                .filter(|e| e.path().is_file())
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|name| !name.ends_with(".map"))
                .collect()
        })
        .unwrap_or_default();
    files.sort();

    if files.is_empty() {
        let how = "build it first (`just ui`), or build without it \
                   (`--no-default-features`)";
        if std::env::var_os("BERGLENS_REQUIRE_UI").is_some_and(|v| v == "1") {
            panic!("the `ui` feature is on and ui/dist is empty: {how}");
        }
        println!("cargo:warning=the UI is not built, so /ui explains how: {how}");
    }

    let mut src = String::from(
        "/// The built UI, as (file name, bytes). Empty when it was not built.\n\
         pub static BUNDLE: &[(&str, &[u8])] = &[\n",
    );
    for file in &files {
        src.push_str(&format!(
            "    ({file:?}, include_bytes!({:?})),\n",
            dist.join(file).display().to_string()
        ));
    }
    src.push_str("];\n");

    let out = Path::new(&std::env::var("OUT_DIR").expect("OUT_DIR")).join("ui_bundle.rs");
    std::fs::write(out, src).expect("write the UI bundle");
}
