use std::env;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

fn collect_files(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) {
    println!("cargo:rerun-if-changed={}", dir.display());
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_files(root, &path, out);
        } else if path.is_file() {
            if path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with('.') || n.contains(' '))
            {
                continue;
            }
            println!("cargo:rerun-if-changed={}", path.display());
            if let Ok(rel) = path.strip_prefix(root) {
                let rel_str = rel.to_string_lossy().replace('\\', "/");
                out.push((rel_str, path));
            }
        }
    }
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn mime_for(path: &str) -> &'static str {
    match path
        .rsplit('.')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase()
        .as_str()
    {
        "html" | "htm" => "text/html; charset=utf-8",
        "js" | "mjs" => "application/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" | "map" => "application/json; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        "woff" => "font/woff",
        "ttf" => "font/ttf",
        "txt" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let ui_dir = manifest_dir.join("ui-assets");
    println!("cargo:rerun-if-changed={}", ui_dir.display());

    let mut files = Vec::new();
    if ui_dir.is_dir() {
        collect_files(&ui_dir, &ui_dir, &mut files);
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let dest = out_dir.join("ui_assets.rs");
    let mut f = fs::File::create(&dest).expect("create ui_assets.rs");

    writeln!(f, "pub struct EmbeddedUiAsset {{").unwrap();
    writeln!(f, "    pub path: &'static str,").unwrap();
    writeln!(f, "    pub mime: &'static str,").unwrap();
    writeln!(f, "    pub immutable: bool,").unwrap();
    writeln!(f, "    pub etag: &'static str,").unwrap();
    writeln!(f, "    pub bytes: &'static [u8],").unwrap();
    writeln!(f, "}}").unwrap();
    writeln!(f, "pub static UI_ASSETS: &[EmbeddedUiAsset] = &[").unwrap();
    for (rel, abs) in &files {
        let abs_str = abs.to_string_lossy();
        let mime = mime_for(rel);
        let immutable = rel.starts_with("assets/");
        let data = fs::read(abs).unwrap_or_default();
        let etag = format!("\"{:016x}\"", fnv1a_64(&data));
        writeln!(
            f,
            "    EmbeddedUiAsset {{ path: {rel:?}, mime: {mime:?}, immutable: {immutable}, etag: {etag:?}, bytes: include_bytes!({abs_str:?}) }},"
        )
        .unwrap();
    }
    writeln!(f, "];").unwrap();
}
