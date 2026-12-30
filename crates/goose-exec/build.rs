// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::fs;
use std::path::Path;
use std::path::PathBuf;

// Build scripts have no runtime dependencies. Reuse the same host boundary.
#[path = "../goose-common/src/global.rs"]
pub mod global;

fn resolve_git_dir(repo_root: &Path) -> Option<PathBuf> {
    let dot_git = repo_root.join(".git");
    if dot_git.is_dir() {
        return Some(dot_git);
    }
    let text = fs::read_to_string(&dot_git).ok()?;
    let rel = text.trim().strip_prefix("gitdir:")?.trim();
    let path = PathBuf::from(rel);
    if path.is_absolute() {
        Some(path)
    } else {
        Some(repo_root.join(path))
    }
}

fn resolve_common_git_dir(git_dir: &Path) -> PathBuf {
    let commondir = git_dir.join("commondir");
    if let Ok(rel) = fs::read_to_string(&commondir) {
        let rel = rel.trim();
        if !rel.is_empty() {
            let path = PathBuf::from(rel);
            return if path.is_absolute() {
                path
            } else {
                git_dir.join(path)
            };
        }
    }
    git_dir.to_path_buf()
}

fn read_packed_ref(common_dir: &Path, ref_name: &str) -> Option<String> {
    let packed = fs::read_to_string(common_dir.join("packed-refs")).ok()?;
    for line in packed.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('^') {
            continue;
        }
        let mut parts = line.split_whitespace();
        if let (Some(sha), Some(name)) = (parts.next(), parts.next())
            && name == ref_name
        {
            return Some(sha.to_string());
        }
    }
    None
}

fn read_head_commit(repo_root: &Path) -> Option<String> {
    let git_dir = resolve_git_dir(repo_root)?;
    let head_path = git_dir.join("HEAD");
    println!("cargo:rerun-if-changed={}", head_path.display());
    let head = fs::read_to_string(&head_path).ok()?;
    let head = head.trim();
    let sha = if let Some(ref_name) = head.strip_prefix("ref:") {
        let ref_name = ref_name.trim();
        let common_dir = resolve_common_git_dir(&git_dir);
        let loose = common_dir.join(ref_name);
        if loose.exists() {
            println!("cargo:rerun-if-changed={}", loose.display());
            fs::read_to_string(&loose).ok()?.trim().to_string()
        } else {
            let packed = common_dir.join("packed-refs");
            if packed.exists() {
                println!("cargo:rerun-if-changed={}", packed.display());
            }
            read_packed_ref(&common_dir, ref_name)?
        }
    } else {
        head.to_string()
    };
    let short: String = sha.chars().take(8).collect();
    if short.len() >= 7 && short.chars().all(|c| c.is_ascii_hexdigit()) {
        Some(short)
    } else {
        None
    }
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=../goose-common/src/global.rs");
    println!("cargo:rerun-if-env-changed=GOOSE_BUILD_COMMIT");
    let host = global::GlobalContext::builder_from_host().build();
    let commit = host
        .env_var("GOOSE_BUILD_COMMIT")
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            let manifest_dir = PathBuf::from(host.env_var_os("CARGO_MANIFEST_DIR")?);
            let repo_root = manifest_dir.parent()?.parent()?;
            read_head_commit(repo_root)
        })
        .unwrap_or_else(|| "unknown".to_string());
    println!("cargo:rustc-env=GOOSE_BUILD_COMMIT={commit}");
}
