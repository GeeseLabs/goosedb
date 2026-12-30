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
use std::process::Command;

// Build scripts have no runtime dependencies. Reuse the same host boundary.
#[path = "src/global.rs"]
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

fn watch_git_refs(repo_root: &Path) {
    let Some(git_dir) = resolve_git_dir(repo_root) else {
        return;
    };
    let head_path = git_dir.join("HEAD");
    if head_path.exists() {
        println!("cargo:rerun-if-changed={}", head_path.display());
    }
    if let Ok(head) = fs::read_to_string(&head_path)
        && let Some(ref_name) = head.trim().strip_prefix("ref:")
    {
        let ref_name = ref_name.trim();
        let common_dir = resolve_common_git_dir(&git_dir);
        let loose = common_dir.join(ref_name);
        if loose.exists() {
            println!("cargo:rerun-if-changed={}", loose.display());
        } else {
            let packed = common_dir.join("packed-refs");
            if packed.exists() {
                println!("cargo:rerun-if-changed={}", packed.display());
            }
        }
    }
}

fn git_sha_from_command(repo_root: &Path) -> Option<String> {
    let output = Command::new("git")
        .args(["rev-parse", "--short=12", "HEAD"])
        .current_dir(repo_root)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let sha = String::from_utf8(output.stdout).ok()?;
    let sha = sha.trim();
    if sha.len() < 7 || !sha.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let dirty = Command::new("git")
        .args(["status", "--porcelain", "--untracked-files=no"])
        .current_dir(repo_root)
        .output()
        .ok()
        .is_some_and(|out| out.status.success() && !out.stdout.is_empty());
    if dirty {
        Some(format!("{sha}-dirty"))
    } else {
        Some(sha.to_string())
    }
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src/global.rs");
    println!("cargo:rerun-if-env-changed=GOOSE_GIT_SHA");
    let host = global::GlobalContext::builder_from_host().build();
    let repo_root = host
        .env_var_os("CARGO_MANIFEST_DIR")
        .map(PathBuf::from)
        .and_then(|dir| dir.parent()?.parent().map(Path::to_path_buf));
    if let Some(root) = repo_root.as_deref() {
        watch_git_refs(root);
    }
    let git_sha = host
        .env_var("GOOSE_GIT_SHA")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| repo_root.as_deref().and_then(git_sha_from_command))
        .unwrap_or_else(|| "unknown".to_string());
    println!("cargo:rustc-env=GOOSE_GIT_SHA={git_sha}");
}
