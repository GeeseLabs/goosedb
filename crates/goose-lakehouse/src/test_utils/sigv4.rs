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

/// Region and service that sign requests to `endpoint`.
pub fn signing_scope(
    endpoint: &str,
    region: Option<&str>,
    service: Option<&str>,
    credential_region: Option<&str>,
) -> exn::Result<(String, String), crate::IoError> {
    let scope = crate::sigv4::SigV4Scope {
        region: region.map(str::to_owned),
        service: service.map(str::to_owned),
    };
    let identity = crate::aws_credentials::AwsCredentials {
        access_key_id: "id".into(),
        secret_access_key: "test-value".into(),
        session_token: None,
        region: credential_region.map(str::to_owned),
    };
    let auth = crate::sigv4::SigV4Auth::with_static(&scope, endpoint, identity)?;
    Ok((auth.region, auth.service))
}

/// Checks Signature Version 4 headers as an AWS service does, from the received bytes.
#[derive(Clone)]
pub struct SigV4Verifier {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    pub region: String,
    pub service: String,
}

impl SigV4Verifier {
    /// Verifies an HTTP/1.1 request, given as its head, an empty line and its body.
    pub fn verify(&self, request: &str) -> Result<(), &'static str> {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        self.verify_for_host(&host, request)
    }

    pub fn verify_for_host(
        &self,
        host: &goose_ir::GlobalContext,
        request: &str,
    ) -> Result<(), &'static str> {
        let (head, body) = request.split_once("\r\n\r\n").ok_or("no head")?;
        let mut lines = head.lines();
        let mut start = lines.next().unwrap_or_default().split(' ');
        let method = start.next().unwrap_or_default();
        let target = start.next().ok_or("no target")?;
        let headers: std::collections::BTreeMap<String, &str> = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.to_ascii_lowercase(), value.trim()))
            .collect();
        let header = |name: &str| headers.get(name).copied().unwrap_or_default();

        let digest = reqsign_core::hash::hex_sha256(body.as_bytes());
        if header("x-amz-content-sha256") != digest {
            return Err("content hash");
        }
        if headers.get("x-amz-security-token").copied() != self.session_token.as_deref() {
            return Err("security token");
        }
        let time = header("x-amz-date");
        let sent = jiff::civil::DateTime::strptime("%Y%m%dT%H%M%SZ", time)
            .ok()
            .and_then(|time| jiff::tz::TimeZone::UTC.to_timestamp(time).ok())
            .ok_or("date")?;
        let now = host.now_unix_secs();
        if (sent.as_second() - now).abs() > 300 {
            return Err("clock skew");
        }

        let scope = format!(
            "{}/{}/{}/aws4_request",
            &time[..8],
            self.region,
            self.service
        );
        let rest = header("authorization")
            .strip_prefix(&format!(
                "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders=",
                self.access_key_id
            ))
            .ok_or("credential scope")?;
        let (signed, signature) = rest.split_once(", Signature=").ok_or("signature")?;
        let names: Vec<&str> = signed.split(';').collect();
        let required = ["host", "x-amz-content-sha256", "x-amz-date"];
        let token = self.session_token.as_ref().map(|_| "x-amz-security-token");
        if !names.is_sorted() || !required.iter().chain(&token).all(|n| names.contains(n)) {
            return Err("signed headers");
        }

        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let mut path_escaped = String::new();
        for byte in path.bytes() {
            if byte.is_ascii_alphanumeric() || b"-_.~/".contains(&byte) {
                path_escaped.push(byte as char);
            } else {
                path_escaped.push_str(&format!("%{byte:02X}"));
            }
        }
        let mut pairs: Vec<&str> = query.split('&').filter(|p| !p.is_empty()).collect();
        pairs.sort_unstable();
        let canonical_headers: String = names
            .iter()
            .map(|name| format!("{name}:{}\n", header(name)))
            .collect();
        let canonical = format!(
            "{method}\n{path_escaped}\n{}\n{canonical_headers}\n{signed}\n{digest}",
            pairs.join("&")
        );
        let text = format!(
            "AWS4-HMAC-SHA256\n{time}\n{scope}\n{}",
            reqsign_core::hash::hex_sha256(canonical.as_bytes())
        );
        let mut key = format!("AWS4{}", self.secret_access_key).into_bytes();
        for part in scope.split('/') {
            key = reqsign_core::hash::hmac_sha256(&key, part.as_bytes());
        }
        if reqsign_core::hash::hex_hmac_sha256(&key, text.as_bytes()) != signature {
            return Err("signature");
        }
        Ok(())
    }
}
