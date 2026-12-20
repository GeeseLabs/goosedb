# Copyright 2026 GooseDB Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Minimal SigV4 S3 helper for bucket bootstrap and verification reads."""
import datetime
import hashlib
import hmac
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request


def request(method, endpoint, path):
    parsed = urllib.parse.urlparse(endpoint)
    ak = os.environ["AWS_ACCESS_KEY_ID"]
    sk = os.environ["AWS_SECRET_ACCESS_KEY"]
    region = os.environ.get("AWS_REGION", "us-east-1")
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(b"").hexdigest()
    hdrs = {
        "host": parsed.netloc,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    signed = ";".join(sorted(hdrs))
    canon_hdrs = "".join(f"{k}:{hdrs[k]}\n" for k in sorted(hdrs))
    canon_path = urllib.parse.quote(path, safe="/-_.~")
    canon_req = f"{method}\n{canon_path}\n\n{canon_hdrs}\n{signed}\n{payload_hash}"
    scope = f"{date_stamp}/{region}/s3/aws4_request"
    sts = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashlib.sha256(canon_req.encode()).hexdigest()}"

    def sign(key, msg):
        return hmac.new(key, msg.encode(), hashlib.sha256).digest()

    k_sig = sign(sign(sign(sign(("AWS4" + sk).encode(), date_stamp), region), "s3"), "aws4_request")
    sig = hmac.new(k_sig, sts.encode(), hashlib.sha256).hexdigest()
    req_hdrs = {k: v for k, v in hdrs.items() if k != "host"}
    req_hdrs["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={signed}, Signature={sig}"
    )
    req = urllib.request.Request(
        endpoint.rstrip("/") + canon_path,
        data=b"" if method == "PUT" else None,
        headers=req_hdrs,
        method=method,
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        return resp.status, resp.read()


def main():
    cmd = sys.argv[1]
    if cmd == "mkbucket":
        endpoint, bucket = sys.argv[2], sys.argv[3]
        for _ in range(60):
            try:
                request("PUT", endpoint, f"/{bucket}")
                return
            except urllib.error.HTTPError as err:
                if err.code == 409:
                    return
            except OSError:
                pass
            time.sleep(1)
        raise SystemExit(f"timed out creating bucket {bucket} at {endpoint}")
    if cmd == "cat":
        endpoint, bucket, key = sys.argv[2], sys.argv[3], sys.argv[4]
        _, data = request("GET", endpoint, f"/{bucket}/{key.lstrip('/')}")
        sys.stdout.buffer.write(data)
        return
    raise SystemExit(f"unknown command: {cmd}")


if __name__ == "__main__":
    main()
