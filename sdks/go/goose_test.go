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

package goose

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestExactRowsAndCancellation(t *testing.T) {
	cancelled := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture" {
			t.Error("missing bearer")
		}
		w.Header().Set("X-Goose-Coordinator-Id", "one")
		if strings.HasSuffix(r.URL.Path, "/results") {
			if r.Header.Get("X-Goose-Coordinator-Id") != "one" || r.Header.Get("Accept") != "application/x-ndjson" {
				t.Error("missing affinity or Accept")
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			fmt.Fprintln(w, `{"v":9223372036854775807,"v_2":"18446744073709551615","d":1.2300}`)
			return
		}
		state := "SUCCEEDED"
		if r.Method == "POST" {
			var q struct {
				SQL    string
				Mode   string  `json:"stage_execution_mode"`
				Key    string  `json:"idempotency_key"`
				Limits *Limits `json:"limits"`
			}
			if err := json.NewDecoder(r.Body).Decode(&q); err != nil || len(q.Key) != 36 {
				t.Error("invalid submit")
			}
			if q.SQL == "invalid" {
				w.WriteHeader(400)
				fmt.Fprint(w, `{"error":{"code":"invalid_sql","message":"unknown mode","retryable":false}}`)
				return
			}
			if q.SQL == "busy" {
				w.WriteHeader(429)
				fmt.Fprint(w, `{"error":{"code":"quota_exceeded","message":"try later","retryable":true}}`)
				return
			}
			if q.SQL == "wait" {
				if q.Mode != "interactive" {
					t.Error("missing interactive mode")
				}
				if q.Limits == nil || q.Limits.TimeoutMs != 5000 || q.Limits.MemoryLimit != 1048576 || q.Limits.MaxScanBytes != 2097152 || q.Limits.MaxInflightReads != 4 {
					t.Errorf("unexpected limits: %+v", q.Limits)
				}
			}
			if q.SQL == "running" || q.SQL == "wait" {
				state = "RUNNING"
			}
		}
		if r.Method == "GET" && r.URL.Query().Get("wait_ms") != "5000" {
			t.Error("missing long poll")
		}
		if r.Method == "DELETE" {
			state = "CANCELLED"
			select {
			case cancelled <- struct{}{}:
			default:
			}
		}
		fmt.Fprintf(w, `{"state":"%s","job_id":"job_7","schema":[{"name":"v","data_type":"INT64"},{"name":"v","data_type":"UINT64"},{"name":"d","data_type":"DECIMAL(9,4)"}]}`, state)
	}))
	defer srv.Close()
	c, err := Connect(srv.URL, WithToken("fixture"))
	if err != nil {
		t.Fatal(err)
	}
	rows, err := c.Query(context.Background(), "select")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal(rows.Err())
	}
	v := rows.Row()
	if v["v"] != int64(9223372036854775807) || v["v_2"] != uint64(18446744073709551615) || v["d"] != "1.2300" {
		t.Fatal(v)
	}
	job, err := c.Submit(context.Background(), "wait",
		WithStageExecutionMode("interactive"),
		WithLimits(Limits{TimeoutMs: 5000, MemoryLimit: 1048576, MaxScanBytes: 2097152, MaxInflightReads: 4}))
	if err != nil {
		t.Fatal(err)
	}
	if job.ID() != "job_7" {
		t.Fatalf("unexpected job ID %q", job.ID())
	}
	if err = job.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Submit(context.Background(), "invalid"); err == nil || !strings.Contains(err.Error(), "400 [invalid_sql]: unknown mode") {
		t.Fatal(err)
	} else {
		var ge *Error
		if !errors.As(err, &ge) || ge.Retryable {
			t.Fatalf("expected non-retryable *Error, got %+v", ge)
		}
	}
	if _, err = c.Submit(context.Background(), "busy"); err == nil {
		t.Fatal("expected 429 error")
	} else {
		var ge *Error
		if !errors.As(err, &ge) || ge.StatusCode != 429 || ge.Code != "quota_exceeded" || !ge.Retryable {
			t.Fatalf("expected retryable 429 *Error, got %+v", ge)
		}
	}
	ctx, stop := context.WithCancel(context.Background())
	_, err = c.Submit(ctx, "running")
	if err != nil {
		stop()
		t.Fatal(err)
	}
	stop()
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("missing cancellation")
	}
}

func TestUploadCoordinatorMismatchAndDeleteHeaders(t *testing.T) {
	coord := "coord-a"
	var deleteContentType string
	var seenAffinity []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAffinity = append(seenAffinity, r.Header.Get("X-Goose-Coordinator-Id"))
		w.Header().Set("X-Goose-Coordinator-Id", coord)
		if r.Method == http.MethodDelete {
			deleteContentType = r.Header.Get("Content-Type")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method == http.MethodPost {
			payload, _ := io.ReadAll(r.Body)
			sum := sha256.Sum256(payload)
			digest := hex.EncodeToString(sum[:])
			if got := r.Header.Get("X-Content-SHA256"); got != digest {
				t.Errorf("expected X-Content-SHA256=%s, got %q", digest, got)
			}
			w.WriteHeader(http.StatusCreated)
			fmt.Fprintf(w, `{"upload_id":"upl_1","coordinator_id":"%s","format":"csv","bytes":%d,"sha256":"%s","expires_at_ms":1000}`, coord, len(payload), digest)
			return
		}
		t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
	}))
	defer srv.Close()

	c, err := Connect(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	handle, err := c.Upload(ctx, strings.NewReader("id\n1\n"), CSV)
	if err != nil {
		t.Fatal(err)
	}
	if handle.UploadID != "upl_1" || handle.CoordinatorID != "coord-a" {
		t.Fatalf("unexpected handle: %+v", handle)
	}
	if err := c.DeleteUpload(ctx, handle.UploadID); err != nil {
		t.Fatal(err)
	}
	if deleteContentType != "" {
		t.Fatalf("expected empty Content-Type on DELETE, got %q", deleteContentType)
	}

	coord = "coord-b"
	if _, err := c.Upload(ctx, strings.NewReader("id\n2\n"), CSV); err == nil || !strings.Contains(err.Error(), "coordinator changed") {
		t.Fatalf("expected coordinator mismatch on Upload, got %v", err)
	}
	if err := c.DeleteUpload(ctx, handle.UploadID); err == nil || !strings.Contains(err.Error(), "coordinator changed") {
		t.Fatalf("expected coordinator mismatch on DeleteUpload, got %v", err)
	}
	if len(seenAffinity) != 4 || seenAffinity[0] != "" || seenAffinity[1] != "coord-a" || seenAffinity[2] != "coord-a" || seenAffinity[3] != "coord-a" {
		t.Fatalf("unexpected coordinator affinity headers: %v", seenAffinity)
	}
}

func TestLiveCoordinator(t *testing.T) {
	binary := "goose"
	if runtime.GOOS == "windows" {
		binary += ".exe"
	}
	if _, err := os.Stat(filepath.Join("../../target/debug", binary)); os.IsNotExist(err) {
		t.Skip("build the goose CLI for the live test")
	}
	cmd := exec.Command("python3", "../../scripts/sdk-test-server.py")
	cmd.Stderr = os.Stderr
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		input.Close()
		if err := cmd.Wait(); err != nil {
			t.Error(err)
		}
	}()
	endpoint, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	c, err := Connect(strings.TrimSpace(endpoint), WithToken("sdk-test-fixture"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, done := context.WithTimeout(context.Background(), 15*time.Second)
	defer done()
	upload, err := c.Upload(ctx, strings.NewReader("id\n1\n2\n"), CSV)
	if err != nil {
		t.Fatal(err)
	}
	if len(upload.SHA256) != 64 {
		t.Fatalf("expected 64-hex upload SHA256, got %q", upload.SHA256)
	}
	gotRows, err := c.RunWithUpload(ctx, upload, "raw", "SELECT count(*) AS n FROM raw")
	if err != nil {
		t.Fatal(err)
	}
	if len(gotRows) != 1 || gotRows[0]["n"] != int64(2) {
		t.Fatalf("unexpected RunWithUpload rows: %#v", gotRows)
	}
	// Confirmed SUCCEEDED releases the staged upload automatically.
	if _, err := c.Query(ctx, "SELECT * FROM raw", WithInputs(map[string]string{"raw": "upload:" + upload.UploadID})); err == nil {
		t.Fatal("expected 404 for released upload")
	}
	preview, err := c.DryRun(ctx, "SELECT CAST($v AS BIGINT) AS n",
		WithParams(map[string]any{"v": int64(9007199254740993)}),
		WithWriteOrigin(AdhocOrigin()),
		WithEphemeral(true))
	if err != nil {
		t.Fatal(err)
	}
	if !preview.DryRun || !preview.ReadOnly || len(preview.Schema) != 1 || preview.Schema[0].Name != "n" {
		t.Fatalf("unexpected DryRun preview: %+v", preview)
	}
	job, err := c.Submit(ctx, "SELECT CAST($v AS BIGINT) AS n, CAST('12.340' AS DECIMAL(9,3)) AS d",
		WithParams(map[string]any{"v": int64(9007199254740993)}),
		WithWriteOrigin(AdhocOrigin()),
		WithEphemeral(true))
	if err != nil {
		t.Fatal(err)
	}
	if job.WriteOrigin() != AdhocOrigin() || !job.Ephemeral() {
		t.Fatalf("unexpected job metadata: origin=%+v ephemeral=%v", job.WriteOrigin(), job.Ephemeral())
	}
	if _, err = job.Progress(ctx); err != nil {
		t.Fatal(err)
	}
	rows, err := job.Rows(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() || rows.Row()["n"] != int64(9007199254740993) || rows.Row()["d"] != "12.340" {
		t.Fatal(rows.Row(), rows.Err())
	}
	const exact = "12345678901234567890.12345678"
	rows, err = c.Query(ctx, "SELECT CAST($v AS DECIMAL(28,8)) AS d, CAST($amount AS DECIMAL(24,4)) AS amount",
		WithParams(map[string]any{"v": json.Number(exact), "amount": json.Number("12345678901234567890.1234")}))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() || rows.Row()["d"] != exact || rows.Row()["amount"] != "12345678901234567890.1234" {
		t.Fatal(rows.Row(), rows.Err())
	}
	// Live typed parameters ([]byte -> BINARY, float64(2) -> DOUBLE, time.Time with 9-digit nanos -> TIMESTAMPTZ)
	// and live NDJSON streaming (result_mode="stream" with X-Goose-Schema typed decoding).
	typedRows, err := c.Query(ctx, "SELECT CAST(OCTET_LENGTH($b) AS BIGINT) AS blen, typeof($f) AS ft, $ts IS NOT NULL AS has_ts",
		WithParams(map[string]any{
			"b":  []byte{0xde, 0xad, 0xbe, 0xef},
			"f":  float64(2),
			"ts": time.Date(2026, 3, 15, 12, 0, 0, 123456789, time.UTC),
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer typedRows.Close()
	if !typedRows.Next() || typedRows.Row()["blen"] != int64(4) || typedRows.Row()["ft"] != "Float64" || typedRows.Row()["has_ts"] != true {
		t.Fatalf("unexpected live typed param row: %#v err=%v", typedRows.Row(), typedRows.Err())
	}
	streamRows, err := c.QueryStream(ctx, "SELECT CAST(9007199254740993 AS BIGINT) AS n, CAST('12345678901234567890.12345678' AS DECIMAL(28,8)) AS d, TIMESTAMP '2026-03-15 12:30:00.123456' AS ts")
	if err != nil {
		t.Fatal(err)
	}
	defer streamRows.Close()
	if !streamRows.Next() {
		t.Fatalf("live QueryStream missing row: err=%v", streamRows.Err())
	}
	sr := streamRows.Row()
	if sr["n"] != int64(9007199254740993) || sr["d"] != exact || sr["ts"] != "2026-03-15T12:30:00.123456Z" {
		t.Fatalf("live QueryStream lost types/precision: %#v", sr)
	}
	if streamRows.Next() || streamRows.Err() != nil {
		t.Fatalf("live QueryStream trailing row/err: err=%v", streamRows.Err())
	}
	run, cancel := context.WithCancel(ctx)
	job, err = c.Submit(run, "SELECT SUM(a.l_orderkey + b.l_orderkey) FROM sample.tpch.lineitem a CROSS JOIN sample.tpch.lineitem b")
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.After(5 * time.Second)
	for job.State() != "CANCELLED" {
		select {
		case <-deadline:
			t.Fatal("job cancellation timed out")
		case <-time.After(10 * time.Millisecond):
		}
		if _, err = job.Progress(ctx); err != nil {
			t.Fatal(err)
		}
	}
}
