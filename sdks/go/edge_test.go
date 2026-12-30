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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fixture serves a single succeeded job whose results come from the results handler.
type fixture struct {
	schema  string
	results http.HandlerFunc
	deletes atomic.Int32
	submits atomic.Int32
}

func (f *fixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/results") {
		f.results(w, r)
		return
	}
	switch r.Method {
	case http.MethodPost:
		f.submits.Add(1)
	case http.MethodDelete:
		f.deletes.Add(1)
	}
	fmt.Fprintf(w, `{"state":"SUCCEEDED","job_id":"job_3","schema":%s}`, f.schema)
}

func ndjson(lines ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		for _, l := range lines {
			io.WriteString(w, l)
		}
	}
}

func serve(t *testing.T, h http.Handler) *Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c, err := Connect(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func collect(t *testing.T, rows *Rows) []map[string]any {
	t.Helper()
	defer rows.Close()
	var out []map[string]any
	for rows.Next() {
		out = append(out, rows.Row())
	}
	return out
}

func TestTypedValuesNullsAndNonFiniteFloats(t *testing.T) {
	f := &fixture{
		schema: `[{"name":"i","data_type":"INT64"},{"name":"u","data_type":"UINT64"},{"name":"f","data_type":"FLOAT64"},` +
			`{"name":"g","data_type":"FLOAT32"},{"name":"d","data_type":"DECIMAL(38,10)"},{"name":"ts","data_type":"TIMESTAMP"},` +
			`{"name":"b","data_type":"BINARY"},{"name":"s","data_type":"UTF8"}]`,
		results: ndjson(
			`{"i":-9223372036854775808,"u":0,"f":"NaN","g":"-Infinity","d":"-0.0000000001","ts":"2024-02-29 23:59:59.999999","b":"00ff","s":"é中🪿"}`+"\n",
			`{"i":null,"u":null,"f":null,"g":"Infinity","d":null,"ts":null,"b":null,"s":null}`+"\n",
			`{"i":"9007199254740993","u":"18446744073709551615","f":1.5e300,"g":-0.0,"d":"12345678901234567890.1234567890","ts":"1970-01-01 00:00:00","b":"","s":"<script>&amp;"}`+"\n",
		),
	}
	rows, err := serve(t, f).Query(context.Background(), "select")
	if err != nil {
		t.Fatal(err)
	}
	got := collect(t, rows)
	if err := rows.Err(); err != nil || len(got) != 3 {
		t.Fatal(len(got), err)
	}
	float := func(v any) float64 {
		n, ok := v.(json.Number)
		if !ok {
			t.Fatalf("float column decoded as %T", v)
		}
		x, err := n.Float64()
		if err != nil {
			t.Fatal(err)
		}
		return x
	}
	first, nulls, last := got[0], got[1], got[2]
	if first["i"] != int64(math.MinInt64) || first["u"] != uint64(0) || !math.IsNaN(float(first["f"])) || !math.IsInf(float(first["g"]), -1) {
		t.Fatal(first)
	}
	if first["d"] != "-0.0000000001" || first["ts"] != "2024-02-29T23:59:59.999999Z" || !reflect.DeepEqual(first["b"], []byte{0, 255}) || first["s"] != "é中🪿" {
		t.Fatal(first)
	}
	for k, v := range nulls {
		if v != nil && k != "g" {
			t.Fatalf("%s = %#v, want SQL NULL", k, v)
		}
	}
	if !math.IsInf(float(nulls["g"]), 1) {
		t.Fatal(nulls["g"])
	}
	if last["i"] != int64(9007199254740993) || last["u"] != uint64(math.MaxUint64) || float(last["f"]) != 1.5e300 || !reflect.DeepEqual(last["b"], []byte{}) || last["s"] != "<script>&amp;" {
		t.Fatal(last)
	}
}

func TestEmptyAndLargeResults(t *testing.T) {
	schema := `[{"name":"n","data_type":"INT64"}]`
	empty := &fixture{schema: schema, results: ndjson()}
	rows, err := serve(t, empty).Query(context.Background(), "select")
	if err != nil {
		t.Fatal(err)
	}
	if got := collect(t, rows); len(got) != 0 || rows.Err() != nil {
		t.Fatal(got, rows.Err())
	}

	const n = 200_000
	large := &fixture{schema: schema, results: func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		for i := 0; i < n; i++ {
			fmt.Fprintf(w, "{\"n\":%d}\n", int64(i)<<20)
		}
	}}
	rows, err = serve(t, large).Query(context.Background(), "select")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		if rows.Row()["n"] != int64(count)<<20 {
			t.Fatal(count, rows.Row())
		}
		count++
	}
	if rows.Err() != nil || count != n {
		t.Fatal(count, rows.Err())
	}
}

func TestMalformedAndTruncatedStreams(t *testing.T) {
	schema := `[{"name":"n","data_type":"INT64"}]`
	for name, body := range map[string]string{
		"truncated object": `{"n":1}` + "\n" + `{"n":`,
		"not JSON":         `{"n":1}` + "\nnot json\n",
		"array row":        `[1]` + "\n",
		"null row":         "null\n",
		"fractional int":   `{"n":1.5}` + "\n",
		"empty int text":   `{"n":""}` + "\n",
		"int overflow":     `{"n":"9223372036854775808"}` + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			f := &fixture{schema: schema, results: ndjson(body)}
			rows, err := serve(t, f).Query(context.Background(), "select")
			if err != nil {
				t.Fatal(err)
			}
			collect(t, rows)
			if rows.Err() == nil {
				t.Fatal("malformed stream reported success")
			}
			if rows.Next() {
				t.Fatal("Next after a stream error")
			}
		})
	}
	wrongType := &fixture{schema: schema, results: func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"rows":[]}`)
	}}
	if _, err := serve(t, wrongType).Query(context.Background(), "select"); err == nil || !strings.Contains(err.Error(), "NDJSON") {
		t.Fatal(err)
	}
}

func TestHTTPErrors(t *testing.T) {
	cases := []struct {
		status  int
		body    string
		code    string
		message string
		text    string
	}{
		{400, `{"error":{"code":"invalid_sql","message":"bad <sql>","retryable":false}}`, "invalid_sql", "bad <sql>", "Goose HTTP 400 [invalid_sql]: bad <sql>"},
		{400, `{"error":{"code":"invalid_request","message":"Invalid JSON","retryable":false}}`, "invalid_request", "Invalid JSON", "Goose HTTP 400 [invalid_request]: Invalid JSON"},
		{503, `{"error":{"code":"transport","message":"Coordinator is draining","retryable":true}}`, "transport", "Coordinator is draining", "Goose HTTP 503 [transport]: Coordinator is draining"},
		{404, `{"error":{"code":"not_found","message":"Unknown job","retryable":false}}`, "not_found", "Unknown job", "Goose HTTP 404 [not_found]: Unknown job"},
		{401, `{"error":"missing token"}`, "", "missing token", "Goose HTTP 401: missing token"},
		{502, `<html>bad gateway</html>`, "", "", "Goose HTTP 502"},
		{503, `{"error":`, "", "", "Goose HTTP 503"},
		{500, `{"error":"` + strings.Repeat("x", maxErrorBodyBytes) + `"}`, "", "", "Goose HTTP 500"},
		{307, ``, "", "", "Goose HTTP 307"},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.status == 307 {
					// Redirects are never followed: credentials must not leak to another origin.
					w.Header().Set("Location", "http://example.invalid/")
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			}))
			_, err := c.Submit(context.Background(), "select")
			var e *Error
			if !errors.As(err, &e) || e.StatusCode != tc.status || e.Code != tc.code || e.Message != tc.message || err.Error() != tc.text {
				t.Fatalf("%#v %v", e, err)
			}
		})
	}
}

func TestMalformedJobRecords(t *testing.T) {
	for _, body := range []string{``, `{"job_id":1`, `{"job_id":1}`, `null`, `[]`, `{"job_id":"x/y","state":"RUNNING"}`, `{"job_id":1,"state":"RUNNING"}`} {
		c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, body) }))
		if _, err := c.Submit(context.Background(), "select"); err == nil {
			t.Fatalf("accepted job record %q", body)
		}
	}
}

func TestCoordinatorAffinityAfterRestart(t *testing.T) {
	const header = "X-Goose-Coordinator-Id"
	var polls, results atomic.Int32
	c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.Header.Get(header) == "" {
			w.Header().Set(header, "coord-A")
			io.WriteString(w, `{"job_id":"job_1","state":"RUNNING"}`)
			return
		}
		if r.Header.Get(header) != "coord-A" {
			t.Errorf("lost affinity on %s %s", r.Method, r.URL)
		}
		w.Header().Set(header, "coord-B")
		if strings.HasSuffix(r.URL.Path, "/results") {
			if results.Add(1) == 1 {
				w.WriteHeader(http.StatusConflict)
				return
			}
			ndjson(`{"n":"ok"}`)(w, r)
			return
		}
		if r.Method == http.MethodGet {
			switch polls.Add(1) {
			case 1:
				w.WriteHeader(http.StatusConflict)
				return
			case 2:
				io.WriteString(w, `{"job_id":"other","state":"SUCCEEDED"}`)
				return
			}
		}
		io.WriteString(w, `{"job_id":"job_1","coordinator_id":"coord-A","state":"SUCCEEDED"}`)
	}))
	ctx := context.Background()
	job, err := c.Submit(ctx, "select")
	if err != nil {
		t.Fatal(err)
	}
	changed := func(err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "coordinator changed") {
			t.Fatalf("expected coordinator change, got %v", err)
		}
	}
	changed(job.Wait(ctx))
	if err := job.Wait(ctx); err == nil || !strings.Contains(err.Error(), "unexpected job ID") {
		t.Fatalf("expected job ID mismatch, got %v", err)
	}
	_, err = job.Rows(ctx)
	changed(err)
	rows, err := job.Rows(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() || rows.Row()["n"] != "ok" {
		t.Fatalf("replacement result: %v, %v", rows.Row(), rows.Err())
	}
	changed(job.Cancel(ctx))
	_, err = c.record(ctx, http.MethodPost, "", []byte(`{"inputs":{"prior":"job_1"}}`), "coord-A")
	changed(err)
}

// Cancelling during submission returns promptly, then cancels the job once acknowledged.
func TestCancelDuringSubmission(t *testing.T) {
	release := make(chan struct{})
	deleted := make(chan string, 1)
	c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			<-release
			io.WriteString(w, `{"job_id":"job_11","state":"RUNNING"}`)
		case http.MethodDelete:
			deleted <- r.URL.Path
			io.WriteString(w, `{"job_id":"job_11","state":"CANCELLED"}`)
		default:
			t.Errorf("unexpected %s", r.Method)
		}
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := c.Submit(ctx, "select"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Submit waited %v after its context ended", elapsed)
	}
	close(release)
	select {
	case path := <-deleted:
		if !strings.HasSuffix(path, "/api/v1/jobs/job_11") {
			t.Fatal(path)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("acknowledged job was not cancelled")
	}
}

func TestLargeJobRecord(t *testing.T) {
	sql := "SELECT 1 /*" + strings.Repeat("x", 15<<20) + "*/"
	client := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		state := "SUCCEEDED"
		if r.Method == http.MethodPost {
			io.Copy(io.Discard, r.Body)
			state = "RUNNING"
		}
		fmt.Fprintf(w, `{"job_id":"job_3","state":"%s","sql":"%s"}`, state, sql)
	}))
	ctx := context.Background()
	job, err := client.Submit(ctx, sql)
	if err != nil {
		t.Fatal(err)
	}
	if err := job.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestCancelBufferedResults(t *testing.T) {
	for name, body := range map[string]string{"row": "{}\n{}\n", "eof": "{}\n"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			client := serve(t, &fixture{schema: "[]", results: ndjson(body)})
			rows, err := client.Query(ctx, "select")
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			if !rows.Next() {
				t.Fatal(rows.Err())
			}
			cancel()
			if rows.Next() || !errors.Is(rows.Err(), context.Canceled) {
				t.Fatalf("expected cancellation, got %v", rows.Err())
			}
		})
	}
}

func TestCancelMidStream(t *testing.T) {
	handlerDone := make(chan struct{})
	f := &fixture{schema: `[{"name":"n","data_type":"INT32"}]`}
	f.results = func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		w.Header().Set("Content-Type", "application/x-ndjson")
		io.WriteString(w, "{\"n\":1}\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}
	ctx, cancel := context.WithCancel(context.Background())
	rows, err := serve(t, f).Query(ctx, "select")
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		t.Fatal(rows.Err())
	}
	cancel()
	if rows.Next() {
		t.Fatal("row after cancellation")
	}
	if !errors.Is(rows.Err(), context.Canceled) {
		t.Fatal(rows.Err())
	}
	select {
	case <-handlerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the result connection stayed open after cancellation")
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
}

// Closing before the end releases the connection without reading the rest of the stream.
func TestEarlyCloseReleasesStream(t *testing.T) {
	handlerDone := make(chan error, 1)
	f := &fixture{schema: `[{"name":"n","data_type":"INT64"}]`}
	f.results = func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		var err error
		for i := 0; err == nil && r.Context().Err() == nil; i++ {
			_, err = fmt.Fprintf(w, "{\"n\":%d}\n", i)
		}
		handlerDone <- err
	}
	rows, err := serve(t, f).Query(context.Background(), "select")
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() || rows.Row()["n"] != int64(0) {
		t.Fatal(rows.Err())
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal("second Close:", err)
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatal("Next after Close", rows.Err())
	}
	select {
	case <-handlerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("server kept streaming to a closed result")
	}
	if f.deletes.Load() != 0 {
		t.Fatal("closing a finished job's result must not cancel it")
	}
}

func TestConcurrentQueriesShareClient(t *testing.T) {
	f := &fixture{schema: `[{"name":"n","data_type":"INT64"}]`, results: ndjson("{\"n\":1}\n{\"n\":2}\n")}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Goose-Coordinator-Id", "c1")
		f.ServeHTTP(w, r)
	}))
	defer srv.Close()
	c, err := Connect(srv.URL+"/", WithHeaders(http.Header{"authorization": {"Bearer a"}}), WithToken("b"))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.headers.Values("Authorization"); len(got) != 1 || got[0] != "Bearer b" {
		t.Fatal(got)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			job, err := c.Submit(context.Background(), "select")
			if err != nil {
				errs <- err
				return
			}
			_ = job.State()
			rows, err := job.Rows(context.Background())
			if err != nil {
				errs <- err
				return
			}
			defer rows.Close()
			sum := int64(0)
			for rows.Next() {
				sum += rows.Row()["n"].(int64)
			}
			if rows.Err() != nil || sum != 3 {
				errs <- fmt.Errorf("sum %d: %v", sum, rows.Err())
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if f.submits.Load() != 32 {
		t.Fatal(f.submits.Load())
	}
}

func TestTimestampTZ(t *testing.T) {
	rows, err := serve(t, &fixture{
		schema:  `[{"name":"ts","data_type":"TIMESTAMPTZ"}]`,
		results: ndjson(`{"ts":"2024-01-01 00:00:00.123456"}`+"\n", `{"ts":"2024-01-01T08:00:00.123456+08:00"}`+"\n"),
	}).Query(context.Background(), "select")
	if err != nil {
		t.Fatal(err)
	}
	got := collect(t, rows)
	if len(got) != 2 || rows.Err() != nil {
		t.Fatal(got, rows.Err())
	}
	for _, row := range got {
		stamp, err := time.Parse(time.RFC3339Nano, row["ts"].(string))
		if err != nil || !stamp.Equal(time.Date(2024, 1, 1, 0, 0, 0, 123456000, time.UTC)) {
			t.Fatal(row, err)
		}
	}
}

func TestFailedJobAndCancelledContext(t *testing.T) {
	c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, `{"job_id":"job_4","state":"FAILED","error_code":"division_by_zero","error":"division by zero"}`)
	}))
	_, err := c.Query(context.Background(), "select 1/0")
	var failure *JobError
	if !errors.As(err, &failure) || failure.Code != "division_by_zero" || failure.JobID != "job_4" ||
		err.Error() != "job FAILED: division by zero" {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Submit(ctx, "select"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestConnectRejectsInvalidEndpoints(t *testing.T) {
	for _, endpoint := range []string{"", "ftp://h", "http://", "http://u:p@h", "http://h/?q=1", "http://h/#f", "://"} {
		if _, err := Connect(endpoint); err == nil {
			t.Fatalf("accepted %q", endpoint)
		}
	}
	if _, err := Connect("http://h", WithHTTPClient(nil)); err == nil {
		t.Fatal("accepted a nil HTTP client")
	}
}

func TestSubmitRejectsEmptyJSONNumberParam(t *testing.T) {
	c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Fatal("unexpected HTTP request for invalid json.Number param")
	}))
	if _, err := c.Submit(context.Background(), "select $n", WithParams(map[string]any{"n": json.Number("")})); err == nil || !strings.Contains(err.Error(), "invalid number literal") {
		t.Fatalf("expected invalid number literal error, got %v", err)
	}
}

func TestTruncatedNDJSON(t *testing.T) {
	client := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/results") {
			ndjson("{}")(w, r)
			return
		}
		io.WriteString(w, `{"job_id":"one","state":"SUCCEEDED","total_rows":2}`)
	}))
	for _, early := range []bool{true, false} {
		rows, err := client.Query(context.Background(), "select")
		if err != nil || !rows.Next() {
			t.Fatalf("missing first row: %v", err)
		}
		if early {
			rows.Close()
			if rows.Err() != nil {
				t.Fatal(rows.Err())
			}
		} else if rows.Next() || !errors.Is(rows.Err(), io.ErrUnexpectedEOF) {
			t.Fatalf("expected truncation, got %v", rows.Err())
		}
	}
}

func TestTypedParamsAndUnsupportedRejection(t *testing.T) {
	var received map[string]any
	c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Params map[string]any `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		received = body.Params
		io.WriteString(w, `{"job_id":"job_typed","state":"SUCCEEDED"}`)
	}))
	ts := time.Date(2026, 3, 15, 12, 30, 0, 123456789, time.UTC)
	_, err := c.Submit(context.Background(), "SELECT 1", WithParams(map[string]any{
		"bin":   []byte{0xde, 0xad, 0xbe, 0xef},
		"empty": []byte{},
		"f64":   float64(2),
		"f32":   float32(1.5),
		"nan":   math.NaN(),
		"inf":   math.Inf(1),
		"ninf":  math.Inf(-1),
		"ts":    ts,
		"date":  TypedParam{Type: "DATE", Value: "2026-03-15"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	checkTyped := func(key, wantType string, wantVal any) {
		t.Helper()
		obj, ok := received[key].(map[string]any)
		if !ok || obj["type"] != wantType || obj["value"] != wantVal {
			t.Fatalf("param %q = %#v, want {type:%q value:%#v}", key, received[key], wantType, wantVal)
		}
	}
	checkTyped("bin", "BINARY", "deadbeef")
	checkTyped("empty", "BINARY", "")
	checkTyped("f64", "DOUBLE", "2")
	checkTyped("f32", "FLOAT32", "1.5")
	checkTyped("nan", "DOUBLE", "NaN")
	checkTyped("inf", "DOUBLE", "Infinity")
	checkTyped("ninf", "DOUBLE", "-Infinity")
	checkTyped("ts", "TIMESTAMPTZ", "2026-03-15T12:30:00.123456Z")
	checkTyped("date", "DATE", "2026-03-15")

	for name, bad := range map[string]any{
		"int slice": []int{1, 2},
		"struct":    struct{ X int }{X: 1},
		"map":       map[string]int{"a": 1},
		"emptytype": TypedParam{Type: "", Value: "x"},
	} {
		if _, err := c.Submit(context.Background(), "SELECT $x", WithParams(map[string]any{"x": bad})); err == nil {
			t.Fatalf("expected error for unsupported param %s", name)
		}
	}
}

func TestErrorEnvelopeHintSuggestionsAndNextAction(t *testing.T) {
	c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			SQL string `json:"sql"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.SQL == "http_err" {
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"error":{"code":"invalid_sql","message":"Column 'foo' not found","hint":"Did you mean 'bar'?","suggestions":["bar","baz"],"next_action":"check_schema","retryable":false}}`)
			return
		}
		io.WriteString(w, `{"job_id":"job_err","state":"FAILED","error_code":"invalid_sql","error":"Column 'foo' not found","error_envelope":{"code":"invalid_sql","message":"Column 'foo' not found","hint":"Did you mean 'bar'?","suggestions":["bar"],"next_action":"check_schema"}}`)
	}))
	_, err := c.Submit(context.Background(), "http_err")
	var httpErr *Error
	if !errors.As(err, &httpErr) || httpErr.Hint != "Did you mean 'bar'?" || len(httpErr.Suggestions) != 2 || httpErr.NextAction != "check_schema" {
		t.Fatalf("unexpected HTTP error fields: %#v", httpErr)
	}
	_, err = c.Query(context.Background(), "job_err")
	var jobErr *JobError
	if !errors.As(err, &jobErr) || jobErr.Hint != "Did you mean 'bar'?" || len(jobErr.Suggestions) != 1 || jobErr.Suggestions[0] != "bar" || jobErr.NextAction != "check_schema" {
		t.Fatalf("unexpected JobError fields: %#v", jobErr)
	}
}

func TestLiveNDJSONStreamAndFallback(t *testing.T) {
	var resultAttempts atomic.Int32
	var statusPolls atomic.Int32
	c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			var body struct {
				SQL        string `json:"sql"`
				ResultMode string `json:"result_mode"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.SQL == "ddl" && body.ResultMode == "stream" {
				w.WriteHeader(http.StatusBadRequest)
				io.WriteString(w, `{"error":{"code":"stream_unsupported","message":"wording is not part of the contract","retryable":false}}`)
				return
			}
			if body.SQL == "ddl" {
				io.WriteString(w, `{"job_id":"job_ddl","state":"SUCCEEDED","schema":[]}`)
				return
			}
			if body.ResultMode != "stream" {
				t.Errorf("expected result_mode=stream, got %q", body.ResultMode)
			}
			io.WriteString(w, `{"job_id":"job_stream","state":"RUNNING","schema":[]}`)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/results") {
			if resultAttempts.Add(1) == 1 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusAccepted)
				io.WriteString(w, `{"job_id":"job_stream","state":"RUNNING","schema":[{"name":"n","data_type":"INT64"}]}`)
				return
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			fmt.Fprintln(w, `{"n":10}`)
			fmt.Fprintln(w, `{"n":20}`)
			return
		}
		statusPolls.Add(1)
		io.WriteString(w, `{"job_id":"job_stream","state":"SUCCEEDED"}`)
	}))

	rows, err := c.QueryStream(context.Background(), "SELECT n")
	if err != nil {
		t.Fatal(err)
	}
	got := collect(t, rows)
	if rows.Err() != nil || len(got) != 2 || got[0]["n"] != int64(10) || got[1]["n"] != int64(20) {
		t.Fatalf("unexpected streamed rows: %#v err=%v", got, rows.Err())
	}
	if statusPolls.Load() != 0 {
		t.Fatalf("live stream must not call job.Wait() status poll first, got %d polls", statusPolls.Load())
	}

	// Non-read-only statement falls back automatically from result_mode="stream".
	ddlRows, err := c.QueryStream(context.Background(), "ddl")
	if err != nil {
		t.Fatal(err)
	}
	_ = collect(t, ddlRows)
	if ddlRows.Err() != nil {
		t.Fatal(ddlRows.Err())
	}
}

func TestStreamUnsupportedAndLegacyPreflightFallback(t *testing.T) {
	// Legacy preflight message still falls back cleanly during rolling upgrades.
	var legacyPosts atomic.Int32
	legacy := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			if legacyPosts.Add(1) == 1 {
				w.WriteHeader(http.StatusBadRequest)
				io.WriteString(w, `{"error":{"code":"invalid_sql","message":"stream result_mode requires a single read-only statement","retryable":false}}`)
				return
			}
			io.WriteString(w, `{"job_id":"job_legacy","state":"SUCCEEDED","schema":[]}`)
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
	}))
	rows, err := legacy.QueryStream(context.Background(), "ddl")
	if err != nil {
		t.Fatalf("legacy fallback failed: %v", err)
	}
	_ = collect(t, rows)
	if legacyPosts.Load() != 2 {
		t.Fatalf("expected 2 posts for legacy fallback, got %d", legacyPosts.Load())
	}

	// Unrelated invalid_sql errors must never trigger fallback.
	var posts atomic.Int32
	c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":{"code":"invalid_sql","message":"syntax error near SELECT","retryable":false}}`)
	}))
	_, err = c.QueryStream(context.Background(), "ddl")
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Code != "invalid_sql" || posts.Load() != 1 {
		t.Fatalf("unexpected fallback: err=%v posts=%d", err, posts.Load())
	}
}

func TestWideSchemaFramedAsFirstLine(t *testing.T) {
	const columns = 2000
	types := []string{"BIGINT", "UINT64", "DECIMAL(38,2)", "TIMESTAMP"}
	values := []string{"9007199254740993", "18446744073709551615", `"123456789012345678901234567890123456.78"`, `"2026-03-15 12:30:00.123456"`}
	decoded := []any{int64(9007199254740993), uint64(18446744073709551615), "123456789012345678901234567890123456.78", "2026-03-15T12:30:00.123456Z"}
	schema := make([]Field, columns)
	cells := make([]string, columns)
	expected := make(map[string]any, columns)
	for i := range schema {
		schema[i] = Field{Name: fmt.Sprintf("metric_column_with_a_long_name_%d", i), DataType: types[i%4]}
		cells[i] = fmt.Sprintf("%q:%s", schema[i].Name, values[i%4])
		expected[schema[i].Name] = decoded[i%4]
	}
	encoded, err := json.Marshal(map[string]any{"__goose_schema__": schema})
	if err != nil {
		t.Fatal(err)
	}
	frame, row := string(encoded), "{"+strings.Join(cells, ",")+"}"
	if len(frame) <= 64<<10 {
		t.Fatalf("schema frame is only %d bytes", len(frame))
	}
	open := func(t *testing.T, body, state, final string, totalRows int, opts ...QueryOption) (*Job, *Rows, error) {
		t.Helper()
		record := func(state string) string {
			total := ""
			if totalRows >= 0 {
				total = fmt.Sprintf(`,"total_rows":%d`, totalRows)
			}
			return fmt.Sprintf(`{"job_id":"job_wide","state":%q,"schema":[],"error_code":"overflow","error":"too big"%s}`, state, total)
		}
		c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost:
				io.WriteString(w, record(state))
			case strings.HasSuffix(r.URL.Path, "/results"):
				if got := r.Header.Get("X-Goose-Schema-Framing"); got != "first-line" {
					t.Errorf("expected X-Goose-Schema-Framing=first-line request header, got %q", got)
				}
				w.Header().Set("Content-Type", "application/x-ndjson")
				w.Header().Set("X-Goose-Schema-Framing", "First-Line")
				io.WriteString(w, body)
			default:
				io.WriteString(w, record(final))
			}
		}))
		job, err := c.Submit(context.Background(), "SELECT *", opts...)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := job.Rows(context.Background())
		return job, rows, err
	}
	for _, tc := range []struct {
		name, body string
		rows       int
	}{
		{"rows", frame + "\n" + row + "\n" + row + "\n", 2},
		{"no trailing newline", "\n" + frame + "\n" + row, 1},
		{"zero rows", frame + "\n", 0},
	} {
		for _, state := range []string{"RUNNING", "SUCCEEDED"} {
			t.Run(tc.name+" "+state, func(t *testing.T) {
				total, opts := tc.rows, []QueryOption(nil)
				if state == "RUNNING" {
					total, opts = -1, []QueryOption{WithResultMode("stream")}
				}
				job, rows, err := open(t, tc.body, state, "SUCCEEDED", total, opts...)
				if err != nil {
					t.Fatal(err)
				}
				if got := job.Record().Schema; len(got) != columns || got[columns-1] != schema[columns-1] {
					t.Fatalf("unexpected schema with %d fields", len(got))
				}
				got := collect(t, rows)
				if rows.Err() != nil || len(got) != tc.rows {
					t.Fatalf("got %d rows, want %d: %v", len(got), tc.rows, rows.Err())
				}
				for _, value := range got {
					if !reflect.DeepEqual(value, expected) {
						t.Fatal("wide row lost precision")
					}
				}
			})
		}
	}
	t.Run("schema line is not a row", func(t *testing.T) {
		_, rows, err := open(t, frame+"\n"+row+"\n", "SUCCEEDED", "SUCCEEDED", 2)
		if err != nil {
			t.Fatal(err)
		}
		if got := collect(t, rows); len(got) != 1 || !errors.Is(rows.Err(), io.ErrUnexpectedEOF) {
			t.Fatalf("got %d rows and error %v", len(got), rows.Err())
		}
	})
	for _, body := range []string{"", row + "\n", "{\n", "null\n"} {
		if _, _, err := open(t, body, "SUCCEEDED", "SUCCEEDED", 0); err == nil {
			t.Fatalf("accepted a stream without a schema frame: %.20q", body)
		}
	}
	var jobErr *JobError
	if _, _, err := open(t, "", "RUNNING", "FAILED", -1, WithResultMode("stream")); !errors.As(err, &jobErr) || jobErr.Code != "overflow" {
		t.Fatalf("expected the job failure, got %v", err)
	}
}

func TestEarlyLiveCloseCancelsOnce(t *testing.T) {
	var deletes atomic.Int32
	c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			io.WriteString(w, `{"job_id":"job_live","state":"RUNNING","schema":[{"name":"b","data_type":"VARBINARY"}]}`)
		case http.MethodGet:
			ndjson("{\"b\":\"00Ff\"}\n{\"b\":null}\n")(w, r)
		case http.MethodDelete:
			deletes.Add(1)
			io.WriteString(w, `{"job_id":"job_live","state":"CANCELLED"}`)
		}
	}))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rows, err := c.QueryStream(ctx, "select")
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() || !reflect.DeepEqual(rows.Row()["b"], []byte{0, 255}) {
		t.Fatal(rows.Row(), rows.Err())
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if rows.job.stop != nil || deletes.Load() != 1 {
		t.Fatal("expected detached callback and one cancellation")
	}
}

func TestLiveNDJSONSchemaHeaderFastPathAndEOFDetach(t *testing.T) {
	var deletes atomic.Int32
	c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost:
			io.WriteString(w, `{"job_id":"job_fast","state":"RUNNING","schema":[]}`)
		case strings.HasSuffix(r.URL.Path, "/results"):
			w.Header().Set("Content-Type", "application/x-ndjson")
			w.Header().Set("X-Goose-Schema", `[{"name":"n","data_type":"BIGINT"},{"name":"d","data_type":"DECIMAL(28,8)"},{"name":"ts","data_type":"TIMESTAMP"}]`)
			fmt.Fprintln(w, `{"n":9007199254740993,"d":"12345678901234567890.12345678","ts":"2026-03-15 12:30:00.123456"}`)
		case r.Method == http.MethodDelete:
			deletes.Add(1)
			io.WriteString(w, `{"job_id":"job_fast","state":"CANCELLED"}`)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
	}))
	ctx, cancel := context.WithCancel(context.Background())
	rows, err := c.QueryStream(ctx, "SELECT 1")
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	got := collect(t, rows)
	if rows.Err() != nil || len(got) != 1 {
		cancel()
		t.Fatalf("got=%#v err=%v", got, rows.Err())
	}
	if got[0]["n"] != int64(9007199254740993) || got[0]["d"] != "12345678901234567890.12345678" || got[0]["ts"] != "2026-03-15T12:30:00.123456Z" {
		cancel()
		t.Fatalf("unexpected typed row from X-Goose-Schema: %#v", got[0])
	}
	// After clean EOF, cancelling ctx must not send DELETE to the coordinator.
	cancel()
	time.Sleep(50 * time.Millisecond)
	if deletes.Load() != 0 {
		t.Fatalf("expected 0 DELETE requests after clean live-stream EOF, got %d", deletes.Load())
	}
}

func sha256HexString(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

type plainReader struct{ r io.Reader }

func (p plainReader) Read(b []byte) (int, error) { return p.r.Read(b) }

func TestUploadSHA256AndFormatNormalization(t *testing.T) {
	type seenReq struct {
		format string
		header string
		body   []byte
	}
	var mu sync.Mutex
	var seen []seenReq
	mode := "match"

	c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		actual := sha256HexString(body)
		header := r.Header.Get("X-Content-SHA256")
		mu.Lock()
		seen = append(seen, seenReq{format: r.URL.Query().Get("format"), header: header, body: body})
		curMode := mode
		mu.Unlock()
		if curMode == "reject-422" || (header != "" && !strings.EqualFold(header, actual)) {
			w.WriteHeader(http.StatusUnprocessableEntity)
			fmt.Fprintf(w, `{"error":{"code":"invalid_request","message":"X-Content-SHA256 mismatch: expected %s, got %s","retryable":false}}`, header, actual)
			return
		}
		receipt := actual
		switch curMode {
		case "uppercase":
			receipt = strings.ToUpper(actual)
		case "wrong-receipt":
			receipt = strings.Repeat("0", 64)
		case "missing-sha":
			w.Header().Set("X-Goose-Coordinator-Id", "coord-u")
			w.WriteHeader(http.StatusCreated)
			io.WriteString(w, `{"upload_id":"upl_1","coordinator_id":"coord-u","format":"jsonl","bytes":8,"expires_at_ms":1000}`)
			return
		}
		w.Header().Set("X-Goose-Coordinator-Id", "coord-u")
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, `{"upload_id":"upl_1","coordinator_id":"coord-u","format":%q,"bytes":%d,"sha256":%q,"expires_at_ms":1000}`,
			r.URL.Query().Get("format"), len(body), receipt)
	}))

	ctx := context.Background()
	payload := []byte("{\"a\":1}\n")
	wantDigest := sha256HexString(payload)

	// 1. Positioned *strings.Reader at non-zero offset + NDJSON -> jsonl normalization.
	sr := strings.NewReader("XX" + string(payload))
	if _, err := sr.Seek(2, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	h1, err := c.Upload(ctx, sr, NDJSON)
	if err != nil {
		t.Fatal(err)
	}
	if h1.SHA256 != wantDigest || h1.Format != JSONL {
		t.Fatalf("unexpected handle: %+v", h1)
	}

	// 2. *bytes.Reader, *bytes.Buffer, and *os.File auto-compute SHA-256; uppercase receipt normalized.
	mu.Lock()
	mode = "uppercase"
	mu.Unlock()
	h2, err := c.Upload(ctx, bytes.NewReader(payload), JSONL)
	if err != nil || h2.SHA256 != wantDigest {
		t.Fatalf("bytes.Reader upload failed: %+v %v", h2, err)
	}
	mu.Lock()
	mode = "match"
	mu.Unlock()
	h3, err := c.Upload(ctx, bytes.NewBuffer(payload), JSONL)
	if err != nil || h3.SHA256 != wantDigest {
		t.Fatalf("bytes.Buffer upload failed: %+v %v", h3, err)
	}
	tmpPath := filepath.Join(t.TempDir(), "input.jsonl")
	if err := os.WriteFile(tmpPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	tmpFile, err := os.Open(tmpPath)
	if err != nil {
		t.Fatal(err)
	}
	defer tmpFile.Close()
	hFile, err := c.Upload(ctx, tmpFile, JSONL)
	if err != nil || hFile.SHA256 != wantDigest {
		t.Fatalf("os.File upload failed: %+v %v", hFile, err)
	}

	// 3. Non-seekable io.Reader with explicit WithUploadSHA256 and without SHA-256.
	h4, err := c.Upload(ctx, plainReader{bytes.NewReader(payload)}, JSONL, WithUploadSHA256(strings.ToUpper(wantDigest)))
	if err != nil || h4.SHA256 != wantDigest {
		t.Fatalf("streaming upload with explicit sha failed: %+v %v", h4, err)
	}
	h5, err := c.Upload(ctx, plainReader{bytes.NewReader(payload)}, JSONL)
	if err != nil || h5.SHA256 != wantDigest {
		t.Fatalf("streaming upload without sha failed: %+v %v", h5, err)
	}

	mu.Lock()
	if len(seen) != 6 || seen[0].format != "jsonl" || seen[0].header != wantDigest || seen[3].header != wantDigest || seen[4].header != wantDigest || seen[5].header != "" {
		t.Fatalf("unexpected upload wire requests: %+v", seen)
	}
	beforeInvalid := len(seen)
	mu.Unlock()

	// 4. Client rejects malformed SHA-256 option before issuing HTTP request.
	if _, err := c.Upload(ctx, strings.NewReader("id\n1\n"), CSV, WithUploadSHA256("short")); err == nil {
		t.Fatal("expected invalid sha256 rejection")
	}
	mu.Lock()
	if len(seen) != beforeInvalid {
		t.Fatal("malformed sha256 should not send HTTP request")
	}
	// 5. Server 422 SHA-256 mismatch rejection.
	mode = "reject-422"
	mu.Unlock()
	_, err = c.Upload(ctx, strings.NewReader("id\n1\n"), CSV, WithUploadSHA256(strings.Repeat("f", 64)))
	var httpErr *Error
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusUnprocessableEntity || httpErr.Code != "invalid_request" || httpErr.Retryable {
		t.Fatalf("expected non-retryable 422 *Error, got %v", err)
	}

	// 6. Server 201 with mismatched sha256 receipt rejected client-side.
	mu.Lock()
	mode = "wrong-receipt"
	mu.Unlock()
	if _, err := c.Upload(ctx, strings.NewReader("id\n1\n"), CSV); err == nil || !strings.Contains(err.Error(), "SHA-256 verification failed") {
		t.Fatalf("expected receipt verification failure, got %v", err)
	}

	// 7. Server 201 missing sha256 rejected as invalid upload handle.
	mu.Lock()
	mode = "missing-sha"
	mu.Unlock()
	if _, err := c.Upload(ctx, plainReader{strings.NewReader("id\n1\n")}, CSV); err == nil || !strings.Contains(err.Error(), "invalid upload handle") {
		t.Fatalf("expected invalid upload handle error, got %v", err)
	}
}

func TestRunWithUploadTerminalCleanupAndRetries(t *testing.T) {
	cases := []struct {
		name          string
		expectDeletes int32
		expectErrSub  string
	}{
		{name: "succeeded", expectDeletes: 1},
		{name: "empty-result", expectDeletes: 1},
		{name: "failed", expectDeletes: 1, expectErrSub: "division by zero"},
		{name: "cancelled", expectDeletes: 1, expectErrSub: "CANCELLED"},
		{name: "http-400", expectDeletes: 1, expectErrSub: "Goose HTTP 400"},
		{name: "http-429", expectDeletes: 0, expectErrSub: "Goose HTTP 429"},
		{name: "http-503", expectDeletes: 0, expectErrSub: "Goose HTTP 503"},
		{name: "drop-then-retry", expectDeletes: 1},
		{name: "deadline-poll", expectDeletes: 0, expectErrSub: "deadline exceeded"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var deletes atomic.Int32
			var dropPoll atomic.Bool
			if tc.name == "drop-then-retry" {
				dropPoll.Store(true)
			}
			var keysMu sync.Mutex
			var keys []string
			pollEntered := make(chan struct{}, 1)

			c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Goose-Coordinator-Id", "coord-1")
				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads":
					body, _ := io.ReadAll(r.Body)
					w.WriteHeader(http.StatusCreated)
					fmt.Fprintf(w, `{"upload_id":"upl_case1","coordinator_id":"coord-1","format":"csv","bytes":%d,"sha256":%q,"expires_at_ms":1000}`,
						len(body), sha256HexString(body))
				case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/uploads/upl_case1":
					deletes.Add(1)
					if tc.name == "empty-result" {
						w.WriteHeader(http.StatusInternalServerError)
						io.WriteString(w, `{"error":"cleanup error"}`)
						return
					}
					w.WriteHeader(http.StatusNoContent)
				case r.Method == http.MethodPost && r.URL.Path == "/api/v1/jobs":
					var body struct {
						Key    string            `json:"idempotency_key"`
						Inputs map[string]string `json:"inputs"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
						return
					}
					if body.Inputs["raw"] != "upload:upl_case1" || r.Header.Get("X-Goose-Coordinator-Id") != "coord-1" {
						t.Errorf("unexpected submit headers/inputs: coord=%q inputs=%v", r.Header.Get("X-Goose-Coordinator-Id"), body.Inputs)
					}
					keysMu.Lock()
					keys = append(keys, body.Key)
					keysMu.Unlock()
					switch tc.name {
					case "http-400":
						w.WriteHeader(http.StatusBadRequest)
						io.WriteString(w, `{"error":{"code":"invalid_sql","message":"bad sql","retryable":false}}`)
						return
					case "http-429":
						w.WriteHeader(http.StatusTooManyRequests)
						io.WriteString(w, `{"error":{"code":"quota_exceeded","message":"busy","retryable":true}}`)
						return
					case "http-503":
						w.WriteHeader(http.StatusServiceUnavailable)
						io.WriteString(w, `{"error":{"code":"transport","message":"draining","retryable":true}}`)
						return
					}
					state := "RUNNING"
					if tc.name == "succeeded" || tc.name == "empty-result" {
						state = "SUCCEEDED"
					}
					fmt.Fprintf(w, `{"job_id":"job_u1","state":%q,"schema":[{"name":"big","data_type":"INT64"},{"name":"f","data_type":"FLOAT64"},{"name":"g","data_type":"FLOAT64"}]}`, state)
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/jobs/job_u1/results":
					w.Header().Set("Content-Type", "application/x-ndjson")
					if tc.name == "empty-result" {
						return
					}
					io.WriteString(w, `{"big":9007199254740993,"f":"NaN","g":"-Infinity"}`+"\n")
					io.WriteString(w, `{"big":-9223372036854775808,"f":"Infinity","g":-0.0}`+"\n")
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/jobs/job_u1":
					switch tc.name {
					case "failed":
						io.WriteString(w, `{"job_id":"job_u1","state":"FAILED","error_code":"division_by_zero","error":"division by zero"}`)
					case "cancelled":
						io.WriteString(w, `{"job_id":"job_u1","state":"CANCELLED","error_code":"cancelled","error":"cancelled by operator"}`)
					case "drop-then-retry":
						if dropPoll.Load() {
							hj, ok := w.(http.Hijacker)
							if !ok {
								t.Error("hijacker unavailable")
								return
							}
							conn, _, err := hj.Hijack()
							if err == nil {
								_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 64\r\n\r\n{\"job_id\":"))
								_ = conn.Close()
							}
							return
						}
						io.WriteString(w, `{"job_id":"job_u1","state":"SUCCEEDED","schema":[{"name":"big","data_type":"INT64"},{"name":"f","data_type":"FLOAT64"},{"name":"g","data_type":"FLOAT64"}]}`)
					case "deadline-poll":
						select {
						case pollEntered <- struct{}{}:
						default:
						}
						<-r.Context().Done()
					default:
						io.WriteString(w, `{"job_id":"job_u1","state":"SUCCEEDED"}`)
					}
				case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/jobs/job_u1":
					io.WriteString(w, `{"job_id":"job_u1","state":"CANCELLED"}`)
				}
			}))

			ctx := context.Background()
			handle, err := c.Upload(ctx, strings.NewReader("id\n1\n"), CSV)
			if err != nil {
				t.Fatal(err)
			}

			switch tc.name {
			case "succeeded":
				rows, err := c.RunWithUpload(ctx, handle, "raw", "SELECT * FROM raw")
				if err != nil {
					t.Fatal(err)
				}
				if len(rows) != 2 || rows[0]["big"] != int64(9007199254740993) || rows[1]["big"] != int64(math.MinInt64) {
					t.Fatalf("unexpected rows: %#v", rows)
				}
				f0, _ := rows[0]["f"].(json.Number).Float64()
				g0, _ := rows[0]["g"].(json.Number).Float64()
				f1, _ := rows[1]["f"].(json.Number).Float64()
				if !math.IsNaN(f0) || !math.IsInf(g0, -1) || !math.IsInf(f1, 1) {
					t.Fatalf("unexpected extreme floats: %#v", rows)
				}
				keysMu.Lock()
				if len(keys) != 1 || keys[0] != "upl-upl_case1" {
					t.Fatalf("unexpected idempotency keys: %v", keys)
				}
				keysMu.Unlock()
			case "empty-result":
				rows, err := c.RunWithUpload(ctx, handle, "raw", "SELECT * FROM raw WHERE 1=0")
				if err != nil || len(rows) != 0 {
					t.Fatalf("expected empty result, got %v err=%v", rows, err)
				}
			case "drop-then-retry":
				if _, err := c.RunWithUpload(ctx, handle, "raw", "SELECT * FROM raw"); err == nil {
					t.Fatal("expected mid-poll network error")
				}
				if got := deletes.Load(); got != 0 {
					t.Fatalf("mid-poll drop deleted upload %d time(s)", got)
				}
				dropPoll.Store(false)
				rows, err := c.RunWithUpload(ctx, handle, "raw", "SELECT * FROM raw")
				if err != nil || len(rows) != 2 {
					t.Fatalf("retry failed: rows=%d err=%v", len(rows), err)
				}
				keysMu.Lock()
				if len(keys) != 2 || keys[0] != "upl-upl_case1" || keys[1] != "upl-upl_case1" {
					t.Fatalf("expected deterministic retry key, got %v", keys)
				}
				keysMu.Unlock()
			case "deadline-poll":
				dctx, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
				defer cancel()
				done := make(chan error, 1)
				go func() {
					_, err := c.RunWithUpload(dctx, handle, "raw", "SELECT * FROM raw")
					done <- err
				}()
				<-pollEntered
				err := <-done
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected deadline exceeded, got %v", err)
				}
			default:
				_, err := c.RunWithUpload(ctx, handle, "raw", "SELECT * FROM raw")
				if err == nil || !strings.Contains(err.Error(), tc.expectErrSub) {
					t.Fatalf("expected error containing %q, got %v", tc.expectErrSub, err)
				}
			}
			if got := deletes.Load(); got != tc.expectDeletes {
				t.Fatalf("scenario %s: expected %d upload DELETE calls, got %d", tc.name, tc.expectDeletes, got)
			}
		})
	}
}

func TestWriteOriginEphemeralAndDryRun(t *testing.T) {
	var jobsMu sync.Mutex
	var seenJobs []map[string]any
	var seenQueries []map[string]any

	c := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		dec := json.NewDecoder(r.Body)
		dec.UseNumber()
		if err := dec.Decode(&body); err != nil {
			t.Error(err)
			return
		}
		if r.URL.Path == "/api/v1/query" {
			jobsMu.Lock()
			seenQueries = append(seenQueries, body)
			jobsMu.Unlock()
			switch body["sql"] {
			case "bad-preview":
				io.WriteString(w, `{"dry_run":false}`)
			case "empty-ddl":
				io.WriteString(w, `{"dry_run":true,"schema":[],"read_only":false,"estimated_scan_bytes":null,"estimated_rows":null,"plan_summary":"DDL","default_stage_execution_mode":"auto"}`)
			default:
				io.WriteString(w, `{"dry_run":true,"schema":[{"name":"n","type":"BIGINT"}],"read_only":true,"estimated_scan_bytes":2048,"estimated_rows":42,"plan_summary":"Projection(n)","default_stage_execution_mode":"batch"}`)
			}
			return
		}
		jobsMu.Lock()
		seenJobs = append(seenJobs, body)
		jobsMu.Unlock()
		originJSON, _ := json.Marshal(body["write_origin"])
		if string(originJSON) == "null" {
			originJSON = []byte(`"adhoc"`)
		}
		ephemeral, _ := body["ephemeral"].(bool)
		fmt.Fprintf(w, `{"job_id":"job_wo","state":"SUCCEEDED","write_origin":%s,"ephemeral":%t,"schema":[]}`, originJSON, ephemeral)
	}))

	ctx := context.Background()
	origins := []WriteOrigin{AdhocOrigin(), ManagedOrigin("gooseflow"), OverrideOrigin()}
	for i, origin := range origins {
		job, err := c.Submit(ctx, "SELECT 1", WithWriteOrigin(origin), WithEphemeral(i == 0))
		if err != nil {
			t.Fatalf("submit origin %+v failed: %v", origin, err)
		}
		if job.WriteOrigin() != origin {
			t.Fatalf("got WriteOrigin %+v, want %+v", job.WriteOrigin(), origin)
		}
		if job.Ephemeral() != (i == 0) {
			t.Fatalf("got Ephemeral %v, want %v", job.Ephemeral(), i == 0)
		}
		var rec JobRecord = job.Record()
		if rec.WriteOrigin != origin || rec.Ephemeral != (i == 0) {
			t.Fatalf("unexpected JobRecord: %+v", rec)
		}
	}

	if len(seenJobs) != 3 {
		t.Fatalf("expected 3 job submissions, got %d", len(seenJobs))
	}
	if seenJobs[0]["write_origin"] != "adhoc" || seenJobs[0]["ephemeral"] != true {
		t.Fatalf("unexpected adhoc job payload: %#v", seenJobs[0])
	}
	managedObj, ok := seenJobs[1]["write_origin"].(map[string]any)
	if !ok || managedObj["managed"] != "gooseflow" {
		t.Fatalf("unexpected managed write_origin payload: %#v", seenJobs[1]["write_origin"])
	}
	if _, hasEph := seenJobs[1]["ephemeral"]; hasEph {
		t.Fatalf("ephemeral=false should be omitted from wire payload: %#v", seenJobs[1])
	}
	if seenJobs[2]["write_origin"] != "override" {
		t.Fatalf("unexpected override write_origin payload: %#v", seenJobs[2]["write_origin"])
	}

	// DryRun via POST /api/v1/query.
	preview, err := c.DryRun(ctx, "SELECT 1 AS n",
		WithWriteOrigin(ManagedOrigin("gooseflow")),
		WithEphemeral(true),
		WithLimits(Limits{TimeoutMs: 3000}))
	if err != nil {
		t.Fatal(err)
	}
	if !preview.DryRun || !preview.ReadOnly || len(preview.Schema) != 1 || preview.Schema[0] != (DryRunField{Name: "n", Type: "BIGINT"}) ||
		preview.EstimatedScanBytes == nil || *preview.EstimatedScanBytes != 2048 ||
		preview.EstimatedRows == nil || *preview.EstimatedRows != 42 ||
		preview.DefaultStageExecutionMode != "batch" {
		t.Fatalf("unexpected DryRun preview: %+v", preview)
	}
	if seenQueries[0]["dry_run"] != true || seenQueries[0]["ephemeral"] != true {
		t.Fatalf("unexpected DryRun payload: %#v", seenQueries[0])
	}

	ddlPreview, err := c.DryRun(ctx, "empty-ddl", WithWriteOrigin(OverrideOrigin()))
	if err != nil || ddlPreview.ReadOnly || len(ddlPreview.Schema) != 0 || ddlPreview.EstimatedScanBytes != nil {
		t.Fatalf("unexpected empty DDL DryRun preview: %+v err=%v", ddlPreview, err)
	}

	if _, err := c.DryRun(ctx, "bad-preview"); err == nil || !strings.Contains(err.Error(), "invalid dry-run response") {
		t.Fatalf("expected invalid dry-run error, got %v", err)
	}

	// Invalid WriteOrigin marshal / unmarshal guards.
	if _, err := c.Submit(ctx, "SELECT 1", WithWriteOrigin(ManagedOrigin("   "))); err == nil {
		t.Fatal("expected error for blank managed write_origin")
	}
	for _, bad := range []string{`"unknown"`, `{"managed":""}`, `{"other":"x"}`, `{"managed":"a","extra":1}`, `123`} {
		var wo WriteOrigin
		if err := json.Unmarshal([]byte(bad), &wo); err == nil {
			t.Fatalf("expected UnmarshalJSON error for %s", bad)
		}
	}
}
