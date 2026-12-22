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

// Package goose streams SQL query results from a Goose coordinator.
package goose

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Bound the diagnostic JSON read from a peer. Read one extra byte to detect truncation.
const maxErrorBodyBytes = 64 * 1024

// Job records can echo a 16 MiB request alongside status and schema metadata.
const maxJobRecordBytes = 32 << 20

// Error reports a non-2xx coordinator response. Code and Message are empty when the
// body is not a JSON error document within maxErrorBodyBytes.
type Error struct {
	StatusCode int
	Code       string
	Message    string
	Retryable  bool
}

func (e *Error) Error() string {
	msg := fmt.Sprintf("Goose HTTP %d", e.StatusCode)
	if e.Message != "" {
		if e.Code != "" {
			msg += " [" + e.Code + "]"
		}
		msg += ": " + e.Message
	}
	return msg
}

// JobError reports a failed or cancelled job after a successful HTTP request.
type JobError struct {
	JobID, State, Code, Message string
}

func (e *JobError) Error() string {
	return fmt.Sprintf("job %s: %s", e.State, e.Message)
}

type Client struct {
	endpoint    string
	headers     http.Header
	http        *http.Client
	workspace   any
	mu          sync.Mutex
	coordinator string
}
type Option func(*Client)

func WithToken(token string) Option {
	return func(c *Client) { c.headers.Set("Authorization", "Bearer "+token) }
}
func WithWorkspace(spec any) Option { return func(c *Client) { c.workspace = spec } }
func WithHeaders(h http.Header) Option {
	return func(c *Client) {
		for k, v := range h {
			// A literal map may hold non-canonical keys; canonical keys let later options replace them.
			c.headers[http.CanonicalHeaderKey(k)] = append([]string(nil), v...)
		}
	}
}
func WithHTTPClient(h *http.Client) Option { return func(c *Client) { c.http = h } }

func Connect(endpoint string, options ...Option) (*Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid coordinator URL")
	}
	c := &Client{endpoint: strings.TrimRight(endpoint, "/") + "/api/v1/jobs", headers: make(http.Header), http: http.DefaultClient}
	for _, o := range options {
		o(c)
	}
	if c.http == nil {
		return nil, errors.New("nil HTTP client")
	}
	h := *c.http
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c.http = &h
	return c, nil
}

// Limits caps per-job execution resources on the coordinator.
type Limits struct {
	TimeoutMs        uint64 `json:"timeout_ms,omitempty"`
	MemoryLimit      uint64 `json:"memory_limit,omitempty"`
	MaxScanBytes     uint64 `json:"max_scan_bytes,omitempty"`
	MaxInflightReads uint32 `json:"max_inflight_reads,omitempty"`
}

func (l Limits) empty() bool {
	return l.TimeoutMs == 0 && l.MemoryLimit == 0 && l.MaxScanBytes == 0 && l.MaxInflightReads == 0
}

type QueryOptions struct {
	Inputs    map[string]string
	params    map[string]any
	key       string
	stageMode string
	limits    *Limits
}
type QueryOption func(*QueryOptions)

// WithInputs binds aliases to job IDs or upload:<id> handles.
func WithInputs(inputs map[string]string) QueryOption {
	return func(o *QueryOptions) { o.Inputs = inputs }
}

// WithParams sends fractional and out-of-range json.Number values as exact
// text. Bind these with CAST($name AS DECIMAL(precision,scale)) in the SQL.
func WithParams(params map[string]any) QueryOption {
	return func(o *QueryOptions) { o.params = params }
}
func WithStageExecutionMode(mode string) QueryOption {
	return func(o *QueryOptions) { o.stageMode = mode }
}
func WithIdempotencyKey(key string) QueryOption { return func(o *QueryOptions) { o.key = key } }
func WithLimits(limits Limits) QueryOption {
	return func(o *QueryOptions) {
		l := limits
		o.limits = &l
	}
}

type UploadFormat string

const (
	Parquet UploadFormat = "parquet"
	Arrow   UploadFormat = "arrow"
	CSV     UploadFormat = "csv"
	JSONL   UploadFormat = "jsonl"
	Goose   UploadFormat = "goose"
)

type UploadHandle struct {
	UploadID      string       `json:"upload_id"`
	CoordinatorID string       `json:"coordinator_id"`
	Format        UploadFormat `json:"format"`
	Bytes         int64        `json:"bytes"`
	ExpiresAtMs   int64        `json:"expires_at_ms"`
}

func (c *Client) coordinatorID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.coordinator
}

func (c *Client) Upload(ctx context.Context, body io.Reader, format UploadFormat) (*UploadHandle, error) {
	path := "/uploads?format=" + url.QueryEscape(string(format))
	res, err := c.send(ctx, http.MethodPost, path, body, c.coordinatorID(), "application/json", true)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	var handle UploadHandle
	if err = json.NewDecoder(io.LimitReader(res.Body, maxErrorBodyBytes)).Decode(&handle); err != nil {
		return nil, err
	}
	if !jobIDText.MatchString(handle.UploadID) || !strings.HasPrefix(handle.UploadID, "upl_") || handle.CoordinatorID == "" {
		return nil, errors.New("invalid upload handle")
	}
	return &handle, nil
}

func (c *Client) DeleteUpload(ctx context.Context, id string) error {
	if !jobIDText.MatchString(id) || !strings.HasPrefix(id, "upl_") {
		return errors.New("invalid upload ID")
	}
	res, err := c.send(ctx, http.MethodDelete, "/uploads/"+id, nil, c.coordinatorID(), "application/json", true)
	if err != nil {
		return err
	}
	return res.Body.Close()
}

type Field struct {
	Name     string `json:"name"`
	DataType string `json:"data_type"`
}

var timestampZone = regexp.MustCompile(`(Z|[+-]\d\d:\d\d)$`)
var jobIDText = regexp.MustCompile("^[A-Za-z0-9_-]{1,64}$")
var jobReadPath = regexp.MustCompile(`^/[A-Za-z0-9_-]{1,64}(/results)?(\?.*)?$`)

type Record struct {
	TotalRows   *uint64        `json:"total_rows"`
	JobID       string         `json:"job_id"`
	State       string         `json:"state"`
	Progress    map[string]any `json:"progress"`
	Schema      []Field        `json:"schema"`
	Coordinator string         `json:"coordinator_id"`
	Error       string         `json:"error"`
	ErrorCode   string         `json:"error_code"`
}
type Job struct {
	client *Client
	id     string
	coord  string
	mu     sync.Mutex
	record Record
	stop   func() bool
}

func (j *Job) ID() string    { return j.id }
func (j *Job) State() string { j.mu.Lock(); defer j.mu.Unlock(); return j.record.State }
func terminal(state string) bool {
	return state == "FAILED" || state == "CANCELLED" || state == "SUCCEEDED"
}

func (c *Client) request(ctx context.Context, method, path string, body []byte, coord, accept string) (*http.Response, error) {
	return c.send(ctx, method, path, bytes.NewReader(body), coord, accept, false)
}

func (c *Client) send(ctx context.Context, method, path string, body io.Reader, coord, accept string, upload bool) (*http.Response, error) {
	base := c.endpoint
	if upload {
		base = strings.TrimSuffix(base, "/jobs")
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, body)
	if err != nil {
		return nil, err
	}
	req.Header = c.headers.Clone()
	req.Header.Set("Accept", accept)
	if upload && body != nil {
		req.Header.Set("Content-Type", "application/octet-stream")
	} else if !upload && method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	c.mu.Lock()
	affinity := coord
	if affinity == "" {
		affinity = c.coordinator
	}
	c.mu.Unlock()
	if upload && coord == "" {
		coord = affinity
	}
	if affinity != "" {
		req.Header.Set("X-Goose-Coordinator-Id", affinity)
	}
	res, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	id := res.Header.Get("X-Goose-Coordinator-Id")
	// Paths here are relative to /api/v1/jobs. The server can serve durable
	// status and results on a replacement coordinator.
	jobRead := !upload && method == http.MethodGet && res.StatusCode == http.StatusOK && jobReadPath.MatchString(path)
	if coord != "" && id != "" && id != coord && !jobRead {
		res.Body.Close()
		return nil, errors.New("job coordinator changed")
	}
	if res.StatusCode/100 != 2 {
		defer res.Body.Close()
		var nested struct {
			Error struct {
				Code      string `json:"code"`
				Message   string `json:"message"`
				Retryable *bool  `json:"retryable"`
			} `json:"error"`
		}
		var flat struct {
			Error string `json:"error"`
			Code  string `json:"error_code"`
		}
		defaultRetryable := res.StatusCode == http.StatusTooManyRequests ||
			res.StatusCode == http.StatusBadGateway ||
			res.StatusCode == http.StatusServiceUnavailable ||
			res.StatusCode == http.StatusGatewayTimeout
		e := &Error{StatusCode: res.StatusCode, Retryable: defaultRetryable}
		data, err := io.ReadAll(io.LimitReader(res.Body, maxErrorBodyBytes+1))
		if err == nil && len(data) <= maxErrorBodyBytes {
			if json.Unmarshal(data, &nested) == nil && nested.Error.Message != "" {
				e.Code, e.Message = nested.Error.Code, nested.Error.Message
				if nested.Error.Retryable != nil {
					e.Retryable = *nested.Error.Retryable
				}
			} else if json.Unmarshal(data, &flat) == nil && flat.Error != "" {
				e.Code, e.Message = flat.Code, flat.Error
			}
		}
		return nil, e
	}
	if id != "" {
		c.mu.Lock()
		c.coordinator = id
		c.mu.Unlock()
	}
	return res, nil
}

func (c *Client) record(ctx context.Context, method, path string, body []byte, coord string) (Record, error) {
	res, err := c.request(ctx, method, path, body, coord, "application/json")
	var r Record
	if err != nil {
		return r, err
	}
	defer res.Body.Close()
	dec := json.NewDecoder(io.LimitReader(res.Body, maxJobRecordBytes))
	dec.UseNumber()
	err = dec.Decode(&r)
	if err == nil && !jobIDText.MatchString(r.JobID) {
		err = errors.New("invalid job ID")
	}
	if err == nil && r.State == "" {
		err = errors.New("missing job state")
	}
	if r.Coordinator == "" {
		r.Coordinator = res.Header.Get("X-Goose-Coordinator-Id")
	}
	return r, err
}
func (c *Client) Submit(ctx context.Context, sql string, opts ...QueryOption) (*Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var o QueryOptions
	for _, opt := range opts {
		opt(&o)
	}
	if o.key == "" {
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
			return nil, err
		}
		b[6] = b[6]&15 | 64
		b[8] = b[8]&63 | 128
		o.key = fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
	}
	payload := map[string]any{"sql": sql, "wait_ms": 0, "idempotency_key": o.key}
	if len(o.Inputs) != 0 {
		payload["inputs"] = o.Inputs
	}
	if o.stageMode != "" {
		payload["stage_execution_mode"] = o.stageMode
	}
	if o.limits != nil && !o.limits.empty() {
		payload["limits"] = o.limits
	}
	if o.params != nil {
		params := maps.Clone(o.params)
		for name, value := range params {
			n, ok := value.(json.Number)
			if !ok {
				continue
			}
			// JSON numbers outside the coordinator's integer range pass through float64.
			_, signedErr := n.Int64()
			_, unsignedErr := strconv.ParseUint(n.String(), 10, 64)
			if signedErr != nil && unsignedErr != nil {
				if n == "" {
					return nil, fmt.Errorf("json: invalid number literal %q", n)
				}
				if _, err := json.Marshal(n); err != nil {
					return nil, err
				}
				params[name] = n.String()
			}
		}
		payload["params"] = params
	}
	if c.workspace != nil {
		payload["workspace"] = c.workspace
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	// The acknowledgement outlives ctx so that a cancellation during submission can still
	// learn the job ID and cancel the remote job. The caller does not wait for it.
	type ack struct {
		r   Record
		err error
	}
	submitCoord := ""
	if len(o.Inputs) != 0 {
		submitCoord = c.coordinatorID()
	}
	acked := make(chan ack, 1)
	go func() {
		actx, done := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer done()
		r, err := c.record(actx, "POST", "", body, submitCoord)
		acked <- ack{r, err}
	}()
	var a ack
	select {
	case a = <-acked:
	case <-ctx.Done():
		go func() {
			if a := <-acked; a.err == nil && !terminal(a.r.State) {
				(&Job{client: c, record: a.r, id: a.r.JobID, coord: a.r.Coordinator}).cleanup(ctx)
			}
		}()
		return nil, ctx.Err()
	}
	r, err := a.r, a.err
	if err != nil {
		return nil, err
	}
	j := &Job{client: c, record: r, id: r.JobID, coord: r.Coordinator}
	if err = ctx.Err(); err != nil {
		j.cleanup(ctx)
		return nil, err
	}
	if !terminal(r.State) {
		j.mu.Lock()
		j.stop = context.AfterFunc(ctx, func() { j.cleanup(ctx) })
		j.mu.Unlock()
	}
	return j, nil
}
func (j *Job) cleanup(ctx context.Context) {
	cc, done := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer done()
	_ = j.Cancel(cc)
}
func (j *Job) poll(ctx context.Context, method, query string) (Record, error) {
	r, err := j.client.record(ctx, method, "/"+j.id+query, nil, j.coord)
	if err != nil {
		return r, err
	}
	if r.JobID != j.id {
		return Record{}, errors.New("unexpected job ID")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if !terminal(j.record.State) {
		j.record = r
	}
	if terminal(j.record.State) && j.stop != nil {
		j.stop()
		j.stop = nil
	}
	return j.record, nil
}
func (j *Job) Cancel(ctx context.Context) error { _, err := j.poll(ctx, "DELETE", ""); return err }
func (j *Job) Progress(ctx context.Context) (map[string]any, error) {
	r, err := j.poll(ctx, "GET", "")
	if err != nil && ctx.Err() != nil {
		j.cleanup(ctx)
	}
	return r.Progress, err
}
func (j *Job) Wait(ctx context.Context) error {
	for {
		j.mu.Lock()
		r := j.record
		j.mu.Unlock()
		if terminal(r.State) {
			if r.State == "SUCCEEDED" {
				return nil
			}
			return &JobError{JobID: r.JobID, State: r.State, Code: r.ErrorCode, Message: r.Error}
		}
		wait := 5 * time.Second
		if timeout := j.client.http.Timeout; timeout > 0 && timeout/2 < wait {
			wait = timeout / 2
		}
		if _, err := j.poll(ctx, "GET", "?wait_ms="+strconv.FormatInt(wait.Milliseconds(), 10)); err != nil {
			if ctx.Err() != nil {
				j.cleanup(ctx)
			}
			return err
		}
	}
}

type Rows struct {
	expected *uint64
	received uint64
	body     io.ReadCloser
	dec      *json.Decoder
	types    map[string]string
	row      map[string]any
	err      error
	job      *Job
	ctx      context.Context
}

func (j *Job) Rows(ctx context.Context) (*Rows, error) {
	if err := j.Wait(ctx); err != nil {
		return nil, err
	}
	res, err := j.client.request(ctx, "GET", "/"+j.id+"/results", nil, j.coord, "application/x-ndjson")
	if err != nil {
		if ctx.Err() != nil {
			j.cleanup(ctx)
		}
		return nil, err
	}
	if strings.Split(res.Header.Get("Content-Type"), ";")[0] != "application/x-ndjson" {
		res.Body.Close()
		return nil, errors.New("expected NDJSON results")
	}
	j.mu.Lock()
	schema, expected := j.record.Schema, j.record.TotalRows
	j.mu.Unlock()
	types := map[string]string{}
	reserved := map[string]bool{}
	suffix := map[string]int{}
	for _, f := range schema {
		reserved[f.Name] = true
	}
	for _, f := range schema {
		key := f.Name
		if _, exists := types[key]; exists {
			n := suffix[key]
			if n < 2 {
				n = 2
			}
			for {
				key = fmt.Sprintf("%s_%d", f.Name, n)
				n++
				if _, used := types[key]; !reserved[key] && !used {
					break
				}
			}
			suffix[f.Name] = n
		}
		types[key] = f.DataType
	}
	dec := json.NewDecoder(res.Body)
	dec.UseNumber()
	return &Rows{expected: expected, body: res.Body, dec: dec, types: types, job: j, ctx: ctx}, nil
}
func (c *Client) Query(ctx context.Context, sql string, opts ...QueryOption) (*Rows, error) {
	j, err := c.Submit(ctx, sql, opts...)
	if err != nil {
		return nil, err
	}
	return j.Rows(ctx)
}
func (r *Rows) Next() bool {
	if r.body == nil {
		return false
	}
	var row map[string]any
	if r.err = r.ctx.Err(); r.err == nil {
		r.err = r.dec.Decode(&row)
	}
	if r.err == nil && row == nil {
		r.err = errors.New("invalid NDJSON row")
	}
	if r.err == nil {
		for k, v := range row {
			if v == nil {
				continue
			}
			var raw string
			switch n := v.(type) {
			case string:
				raw = n
			case json.Number:
				raw = n.String()
			default:
				continue
			}
			switch t := r.types[k]; {
			case t == "BIGINT" || t == "INT64":
				row[k], r.err = strconv.ParseInt(raw, 10, 64)
			case t == "UINT64":
				row[k], r.err = strconv.ParseUint(raw, 10, 64)
			case t == "TIMESTAMP" || t == "TIMESTAMPTZ":
				stamp := strings.Replace(raw, " ", "T", 1)
				if !timestampZone.MatchString(stamp) {
					stamp += "Z"
				}
				row[k] = stamp
			case strings.HasPrefix(t, "DECIMAL("):
				row[k] = raw
			case t == "DOUBLE" || t == "REAL" || t == "FLOAT64" || t == "FLOAT32":
				// The coordinator sends non-finite floats as "NaN", "Infinity" and "-Infinity";
				// as json.Number they decode with Float64 like every other value in the column.
				row[k] = json.Number(raw)
			}
			if r.err != nil {
				break
			}
		}
	}
	if err := r.ctx.Err(); err != nil {
		r.err = err
	}
	if r.err != nil {
		if r.err == io.EOF {
			r.err = nil
			if r.expected != nil && r.received < *r.expected {
				r.err = fmt.Errorf("truncated NDJSON result: received %d of %d rows: %w", r.received, *r.expected, io.ErrUnexpectedEOF)
			}
		}
		r.Close()
		return false
	}
	r.received++
	r.row = row
	return true
}
func (r *Rows) Row() map[string]any { return r.row }
func (r *Rows) Err() error          { return r.err }
func (r *Rows) Close() error {
	if r.body == nil {
		return nil
	}
	err := r.body.Close()
	r.body = nil
	if r.ctx.Err() != nil {
		r.job.cleanup(r.ctx)
	}
	return err
}
