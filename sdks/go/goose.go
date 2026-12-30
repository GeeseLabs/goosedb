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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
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
	StatusCode  int
	Code        string
	Message     string
	Hint        string
	Suggestions []string
	NextAction  string
	Retryable   bool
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
	JobID       string
	State       string
	Code        string
	Message     string
	Hint        string
	Suggestions []string
	NextAction  string
}

func (e *JobError) Error() string {
	return fmt.Sprintf("job %s: %s", e.State, e.Message)
}

// ErrorEnvelope carries structured diagnostics returned by the coordinator.
type ErrorEnvelope struct {
	Code        string   `json:"code"`
	Category    string   `json:"category"`
	Message     string   `json:"message"`
	Hint        string   `json:"hint"`
	Suggestions []string `json:"suggestions"`
	NextAction  string   `json:"next_action"`
	Retryable   *bool    `json:"retryable"`
}

// TypedParam encodes an explicit SQL-typed query parameter for the coordinator.
type TypedParam struct {
	Type  string `json:"type"`
	Value any    `json:"value"`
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

// WriteOrigin identifies the writer authority attached to a job or dry-run query.
// It marshals to and from the coordinator wire forms: "adhoc", {"managed":"<owner>"}, or "override".
type WriteOrigin struct {
	kind  string
	owner string
}

// AdhocOrigin returns the default ad-hoc write origin ("adhoc").
func AdhocOrigin() WriteOrigin { return WriteOrigin{kind: "adhoc"} }

// ManagedOrigin returns a managed orchestrator write origin ({"managed": owner}).
func ManagedOrigin(owner string) WriteOrigin { return WriteOrigin{kind: "managed", owner: owner} }

// OverrideOrigin returns an explicit override write origin ("override").
func OverrideOrigin() WriteOrigin { return WriteOrigin{kind: "override"} }

// IsZero reports whether the WriteOrigin is unset.
func (o WriteOrigin) IsZero() bool { return o.kind == "" }

// Kind returns "adhoc", "managed", "override", or "" when unset.
func (o WriteOrigin) Kind() string { return o.kind }

// Owner returns the managed owner name for ManagedOrigin, or "" otherwise.
func (o WriteOrigin) Owner() string { return o.owner }

func (o WriteOrigin) MarshalJSON() ([]byte, error) {
	switch o.kind {
	case "", "adhoc":
		return []byte(`"adhoc"`), nil
	case "override":
		return []byte(`"override"`), nil
	case "managed":
		if strings.TrimSpace(o.owner) == "" {
			return nil, errors.New("goose: managed write_origin requires a non-empty owner")
		}
		return json.Marshal(struct {
			Managed string `json:"managed"`
		}{Managed: o.owner})
	default:
		return nil, fmt.Errorf("goose: invalid write_origin %q", o.kind)
	}
}

func (o *WriteOrigin) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*o = WriteOrigin{}
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		switch s {
		case "adhoc":
			*o = AdhocOrigin()
			return nil
		case "override":
			*o = OverrideOrigin()
			return nil
		default:
			return fmt.Errorf("goose: invalid write_origin %q", s)
		}
	}
	if trimmed[0] == '{' {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return err
		}
		rawOwner, ok := obj["managed"]
		if !ok || len(obj) != 1 {
			return fmt.Errorf("goose: invalid write_origin object %s", string(trimmed))
		}
		var owner string
		if err := json.Unmarshal(rawOwner, &owner); err != nil {
			return err
		}
		if strings.TrimSpace(owner) == "" {
			return errors.New("goose: managed write_origin requires a non-empty owner")
		}
		*o = ManagedOrigin(owner)
		return nil
	}
	return fmt.Errorf("goose: invalid write_origin %s", string(trimmed))
}

type QueryOptions struct {
	Inputs      map[string]string
	params      map[string]any
	key         string
	stageMode   string
	resultMode  string
	limits      *Limits
	writeOrigin *WriteOrigin
	ephemeral   bool
}
type QueryOption func(*QueryOptions)

// WithInputs binds aliases to job IDs or upload:<id> handles.
func WithInputs(inputs map[string]string) QueryOption {
	return func(o *QueryOptions) { o.Inputs = inputs }
}

// WithParams binds named SQL parameters. Binary slices ([]byte), floating-point
// values (float32/float64, including NaN and Inf), and time.Time are encoded as
// typed parameter objects so their SQL types are preserved. Fractional and
// out-of-range json.Number values are sent as exact text for CAST($name AS DECIMAL).
// Unsupported Go types return an error rather than being silently coerced.
func WithParams(params map[string]any) QueryOption {
	return func(o *QueryOptions) { o.params = params }
}
func WithStageExecutionMode(mode string) QueryOption {
	return func(o *QueryOptions) { o.stageMode = mode }
}

// WithResultMode selects coordinator result delivery ("auto", "stream", or "spill_parquet").
func WithResultMode(mode string) QueryOption {
	return func(o *QueryOptions) { o.resultMode = mode }
}
func WithIdempotencyKey(key string) QueryOption { return func(o *QueryOptions) { o.key = key } }
func WithLimits(limits Limits) QueryOption {
	return func(o *QueryOptions) {
		l := limits
		o.limits = &l
	}
}

// WithWriteOrigin sets the writer authority ("adhoc", {"managed": owner}, or "override").
func WithWriteOrigin(origin WriteOrigin) QueryOption {
	return func(o *QueryOptions) {
		v := origin
		o.writeOrigin = &v
	}
}

// WithEphemeral marks a read-only helper job as ephemeral so it is omitted from default
// job listings and isolated in the coordinator's ephemeral result cache.
func WithEphemeral(ephemeral bool) QueryOption {
	return func(o *QueryOptions) { o.ephemeral = ephemeral }
}

type UploadFormat string

const (
	Parquet UploadFormat = "parquet"
	Arrow   UploadFormat = "arrow"
	CSV     UploadFormat = "csv"
	TSV     UploadFormat = "tsv"
	JSON    UploadFormat = "json"
	JSONL   UploadFormat = "jsonl"
	NDJSON  UploadFormat = "ndjson"
	Goose   UploadFormat = "goose"
)

// UploadOptions configures Client.Upload.
type UploadOptions struct {
	sha256 string
}

// UploadOption mutates UploadOptions.
type UploadOption func(*UploadOptions)

// WithUploadSHA256 supplies a 64-character hex SHA-256 digest sent via X-Content-SHA256
// and verified against the coordinator's 201 UploadHandle.SHA256 receipt.
func WithUploadSHA256(hexDigest string) UploadOption {
	return func(o *UploadOptions) { o.sha256 = hexDigest }
}

type UploadHandle struct {
	UploadID      string       `json:"upload_id"`
	CoordinatorID string       `json:"coordinator_id"`
	Format        UploadFormat `json:"format"`
	Bytes         int64        `json:"bytes"`
	SHA256        string       `json:"sha256"`
	ExpiresAtMs   int64        `json:"expires_at_ms"`
}

// DryRunField describes an output column returned by POST /api/v1/query with dry_run=true.
type DryRunField struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// DryRunResult is the planning preview returned by Client.DryRun.
type DryRunResult struct {
	DryRun                    bool          `json:"dry_run"`
	Schema                    []DryRunField `json:"schema"`
	ReadOnly                  bool          `json:"read_only"`
	EstimatedScanBytes        *uint64       `json:"estimated_scan_bytes"`
	EstimatedRows             *uint64       `json:"estimated_rows"`
	PlanSummary               string        `json:"plan_summary"`
	DefaultStageExecutionMode string        `json:"default_stage_execution_mode,omitempty"`
}

func (c *Client) coordinatorID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.coordinator
}

func normalizeUploadFormat(format UploadFormat) UploadFormat {
	if strings.EqualFold(strings.TrimSpace(string(format)), "ndjson") {
		return JSONL
	}
	return format
}

func isHexSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func hashUploadReader(body io.Reader) (string, error) {
	if body == nil {
		return "", nil
	}
	if buf, ok := body.(*bytes.Buffer); ok {
		sum := sha256.Sum256(buf.Bytes())
		return hex.EncodeToString(sum[:]), nil
	}
	rs, ok := body.(io.ReadSeeker)
	if !ok {
		return "", nil
	}
	pos, err := rs.Seek(0, io.SeekCurrent)
	if err != nil {
		return "", nil
	}
	h := sha256.New()
	if _, err := io.Copy(h, rs); err != nil {
		return "", fmt.Errorf("hash upload input: %w", err)
	}
	if _, err := rs.Seek(pos, io.SeekStart); err != nil {
		return "", fmt.Errorf("rewind upload input: %w", err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// Upload stages raw bytes on the coordinator (POST /api/v1/uploads).
// Seekable readers (*bytes.Reader, *strings.Reader, *os.File, io.ReadSeeker) and *bytes.Buffer
// automatically compute X-Content-SHA256 unless WithUploadSHA256 is supplied; when a digest is
// known, the coordinator's 201 UploadHandle.SHA256 receipt is verified against it.
func (c *Client) Upload(ctx context.Context, body io.Reader, format UploadFormat, opts ...UploadOption) (*UploadHandle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var o UploadOptions
	for _, opt := range opts {
		opt(&o)
	}
	var expectedSHA256 string
	if o.sha256 != "" {
		trimmed := strings.TrimSpace(o.sha256)
		if !isHexSHA256(trimmed) {
			return nil, errors.New("X-Content-SHA256 must be a 64-character hex SHA-256 digest")
		}
		expectedSHA256 = strings.ToLower(trimmed)
	} else {
		var err error
		expectedSHA256, err = hashUploadReader(body)
		if err != nil {
			return nil, err
		}
	}
	var extra http.Header
	if expectedSHA256 != "" {
		extra = http.Header{"X-Content-SHA256": {expectedSHA256}}
	}
	wireFormat := normalizeUploadFormat(format)
	path := "/uploads?format=" + url.QueryEscape(string(wireFormat))
	res, err := c.send(ctx, http.MethodPost, path, body, sendOpts{
		coord:        c.coordinatorID(),
		accept:       "application/json",
		apiRoot:      true,
		contentType:  "application/octet-stream",
		extraHeaders: extra,
		pinCoord:     true,
	})
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	var handle UploadHandle
	if err = json.NewDecoder(io.LimitReader(res.Body, maxErrorBodyBytes)).Decode(&handle); err != nil {
		return nil, err
	}
	if !jobIDText.MatchString(handle.UploadID) || !strings.HasPrefix(handle.UploadID, "upl_") ||
		handle.CoordinatorID == "" || !isHexSHA256(handle.SHA256) {
		return nil, errors.New("invalid upload handle")
	}
	handle.SHA256 = strings.ToLower(handle.SHA256)
	if expectedSHA256 != "" && handle.SHA256 != expectedSHA256 {
		return nil, fmt.Errorf("upload SHA-256 verification failed: expected %s, got %s", expectedSHA256, handle.SHA256)
	}
	return &handle, nil
}

func (c *Client) DeleteUpload(ctx context.Context, id string) error {
	if !jobIDText.MatchString(id) || !strings.HasPrefix(id, "upl_") {
		return errors.New("invalid upload ID")
	}
	res, err := c.send(ctx, http.MethodDelete, "/uploads/"+id, nil, sendOpts{
		coord:    c.coordinatorID(),
		accept:   "application/json",
		apiRoot:  true,
		pinCoord: true,
	})
	if err != nil {
		return err
	}
	return res.Body.Close()
}

func (c *Client) deleteUploadQuietly(ctx context.Context, id, coord string) {
	if !jobIDText.MatchString(id) || !strings.HasPrefix(id, "upl_") {
		return
	}
	if coord == "" {
		coord = c.coordinatorID()
	}
	delCtx, done := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer done()
	res, err := c.send(delCtx, http.MethodDelete, "/uploads/"+id, nil, sendOpts{
		coord:    coord,
		accept:   "application/json",
		apiRoot:  true,
		pinCoord: true,
	})
	if err == nil && res != nil {
		_ = res.Body.Close()
	}
}

type Field struct {
	Name     string `json:"name"`
	DataType string `json:"data_type"`
}

var timestampZone = regexp.MustCompile(`(Z|[+-]\d\d:\d\d)$`)
var jobIDText = regexp.MustCompile("^[A-Za-z0-9_-]{1,64}$")
var jobReadPath = regexp.MustCompile(`^/[A-Za-z0-9_-]{1,64}(/results)?(\?.*)?$`)

// JobRecord is an alias for Record matching the coordinator job record wire schema.
type JobRecord = Record

type Record struct {
	TotalRows     *uint64        `json:"total_rows"`
	JobID         string         `json:"job_id"`
	State         string         `json:"state"`
	Progress      map[string]any `json:"progress"`
	Schema        []Field        `json:"schema"`
	Coordinator   string         `json:"coordinator_id"`
	WriteOrigin   WriteOrigin    `json:"write_origin,omitempty"`
	Ephemeral     bool           `json:"ephemeral,omitempty"`
	Error         string         `json:"error"`
	ErrorCode     string         `json:"error_code"`
	ErrorEnvelope *ErrorEnvelope `json:"error_envelope,omitempty"`
}
type Job struct {
	client *Client
	id     string
	coord  string
	stream bool
	mu     sync.Mutex
	record Record
	stop   func() bool
}

func (j *Job) ID() string    { return j.id }
func (j *Job) State() string { j.mu.Lock(); defer j.mu.Unlock(); return j.record.State }
func (j *Job) WriteOrigin() WriteOrigin {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.record.WriteOrigin
}
func (j *Job) Ephemeral() bool { j.mu.Lock(); defer j.mu.Unlock(); return j.record.Ephemeral }
func (j *Job) Record() Record  { j.mu.Lock(); defer j.mu.Unlock(); return j.record }
func terminal(state string) bool {
	return state == "FAILED" || state == "CANCELLED" || state == "SUCCEEDED"
}

type sendOpts struct {
	coord        string
	accept       string
	apiRoot      bool
	contentType  string
	extraHeaders http.Header
	pinCoord     bool
}

func (c *Client) request(ctx context.Context, method, path string, body []byte, coord, accept string) (*http.Response, error) {
	ct := ""
	if method == http.MethodPost {
		ct = "application/json"
	}
	return c.send(ctx, method, path, bytes.NewReader(body), sendOpts{
		coord:       coord,
		accept:      accept,
		contentType: ct,
	})
}

func (c *Client) send(ctx context.Context, method, path string, body io.Reader, opts sendOpts) (*http.Response, error) {
	base := c.endpoint
	if opts.apiRoot {
		base = strings.TrimSuffix(base, "/jobs")
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, body)
	if err != nil {
		return nil, err
	}
	req.Header = c.headers.Clone()
	req.Header.Set("Accept", opts.accept)
	if opts.accept == "application/x-ndjson" {
		req.Header.Set("X-Goose-Schema-Framing", "first-line")
	}
	if opts.contentType != "" && body != nil {
		req.Header.Set("Content-Type", opts.contentType)
	}
	for k, vals := range opts.extraHeaders {
		req.Header[http.CanonicalHeaderKey(k)] = append([]string(nil), vals...)
	}
	c.mu.Lock()
	affinity := opts.coord
	if affinity == "" {
		affinity = c.coordinator
	}
	c.mu.Unlock()
	coord := opts.coord
	if opts.pinCoord && coord == "" {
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
	jobRead := !opts.apiRoot && method == http.MethodGet &&
		(res.StatusCode == http.StatusOK || res.StatusCode == http.StatusAccepted) &&
		jobReadPath.MatchString(path)
	if coord != "" && id != "" && id != coord && !jobRead {
		res.Body.Close()
		return nil, errors.New("job coordinator changed")
	}
	if res.StatusCode/100 != 2 {
		defer res.Body.Close()
		var nested struct {
			Error ErrorEnvelope `json:"error"`
		}
		var flat struct {
			Error       string   `json:"error"`
			Code        string   `json:"error_code"`
			Hint        string   `json:"hint"`
			Suggestions []string `json:"suggestions"`
			NextAction  string   `json:"next_action"`
		}
		defaultRetryable := res.StatusCode == http.StatusTooManyRequests ||
			res.StatusCode == http.StatusBadGateway ||
			res.StatusCode == http.StatusServiceUnavailable ||
			res.StatusCode == http.StatusGatewayTimeout
		e := &Error{StatusCode: res.StatusCode, Retryable: defaultRetryable}
		data, err := io.ReadAll(io.LimitReader(res.Body, maxErrorBodyBytes+1))
		if err == nil && len(data) <= maxErrorBodyBytes {
			if json.Unmarshal(data, &nested) == nil && nested.Error.Message != "" {
				e.Code = nested.Error.Code
				e.Message = nested.Error.Message
				e.Hint = nested.Error.Hint
				e.Suggestions = nested.Error.Suggestions
				e.NextAction = nested.Error.NextAction
				if nested.Error.Retryable != nil {
					e.Retryable = *nested.Error.Retryable
				}
			} else if json.Unmarshal(data, &flat) == nil && flat.Error != "" {
				e.Code = flat.Code
				e.Message = flat.Error
				e.Hint = flat.Hint
				e.Suggestions = flat.Suggestions
				e.NextAction = flat.NextAction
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

func decodeRecord(body io.Reader, coordHeader string) (Record, error) {
	var r Record
	dec := json.NewDecoder(io.LimitReader(body, maxJobRecordBytes))
	dec.UseNumber()
	err := dec.Decode(&r)
	if err == nil && !jobIDText.MatchString(r.JobID) {
		err = errors.New("invalid job ID")
	}
	if err == nil && r.State == "" {
		err = errors.New("missing job state")
	}
	if r.Coordinator == "" {
		r.Coordinator = coordHeader
	}
	return r, err
}

func (c *Client) record(ctx context.Context, method, path string, body []byte, coord string) (Record, error) {
	res, err := c.request(ctx, method, path, body, coord, "application/json")
	if err != nil {
		return Record{}, err
	}
	defer res.Body.Close()
	return decodeRecord(res.Body, res.Header.Get("X-Goose-Coordinator-Id"))
}

func encodeFloatParam(sqlType string, v float64, bitSize int) TypedParam {
	switch {
	case math.IsNaN(v):
		return TypedParam{Type: sqlType, Value: "NaN"}
	case math.IsInf(v, 1):
		return TypedParam{Type: sqlType, Value: "Infinity"}
	case math.IsInf(v, -1):
		return TypedParam{Type: sqlType, Value: "-Infinity"}
	default:
		return TypedParam{Type: sqlType, Value: strconv.FormatFloat(v, 'g', -1, bitSize)}
	}
}

func encodeParam(name string, value any) (any, error) {
	switch v := value.(type) {
	case nil:
		return nil, nil
	case TypedParam:
		if strings.TrimSpace(v.Type) == "" {
			return nil, fmt.Errorf("goose: parameter %q has empty TypedParam.Type", name)
		}
		return v, nil
	case *TypedParam:
		if v == nil {
			return nil, nil
		}
		return encodeParam(name, *v)
	case bool:
		return v, nil
	case *bool:
		if v == nil {
			return nil, nil
		}
		return *v, nil
	case string:
		return v, nil
	case *string:
		if v == nil {
			return nil, nil
		}
		return *v, nil
	case []byte:
		if v == nil {
			return TypedParam{Type: "BINARY", Value: nil}, nil
		}
		return TypedParam{Type: "BINARY", Value: hex.EncodeToString(v)}, nil
	case int:
		return int64(v), nil
	case *int:
		if v == nil {
			return nil, nil
		}
		return int64(*v), nil
	case int8:
		return int64(v), nil
	case *int8:
		if v == nil {
			return nil, nil
		}
		return int64(*v), nil
	case int16:
		return int64(v), nil
	case *int16:
		if v == nil {
			return nil, nil
		}
		return int64(*v), nil
	case int32:
		return int64(v), nil
	case *int32:
		if v == nil {
			return nil, nil
		}
		return int64(*v), nil
	case int64:
		return v, nil
	case *int64:
		if v == nil {
			return nil, nil
		}
		return *v, nil
	case uint:
		return uint64(v), nil
	case *uint:
		if v == nil {
			return nil, nil
		}
		return uint64(*v), nil
	case uint8:
		return uint64(v), nil
	case *uint8:
		if v == nil {
			return nil, nil
		}
		return uint64(*v), nil
	case uint16:
		return uint64(v), nil
	case *uint16:
		if v == nil {
			return nil, nil
		}
		return uint64(*v), nil
	case uint32:
		return uint64(v), nil
	case *uint32:
		if v == nil {
			return nil, nil
		}
		return uint64(*v), nil
	case uint64:
		return v, nil
	case *uint64:
		if v == nil {
			return nil, nil
		}
		return *v, nil
	case float32:
		return encodeFloatParam("FLOAT32", float64(v), 32), nil
	case *float32:
		if v == nil {
			return nil, nil
		}
		return encodeFloatParam("FLOAT32", float64(*v), 32), nil
	case float64:
		return encodeFloatParam("DOUBLE", v, 64), nil
	case *float64:
		if v == nil {
			return nil, nil
		}
		return encodeFloatParam("DOUBLE", *v, 64), nil
	case time.Time:
		return TypedParam{Type: "TIMESTAMPTZ", Value: v.UTC().Truncate(time.Microsecond).Format("2006-01-02T15:04:05.999999Z")}, nil
	case *time.Time:
		if v == nil {
			return nil, nil
		}
		return TypedParam{Type: "TIMESTAMPTZ", Value: v.UTC().Truncate(time.Microsecond).Format("2006-01-02T15:04:05.999999Z")}, nil
	case json.Number:
		// JSON numbers outside the coordinator's integer range pass through float64.
		_, signedErr := v.Int64()
		_, unsignedErr := strconv.ParseUint(v.String(), 10, 64)
		if signedErr != nil && unsignedErr != nil {
			if v == "" {
				return nil, fmt.Errorf("json: invalid number literal %q", v)
			}
			if _, err := json.Marshal(v); err != nil {
				return nil, err
			}
			return v.String(), nil
		}
		return v, nil
	case *json.Number:
		if v == nil {
			return nil, nil
		}
		return encodeParam(name, *v)
	default:
		return nil, fmt.Errorf("goose: unsupported parameter %q type %T", name, value)
	}
}

// isStreamPreflightRejection reports that the coordinator rejected an unstreamable
// statement before creating a job. Retains the exact legacy preflight messages for
// rolling upgrades against older coordinators.
func isStreamPreflightRejection(err error) bool {
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		return false
	}
	if apiErr.Code == "stream_unsupported" {
		return true
	}
	if apiErr.StatusCode != http.StatusBadRequest {
		return false
	}
	if apiErr.Code != "invalid_sql" && apiErr.Code != "invalid_request" {
		return false
	}
	return apiErr.Message == "Invalid result_mode" ||
		apiErr.Message == "stream result_mode requires a single read-only statement" ||
		apiErr.Message == "stream_arrow requires a single read-only statement"
}

func jobFailure(r Record) *JobError {
	je := &JobError{
		JobID:   r.JobID,
		State:   r.State,
		Code:    r.ErrorCode,
		Message: r.Error,
	}
	if r.ErrorEnvelope != nil {
		if je.Code == "" {
			je.Code = r.ErrorEnvelope.Code
		}
		if je.Message == "" {
			je.Message = r.ErrorEnvelope.Message
		}
		je.Hint = r.ErrorEnvelope.Hint
		je.Suggestions = r.ErrorEnvelope.Suggestions
		je.NextAction = r.ErrorEnvelope.NextAction
	}
	return je
}

func isDefinitePreCreationRejection(err error) bool {
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		return false
	}
	return apiErr.StatusCode >= 400 &&
		apiErr.StatusCode < 500 &&
		apiErr.StatusCode != http.StatusRequestTimeout &&
		!apiErr.Retryable
}

func (c *Client) buildQueryPayload(sql string, o *QueryOptions, dryRun bool) (map[string]any, error) {
	payload := map[string]any{"sql": sql}
	if dryRun {
		payload["dry_run"] = true
	} else {
		if o.key == "" {
			var b [16]byte
			if _, err := rand.Read(b[:]); err != nil {
				return nil, err
			}
			b[6] = b[6]&15 | 64
			b[8] = b[8]&63 | 128
			o.key = fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
		}
		payload["wait_ms"] = 0
		payload["idempotency_key"] = o.key
		if o.resultMode != "" {
			payload["result_mode"] = o.resultMode
		}
	}
	if len(o.Inputs) != 0 {
		payload["inputs"] = o.Inputs
	}
	if o.stageMode != "" {
		payload["stage_execution_mode"] = o.stageMode
	}
	if o.limits != nil && !o.limits.empty() {
		payload["limits"] = o.limits
	}
	if o.writeOrigin != nil {
		payload["write_origin"] = *o.writeOrigin
	}
	if o.ephemeral {
		payload["ephemeral"] = true
	}
	if o.params != nil {
		params := make(map[string]any, len(o.params))
		for name, value := range o.params {
			encoded, err := encodeParam(name, value)
			if err != nil {
				return nil, err
			}
			params[name] = encoded
		}
		payload["params"] = params
	}
	if c.workspace != nil {
		payload["workspace"] = c.workspace
	}
	return payload, nil
}

// DryRun validates and plans sql via POST /api/v1/query with dry_run=true without executing it.
func (c *Client) DryRun(ctx context.Context, sql string, opts ...QueryOption) (*DryRunResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var o QueryOptions
	for _, opt := range opts {
		opt(&o)
	}
	payload, err := c.buildQueryPayload(sql, &o, true)
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	submitCoord := ""
	if len(o.Inputs) != 0 {
		submitCoord = c.coordinatorID()
	}
	res, err := c.send(ctx, http.MethodPost, "/query", bytes.NewReader(body), sendOpts{
		coord:       submitCoord,
		accept:      "application/json",
		apiRoot:     true,
		contentType: "application/json",
	})
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	var preview DryRunResult
	if err = json.NewDecoder(io.LimitReader(res.Body, maxJobRecordBytes)).Decode(&preview); err != nil {
		return nil, err
	}
	if !preview.DryRun {
		return nil, errors.New("invalid dry-run response")
	}
	return &preview, nil
}

func (c *Client) Submit(ctx context.Context, sql string, opts ...QueryOption) (*Job, error) {
	return c.submitWithCoordinator(ctx, sql, "", opts...)
}

func (c *Client) submitWithCoordinator(ctx context.Context, sql, pinnedCoord string, opts ...QueryOption) (*Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var o QueryOptions
	for _, opt := range opts {
		opt(&o)
	}
	payload, err := c.buildQueryPayload(sql, &o, false)
	if err != nil {
		return nil, err
	}
	submitOnce := func(body []byte, submitCoord string) (Record, error) {
		if err := ctx.Err(); err != nil {
			return Record{}, err
		}
		// The acknowledgement outlives ctx so that a cancellation during submission can still
		// learn the job ID and cancel the remote job. The caller does not wait for it.
		type ack struct {
			r   Record
			err error
		}
		acked := make(chan ack, 1)
		go func() {
			actx, done := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer done()
			r, err := c.record(actx, "POST", "", body, submitCoord)
			acked <- ack{r, err}
		}()
		select {
		case a := <-acked:
			return a.r, a.err
		case <-ctx.Done():
			go func() {
				if a := <-acked; a.err == nil && !terminal(a.r.State) {
					(&Job{client: c, record: a.r, id: a.r.JobID, coord: a.r.Coordinator}).cleanup(ctx)
				}
			}()
			return Record{}, ctx.Err()
		}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	submitCoord := pinnedCoord
	if submitCoord == "" && len(o.Inputs) != 0 {
		submitCoord = c.coordinatorID()
	}
	streaming := o.resultMode == "stream"
	r, err := submitOnce(body, submitCoord)
	if err != nil && streaming && isStreamPreflightRejection(err) {
		delete(payload, "result_mode")
		streaming = false
		body, err = json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		r, err = submitOnce(body, submitCoord)
	}
	if err != nil {
		return nil, err
	}
	j := &Job{client: c, record: r, id: r.JobID, coord: r.Coordinator, stream: streaming}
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

// RunWithUpload executes sql referencing a staged UploadHandle under alias, attaches a
// deterministic idempotency_key ("upl-" + handle.UploadID unless overridden via WithIdempotencyKey),
// and calls DELETE /api/v1/uploads/{id} ONLY after a confirmed terminal job state
// (SUCCEEDED, FAILED, CANCELLED) or a definite non-retryable 4xx pre-creation rejection.
// Unknown transport failures, 5xx, 408/429, and context cancellations/deadlines preserve the
// staged upload so retries remain deterministic.
func (c *Client) RunWithUpload(ctx context.Context, handle *UploadHandle, alias, sql string, opts ...QueryOption) ([]map[string]any, error) {
	if handle == nil || !jobIDText.MatchString(handle.UploadID) || !strings.HasPrefix(handle.UploadID, "upl_") || handle.CoordinatorID == "" {
		return nil, errors.New("invalid upload handle")
	}
	if strings.TrimSpace(alias) == "" {
		return nil, errors.New("upload alias must not be empty")
	}
	var merged QueryOptions
	for _, opt := range opts {
		opt(&merged)
	}
	inputs := make(map[string]string, len(merged.Inputs)+1)
	for k, v := range merged.Inputs {
		inputs[k] = v
	}
	inputs[alias] = "upload:" + handle.UploadID
	callOpts := make([]QueryOption, 0, len(opts)+2)
	callOpts = append(callOpts, opts...)
	callOpts = append(callOpts, WithInputs(inputs))
	if merged.key == "" {
		callOpts = append(callOpts, WithIdempotencyKey("upl-"+handle.UploadID))
	}
	job, err := c.submitWithCoordinator(ctx, sql, handle.CoordinatorID, callOpts...)
	if err != nil {
		if ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) && isDefinitePreCreationRejection(err) {
			c.deleteUploadQuietly(ctx, handle.UploadID, handle.CoordinatorID)
		}
		return nil, err
	}
	rows, err := job.Rows(ctx)
	if err != nil {
		if ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			var jobErr *JobError
			if (errors.As(err, &jobErr) && terminal(jobErr.State)) || terminal(job.State()) {
				c.deleteUploadQuietly(ctx, handle.UploadID, handle.CoordinatorID)
			}
		}
		return nil, err
	}
	defer rows.Close()
	var result []map[string]any
	for rows.Next() {
		result = append(result, rows.Row())
	}
	if err := rows.Err(); err != nil {
		if ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			var jobErr *JobError
			if (errors.As(err, &jobErr) && terminal(jobErr.State)) || terminal(job.State()) {
				c.deleteUploadQuietly(ctx, handle.UploadID, handle.CoordinatorID)
			}
		}
		return nil, err
	}
	if ctx.Err() == nil {
		c.deleteUploadQuietly(ctx, handle.UploadID, handle.CoordinatorID)
	}
	return result, nil
}
func (j *Job) finishStream(ctx context.Context, complete bool) {
	j.mu.Lock()
	// If the callback already started, it owns cancellation.
	stopped := j.stop != nil && j.stop()
	j.stop = nil
	running := !terminal(j.record.State)
	j.mu.Unlock()
	if stopped && running && !complete {
		j.cleanup(ctx)
	}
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
			return jobFailure(r)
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
	stream   bool
}

func (j *Job) openResultResponse(ctx context.Context) (*http.Response, error) {
	if !j.stream {
		if err := j.Wait(ctx); err != nil {
			return nil, err
		}
		res, err := j.client.request(ctx, "GET", "/"+j.id+"/results", nil, j.coord, "application/x-ndjson")
		if err != nil && ctx.Err() != nil {
			j.cleanup(ctx)
		}
		return res, err
	}
	for {
		j.mu.Lock()
		r := j.record
		j.mu.Unlock()
		if r.State == "FAILED" || r.State == "CANCELLED" {
			return nil, jobFailure(r)
		}
		wait := 5 * time.Second
		if timeout := j.client.http.Timeout; timeout > 0 && timeout/2 < wait {
			wait = timeout / 2
		}
		path := "/" + j.id + "/results?wait_ms=" + strconv.FormatInt(wait.Milliseconds(), 10)
		res, err := j.client.request(ctx, "GET", path, nil, j.coord, "application/x-ndjson")
		if err != nil {
			return nil, err
		}
		if res.StatusCode != http.StatusAccepted {
			return res, nil
		}
		rec, decErr := decodeRecord(res.Body, res.Header.Get("X-Goose-Coordinator-Id"))
		res.Body.Close()
		if decErr != nil {
			return nil, decErr
		}
		if rec.JobID != j.id {
			return nil, errors.New("unexpected job ID")
		}
		j.mu.Lock()
		if !terminal(j.record.State) {
			j.record = rec
		}
		if terminal(j.record.State) && j.stop != nil {
			j.stop()
			j.stop = nil
		}
		j.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
}

func (j *Job) Rows(ctx context.Context) (*Rows, error) {
	res, err := j.openResultResponse(ctx)
	if err == nil && strings.Split(res.Header.Get("Content-Type"), ";")[0] != "application/x-ndjson" {
		res.Body.Close()
		err = errors.New("expected NDJSON results")
	}
	if err != nil {
		if j.stream {
			j.finishStream(ctx, false)
		}
		return nil, err
	}
	j.mu.Lock()
	schema, expected := j.record.Schema, j.record.TotalRows
	if len(schema) == 0 {
		if raw := res.Header.Get("X-Goose-Schema"); raw != "" {
			var headerSchema []Field
			if json.Unmarshal([]byte(raw), &headerSchema) == nil && len(headerSchema) > 0 {
				schema = headerSchema
				j.record.Schema = headerSchema
			}
		}
	}
	j.mu.Unlock()
	dec := json.NewDecoder(res.Body)
	dec.UseNumber()
	rows := &Rows{expected: expected, body: res.Body, dec: dec, job: j, ctx: ctx, stream: j.stream}
	if strings.EqualFold(res.Header.Get("X-Goose-Schema-Framing"), "first-line") {
		// A schema too large for a response header arrives as the first NDJSON line instead.
		var frame struct {
			Schema *[]Field `json:"__goose_schema__"`
		}
		err := dec.Decode(&frame)
		if err == io.EOF {
			err = fmt.Errorf("truncated NDJSON result: missing schema frame: %w", io.ErrUnexpectedEOF)
		} else if err == nil && frame.Schema == nil {
			err = errors.New("invalid NDJSON schema frame")
		}
		if err != nil {
			err = rows.failure(err)
			rows.Close()
			return nil, err
		}
		schema = *frame.Schema
		j.mu.Lock()
		j.record.Schema = schema
		j.mu.Unlock()
	}
	rows.types = fieldTypes(schema)
	return rows, nil
}

// fieldTypes maps NDJSON keys to SQL types. Duplicate column names use the same
// suffixes as the coordinator's NDJSON writer.
func fieldTypes(schema []Field) map[string]string {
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
	return types
}

// failure prefers the context or terminal job error over the decoding error it caused.
func (r *Rows) failure(err error) error {
	if ctxErr := r.ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if r.stream && r.job != nil {
		checkCtx, done := context.WithTimeout(context.WithoutCancel(r.ctx), 2*time.Second)
		rec, pollErr := r.job.poll(checkCtx, "GET", "")
		done()
		if pollErr == nil && (rec.State == "FAILED" || rec.State == "CANCELLED") {
			return jobFailure(rec)
		}
	}
	return err
}
func (c *Client) Query(ctx context.Context, sql string, opts ...QueryOption) (*Rows, error) {
	j, err := c.Submit(ctx, sql, opts...)
	if err != nil {
		return nil, err
	}
	return j.Rows(ctx)
}

// QueryStream submits sql with result_mode="stream" and returns a live NDJSON
// row stream without waiting for the full result to materialize first.
func (c *Client) QueryStream(ctx context.Context, sql string, opts ...QueryOption) (*Rows, error) {
	all := make([]QueryOption, 0, len(opts)+1)
	all = append(all, opts...)
	all = append(all, WithResultMode("stream"))
	j, err := c.Submit(ctx, sql, all...)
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
			if t := r.types[k]; t == "BINARY" || t == "VARBINARY" {
				raw, ok := v.(string)
				if !ok {
					r.err = errors.New("invalid binary result")
					break
				}
				row[k], r.err = hex.DecodeString(raw)
				if r.err != nil {
					break
				}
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
		} else {
			r.err = r.failure(r.err)
		}
		r.close(r.err == nil)
		return false
	}
	r.received++
	r.row = row
	return true
}
func (r *Rows) Row() map[string]any { return r.row }
func (r *Rows) Err() error          { return r.err }
func (r *Rows) Close() error        { return r.close(false) }
func (r *Rows) close(complete bool) error {
	if r.body == nil {
		return nil
	}
	err := r.body.Close()
	r.body = nil
	if r.stream {
		r.job.finishStream(r.ctx, complete)
	} else if r.ctx.Err() != nil {
		r.job.cleanup(r.ctx)
	}
	return err
}
