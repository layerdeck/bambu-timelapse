// Package layerdeck delivers observed printer lifecycle reports to Material.
package layerdeck

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	terminalBodyLimit = 4096
	privateDirPerm    = 0o700
	privateFilePerm   = 0o600
	randomBytes       = 16
	publicationTries  = 4
	maxTerminalStatus = 499
	retryInitial      = 100 * time.Millisecond
	retryMaximum      = time.Minute
)

var ErrStopped = errors.New("layerdeck worker is stopped")

// TerminalState prevents callers from using Material's non-terminal states
// for a report that is only emitted once the printer reaches an outcome.
type TerminalState string

const (
	StateCompleted TerminalState = "completed"
	StateFailed    TerminalState = "failed"
	StateCancelled TerminalState = "cancelled"
)

// Report is Material's bridge-only lifecycle request. Empty optional fields
// are omitted so a recovered print does not claim timestamps it never saw.
type Report struct {
	GCodeHash     string        `json:"gcode_hash"`
	PlateName     string        `json:"plate_name"`
	Engine        string        `json:"engine,omitempty"`
	SlicerVersion string        `json:"slicer_version,omitempty"`
	PrinterID     string        `json:"printer_id,omitempty"`
	State         TerminalState `json:"state"`
	StartedAt     *time.Time    `json:"started_at,omitempty"`
	EndedAt       *time.Time    `json:"ended_at,omitempty"`
	Result        string        `json:"result,omitempty"`
	FailureLayer  *int          `json:"failure_layer,omitempty"`
}

// MarshalJSON fixes the source and keeps consumptions explicit even when a
// caller uses the zero slice in a struct literal.
func (r Report) MarshalJSON() ([]byte, error) {
	type payload struct {
		Source        string        `json:"source"`
		GCodeHash     string        `json:"gcode_hash"`
		PlateName     string        `json:"plate_name"`
		Engine        string        `json:"engine,omitempty"`
		SlicerVersion string        `json:"slicer_version,omitempty"`
		PrinterID     string        `json:"printer_id,omitempty"`
		State         TerminalState `json:"state"`
		StartedAt     *time.Time    `json:"started_at,omitempty"`
		EndedAt       *time.Time    `json:"ended_at,omitempty"`
		Result        string        `json:"result,omitempty"`
		FailureLayer  *int          `json:"failure_layer,omitempty"`
		Consumptions  []struct{}    `json:"consumptions"`
	}
	return json.Marshal(payload{
		Source: "bridge", GCodeHash: r.GCodeHash, PlateName: r.PlateName, Engine: r.Engine,
		SlicerVersion: r.SlicerVersion, PrinterID: r.PrinterID, State: r.State, StartedAt: r.StartedAt,
		EndedAt: r.EndedAt, Result: r.Result, FailureLayer: r.FailureLayer, Consumptions: make([]struct{}, 0),
	})
}

func (r Report) valid() error {
	if r.GCodeHash == "" {
		return errors.New("gcode hash is required")
	}
	if r.PlateName == "" {
		return errors.New("plate name is required")
	}
	switch r.State {
	case StateCompleted, StateFailed, StateCancelled:
		return nil
	default:
		return fmt.Errorf("terminal state %q is invalid", r.State)
	}
}

// DeliveryError distinguishes a retryable remote problem from a report that
// Material has rejected permanently.
type DeliveryError struct {
	Status    int
	Body      string
	Retryable bool
	err       error
}

func (e *DeliveryError) Error() string {
	if e.err != nil {
		return fmt.Sprintf("layerdeck: %v", e.err)
	}
	return fmt.Sprintf("layerdeck: HTTP %d: %s", e.Status, e.Body)
}

func (e *DeliveryError) Unwrap() error { return e.err }

// Sender lets the durable worker be tested without an HTTP server.
type Sender interface {
	Send(context.Context, Report) error
}

// SenderFunc adapts a function to Sender.
type SenderFunc func(context.Context, Report) error

func (f SenderFunc) Send(ctx context.Context, report Report) error { return f(ctx, report) }

// Client posts reports to Material.
type Client struct {
	endpoint *url.URL
	token    string
	timeout  time.Duration
	http     *http.Client
}

// NewClient joins Material's prints endpoint onto an API origin or base path.
func NewClient(baseURL, token string, timeout time.Duration) (*Client, error) {
	base, err := url.ParseRequestURI(baseURL)
	if err != nil || base.Scheme == "" || base.Host == "" {
		return nil, fmt.Errorf("layerdeck api URL: %q is invalid", baseURL)
	}
	if timeout <= 0 {
		return nil, errors.New("layerdeck request timeout must be positive")
	}
	endpoint := *base
	endpoint.Path = strings.TrimRight(base.Path, "/") + "/v1/prints"
	endpoint.RawPath = ""
	return &Client{endpoint: &endpoint, token: token, timeout: timeout, http: &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// Send applies the configured deadline to the full HTTP exchange.
func (c *Client) Send(ctx context.Context, report Report) error {
	if err := report.valid(); err != nil {
		return &DeliveryError{err: err}
	}
	body, err := json.Marshal(report)
	if err != nil {
		return &DeliveryError{err: err}
	}
	requestCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, c.endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return &DeliveryError{err: err}
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	response, err := c.http.Do(req)
	if err != nil {
		return &DeliveryError{Retryable: true, err: err}
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode == http.StatusOK || response.StatusCode == http.StatusCreated {
		return nil
	}
	payload, _ := io.ReadAll(io.LimitReader(response.Body, terminalBodyLimit))
	return &DeliveryError{Status: response.StatusCode, Body: string(payload), Retryable: !terminalStatus(response.StatusCode)}
}

func terminalStatus(status int) bool {
	return status >= http.StatusBadRequest && status <= maxTerminalStatus && status != http.StatusTooManyRequests
}

// TerminalFailure keeps enough remote context for an operator to inspect a
// parked report without ever storing the bearer token or request headers.
type TerminalFailure struct {
	Status int    `json:"status"`
	Body   string `json:"body,omitempty"`
	Error  string `json:"error,omitempty"`
}

// Envelope is one on-disk report. CreatedAt gives replay a stable order and
// Attempts records retry history across restarts.
type Envelope struct {
	CreatedAt time.Time        `json:"created_at"`
	Order     string           `json:"order"`
	Attempts  int              `json:"attempts"`
	Report    Report           `json:"report"`
	Terminal  *TerminalFailure `json:"terminal,omitempty"`
	path      string
}

// Outbox owns the dedicated staging subtree, separate from media failures.
type Outbox struct {
	root    string
	pending string
	parked  string
	name    func(time.Time) (string, error)
	syncDir func(string) error
	// beforePublish exists for a deterministic admission/shutdown regression.
	// Production leaves it nil; it runs after durable temp content and before
	// the final exclusive publication step.
	beforePublish func()
}

// NewOutbox creates the durable queue under STAGING_DIR/layerdeck.
func NewOutbox(stagingDir string) (*Outbox, error) {
	return newOutboxWithSync(stagingDir, syncDirectory)
}

func newOutboxWithSync(stagingDir string, syncDir func(string) error) (*Outbox, error) {
	root := filepath.Join(stagingDir, "layerdeck")
	outbox := &Outbox{
		root: root, pending: filepath.Join(root, "pending"), parked: filepath.Join(root, "parked"),
		syncDir: syncDir,
	}
	rootCreated, err := prepareOutboxDirectory(outbox.root)
	if err != nil {
		return nil, err
	}
	if rootCreated {
		if err := outbox.syncDir(stagingDir); err != nil {
			return nil, fmt.Errorf("sync layerdeck outbox parent directory: %w", err)
		}
	}
	pendingCreated, err := prepareOutboxDirectory(outbox.pending)
	if err != nil {
		return nil, err
	}
	parkedCreated, err := prepareOutboxDirectory(outbox.parked)
	if err != nil {
		return nil, err
	}
	if pendingCreated || parkedCreated {
		if err := outbox.syncDir(outbox.root); err != nil {
			return nil, fmt.Errorf("sync layerdeck outbox directory: %w", err)
		}
	}
	outbox.name = envelopeName
	return outbox, nil
}

func prepareOutboxDirectory(dir string) (bool, error) {
	_, statErr := os.Stat(dir)
	if statErr != nil && !os.IsNotExist(statErr) {
		return false, fmt.Errorf("inspect layerdeck outbox: %w", statErr)
	}
	created := os.IsNotExist(statErr)
	if err := os.MkdirAll(dir, privateDirPerm); err != nil {
		return false, fmt.Errorf("create layerdeck outbox: %w", err)
	}
	if err := os.Chmod(dir, privateDirPerm); err != nil {
		return false, fmt.Errorf("set layerdeck outbox permissions: %w", err)
	}
	return created, nil
}

// Enqueue persists a report before the worker is told about it.
func (o *Outbox) Enqueue(report Report) (string, error) { return o.EnqueueAt(report, time.Now().UTC()) }

// EnqueueAt makes ordering deterministic in focused tests.
func (o *Outbox) EnqueueAt(report Report, createdAt time.Time) (string, error) {
	if err := report.valid(); err != nil {
		return "", err
	}
	return o.write(o.pending, Envelope{CreatedAt: createdAt.UTC(), Report: report})
}

// Pending returns valid entries in their durable delivery order.
func (o *Outbox) Pending() ([]Envelope, error) { return o.entries(o.pending) }

// Parked returns inspectable terminal and corrupt entries.
func (o *Outbox) Parked() ([]Envelope, error) { return o.entries(o.parked) }

func (o *Outbox) entries(dir string) ([]Envelope, error) {
	names, err := envelopeNames(dir)
	if err != nil {
		return nil, err
	}
	entries := make([]Envelope, 0, len(names))
	for _, name := range names {
		entry, err := readEnvelope(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	sortEnvelopes(entries)
	return entries, nil
}

func (o *Outbox) write(dir string, entry Envelope) (string, error) {
	for range publicationTries {
		name, err := o.name(entry.CreatedAt)
		if err != nil {
			return "", err
		}
		candidate := entry
		if candidate.Order == "" {
			candidate.Order = name
		}
		final := filepath.Join(dir, name)
		tmp, err := os.CreateTemp(dir, "tmp-")
		if err != nil {
			return "", fmt.Errorf("create layerdeck envelope: %w", err)
		}
		tmpPath := tmp.Name()
		if err := tmp.Chmod(privateFilePerm); err != nil {
			_ = tmp.Close()
			removeErr := o.removeTemp(tmpPath)
			return "", errors.Join(fmt.Errorf("set layerdeck envelope permissions: %w", err), removeErr)
		}
		encoderErr := json.NewEncoder(tmp).Encode(candidate)
		syncErr := tmp.Sync()
		closeErr := tmp.Close()
		if encoderErr != nil || syncErr != nil || closeErr != nil {
			removeErr := o.removeTemp(tmpPath)
			return "", errors.Join(encoderErr, syncErr, closeErr, removeErr)
		}
		if o.beforePublish != nil {
			o.beforePublish()
		}
		publishErr := os.Link(tmpPath, final)
		if os.IsExist(publishErr) {
			if err := o.removeTemp(tmpPath); err != nil {
				return "", err
			}
			continue
		}
		if publishErr != nil {
			removeErr := o.removeTemp(tmpPath)
			return "", errors.Join(fmt.Errorf("publish layerdeck envelope: %w", publishErr), removeErr)
		}
		// Keep the synced temporary name until the final link is durable. If
		// this sync fails, leaving tmpPath behind preserves the only directory
		// entry whose file contents are known to have reached stable storage.
		if err := o.syncDir(dir); err != nil {
			return "", fmt.Errorf("sync published layerdeck envelope directory: %w", err)
		}
		if err := o.removeTemp(tmpPath); err != nil {
			return "", err
		}
		return final, nil
	}
	return "", errors.New("layerdeck envelope name collisions exhausted")
}

func (o *Outbox) replace(path string, entry Envelope) error {
	_, err := o.write(o.pending, entry)
	if err != nil {
		return err
	}
	if err := o.removePending(path); err != nil {
		return fmt.Errorf("remove replaced layerdeck envelope: %w", err)
	}
	return nil
}

func (o *Outbox) park(path string, entry Envelope) error {
	if _, err := o.write(o.parked, entry); err != nil {
		return err
	}
	if err := o.removePending(path); err != nil {
		return fmt.Errorf("remove parked layerdeck envelope: %w", err)
	}
	return nil
}

func (o *Outbox) removeTemp(path string) error {
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove layerdeck temporary envelope: %w", err)
	}
	if err := o.syncDir(filepath.Dir(path)); err != nil {
		return fmt.Errorf("sync layerdeck temporary removal directory: %w", err)
	}
	return nil
}

func (o *Outbox) removePending(path string) error {
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove layerdeck pending envelope: %w", err)
	}
	if err := o.syncDir(filepath.Dir(path)); err != nil {
		return fmt.Errorf("sync layerdeck pending removal directory: %w", err)
	}
	return nil
}

func (o *Outbox) parkCorrupt(path string, err error) error {
	body, readErr := os.ReadFile(path) //nolint:gosec // pending entries are confined to the private outbox
	if readErr != nil {
		return errors.Join(err, readErr)
	}
	entry := Envelope{CreatedAt: time.Now().UTC(), Terminal: &TerminalFailure{Error: truncateTerminal(err.Error())}}
	if len(body) > 0 {
		entry.Terminal.Body = truncateTerminal(string(body))
	}
	return o.park(path, entry)
}

func envelopeNames(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() && !strings.HasPrefix(entry.Name(), "tmp-") && strings.HasSuffix(entry.Name(), ".json") {
			names = append(names, entry.Name())
		}
	}
	return names, nil
}

func readEnvelope(path string) (Envelope, error) {
	body, err := os.ReadFile(path) //nolint:gosec // caller enumerated this private outbox directory
	if err != nil {
		return Envelope{}, err
	}
	var entry Envelope
	if err := json.Unmarshal(body, &entry); err != nil {
		return Envelope{}, err
	}
	entry.path = path
	// Original Task 3 envelopes predate Order. Their basename is already
	// durable and unique inside pending, so derive the missing key for every
	// entry before a worker sorts or rewrites any one of them.
	if entry.Order == "" {
		entry.Order = filepath.Base(path)
	}
	return entry, nil
}

func sortEnvelopes(entries []Envelope) {
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].CreatedAt.Equal(entries[j].CreatedAt) {
			if entries[i].Order != entries[j].Order {
				return entries[i].Order < entries[j].Order
			}
			return filepath.Base(entries[i].path) < filepath.Base(entries[j].path)
		}
		return entries[i].CreatedAt.Before(entries[j].CreatedAt)
	})
}

func envelopeName(createdAt time.Time) (string, error) {
	random := make([]byte, randomBytes)
	if _, err := rand.Read(random); err != nil {
		return "", fmt.Errorf("random layerdeck envelope name: %w", err)
	}
	return "entry-" + createdAt.UTC().Format("20060102T150405.000000000Z") + "-" + hex.EncodeToString(random) + ".json", nil
}

func truncateTerminal(value string) string {
	if len(value) <= terminalBodyLimit {
		return value
	}
	return value[:terminalBodyLimit]
}

// Worker serializes durable delivery. It does not know when reports should be
// emitted; Task 4 will call Enqueue only after observing a terminal state.
type Worker struct {
	outbox       *Outbox
	sender       Sender
	ctx          context.Context
	cancel       context.CancelFunc
	wake         chan struct{}
	done         chan struct{}
	mu           sync.Mutex
	stopped      bool
	admissions   sync.WaitGroup
	retryInitial time.Duration
	retryMax     time.Duration
}

// NewWorker starts replay immediately so a prior process's pending evidence
// does not wait for another print before it gets another delivery attempt.
func NewWorker(outbox *Outbox, sender Sender) *Worker {
	return newWorker(outbox, sender, retryInitial, retryMaximum)
}

func newWorker(outbox *Outbox, sender Sender, initial, maximum time.Duration) *Worker {
	ctx, cancel := context.WithCancel(context.Background())
	worker := &Worker{
		outbox: outbox, sender: sender, ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1), done: make(chan struct{}),
		retryInitial: initial, retryMax: maximum,
	}
	go worker.run()
	return worker
}

// Enqueue writes before wakeup. After shutdown starts, no new report enters
// the outbox because the next process would otherwise send a report this one
// told its caller had been rejected.
func (w *Worker) Enqueue(report Report) error {
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return ErrStopped
	}
	w.admissions.Add(1)
	w.mu.Unlock()
	defer w.admissions.Done()
	if _, err := w.outbox.Enqueue(report); err != nil {
		return err
	}
	w.signal()
	return nil
}

// Shutdown cancels the in-flight HTTP context and waits only until the
// caller's deadline. Client.Send honors that context, so a blocked exchange
// cannot survive a normal service shutdown.
func (w *Worker) Shutdown(ctx context.Context) error {
	w.mu.Lock()
	if !w.stopped {
		w.stopped = true
		w.cancel()
		w.signal()
	}
	w.mu.Unlock()
	admitted := make(chan struct{})
	go func() {
		w.admissions.Wait()
		close(admitted)
	}()
	select {
	case <-w.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-admitted:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *Worker) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *Worker) run() {
	defer close(w.done)
	for {
		delay, pending := w.drain()
		if !pending {
			select {
			case <-w.ctx.Done():
				return
			case <-w.wake:
			}
			continue
		}
		if !w.waitRetry(delay) {
			return
		}
	}
}

func (w *Worker) drain() (time.Duration, bool) {
	names, err := envelopeNames(w.outbox.pending)
	if err != nil {
		return w.retryInitial, true
	}
	entries := make([]Envelope, 0, len(names))
	for _, name := range names {
		entry, err := readEnvelope(filepath.Join(w.outbox.pending, name))
		if err != nil {
			if parkErr := w.outbox.parkCorrupt(filepath.Join(w.outbox.pending, name), err); parkErr != nil {
				return w.retryInitial, true
			}
			continue
		}
		entries = append(entries, entry)
	}
	sortEnvelopes(entries)
	for i := range entries {
		entry := &entries[i]
		if err := w.sender.Send(w.ctx, entry.Report); err == nil {
			if err := w.outbox.removePending(entry.path); err != nil {
				return w.retryInitial, true
			}
			continue
		} else if terminal, ok := terminalError(err); ok {
			entry.Attempts++
			entry.Terminal = terminal
			if err := w.outbox.park(entry.path, *entry); err != nil {
				return w.retryInitial, true
			}
			continue
		}
		entry.Attempts++
		if entry.Order == "" {
			entry.Order = filepath.Base(entry.path)
		}
		if err := w.outbox.replace(entry.path, *entry); err != nil {
			return w.retryInitial, true
		}
		return w.backoff(entry.Attempts), true
	}
	return 0, false
}

func terminalError(err error) (*TerminalFailure, bool) {
	var delivery *DeliveryError
	if errors.As(err, &delivery) && !delivery.Retryable {
		return &TerminalFailure{Status: delivery.Status, Body: truncateTerminal(delivery.Body), Error: truncateTerminal(errorText(delivery.err))}, true
	}
	return nil, false
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (w *Worker) backoff(attempt int) time.Duration {
	delay := w.retryInitial
	for range attempt - 1 {
		if delay >= w.retryMax/2 {
			return w.retryMax
		}
		delay *= 2
	}
	return delay
}

func (w *Worker) waitRetry(delay time.Duration) bool {
	if delay <= 0 {
		return true
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-w.ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
