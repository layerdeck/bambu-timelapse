package layerdeck

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const testTimeout = time.Second

func TestClientPostsBridgeReportToConfiguredBasePath(t *testing.T) {
	started := time.Date(2026, time.August, 30, 12, 0, 0, 0, time.UTC)
	ended := started.Add(time.Minute)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/material/api/v1/prints" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer bridge-token" {
			t.Fatalf("authorization = %q", got)
		}
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			t.Fatalf("content type = %q", got)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]any
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatal(err)
		}
		if got["source"] != "bridge" || got["gcode_hash"] != "0123456789abcdef" ||
			got["plate_name"] != "Plate 2" || got["engine"] != "orca_slicer" ||
			got["slicer_version"] != "2.3.0" || got["printer_id"] != "a770c2b9-2b3a-4f11-b3c9-53b6d03c0de3" ||
			got["state"] != "completed" || got["result"] != "success" {
			t.Fatalf("report = %s", body)
		}
		consumptions, ok := got["consumptions"].([]any)
		if !ok || len(consumptions) != 0 {
			t.Fatalf("consumptions = %#v", got["consumptions"])
		}
		for key := range got {
			switch key {
			case "source", "gcode_hash", "plate_name", "engine", "slicer_version", "printer_id", "state", "started_at", "ended_at", "result", "consumptions":
			default:
				t.Fatalf("unexpected wire field %q in %s", key, body)
			}
		}
		if len(got) != 11 {
			t.Fatalf("wire field count = %d in %s", len(got), body)
		}
		if got["started_at"] != started.Format(time.RFC3339Nano) || got["ended_at"] != ended.Format(time.RFC3339Nano) {
			t.Fatalf("timestamps = started:%#v ended:%#v", got["started_at"], got["ended_at"])
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()

	client, err := NewClient(server.URL+"/material/api/", "bridge-token", testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	report := Report{
		GCodeHash: "0123456789abcdef", PlateName: "Plate 2", Engine: "orca_slicer", SlicerVersion: "2.3.0",
		PrinterID: "a770c2b9-2b3a-4f11-b3c9-53b6d03c0de3", State: StateCompleted,
		StartedAt: &started, EndedAt: &ended, Result: "success",
	}
	if err := client.Send(context.Background(), report); err != nil {
		t.Fatal(err)
	}
}

func TestClientDoesNotFollowRedirects(t *testing.T) {
	requests := make(chan *http.Request, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r
		if r.URL.Path == "/v1/prints" {
			w.Header().Set("Location", "/redirected")
			w.WriteHeader(http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "bridge-token", testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	err = client.Send(context.Background(), testReport())
	var delivery *DeliveryError
	if !errors.As(err, &delivery) || !delivery.Retryable || delivery.Status != http.StatusFound {
		t.Fatalf("redirect = %v", err)
	}
	request := <-requests
	if request.Method != http.MethodPost || request.URL.Path != "/v1/prints" {
		t.Fatalf("first redirect request = %s %s", request.Method, request.URL.Path)
	}
	select {
	case request := <-requests:
		t.Fatalf("client followed redirect as %s %s", request.Method, request.URL.Path)
	case <-time.After(time.Millisecond):
	}
}

func TestClientRetriesUnexpectedNoContent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "bridge-token", testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	err = client.Send(context.Background(), testReport())
	var delivery *DeliveryError
	if !errors.As(err, &delivery) || !delivery.Retryable || delivery.Status != http.StatusNoContent {
		t.Fatalf("unexpected status = %v", err)
	}
}

func TestClientRetriesServerError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "bridge-token", testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	err = client.Send(context.Background(), testReport())
	var delivery *DeliveryError
	if !errors.As(err, &delivery) || !delivery.Retryable || delivery.Status != http.StatusBadGateway {
		t.Fatalf("server error = %v", err)
	}
}

func TestClientAcceptsEmptyOKBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "bridge-token", testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Send(context.Background(), testReport()); err != nil {
		t.Fatal(err)
	}
}

func TestClientRetriesTimeout(t *testing.T) {
	client, err := NewClient("https://material.example", "bridge-token", time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	cancelled := make(chan error, 1)
	client.http = &http.Client{Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		cancelled <- r.Context().Err()
		return nil, r.Context().Err()
	})}
	err = client.Send(context.Background(), testReport())
	var delivery *DeliveryError
	if !errors.As(err, &delivery) || !delivery.Retryable {
		t.Fatalf("timeout = %v", err)
	}
	if err := <-cancelled; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("request context cancellation = %v", err)
	}
}

func TestClientMarksRateLimitRetryable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "bridge-token", testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	err = client.Send(context.Background(), testReport())
	var delivery *DeliveryError
	if !errors.As(err, &delivery) || !delivery.Retryable || delivery.Status != http.StatusTooManyRequests {
		t.Fatalf("rate limit = %+v", err)
	}
}

func TestClientParksOnlyBoundedTerminalBody(t *testing.T) {
	body := strings.Repeat("x", terminalBodyLimit+1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, body)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "bridge-token", testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	err = client.Send(context.Background(), testReport())
	var delivery *DeliveryError
	if !errors.As(err, &delivery) || delivery.Retryable || len(delivery.Body) != terminalBodyLimit {
		t.Fatalf("terminal response = %+v", err)
	}
}

func TestOutboxWritesPrivatePendingEnvelope(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path, err := outbox.Enqueue(testReport())
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Dir(path) != outbox.pending {
		t.Fatalf("pending path = %q", path)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != privateFilePerm {
		t.Fatalf("envelope mode = %#o", info.Mode().Perm())
	}
	entries, err := outbox.Pending()
	if err != nil || len(entries) != 1 || entries[0].Report.GCodeHash != testReport().GCodeHash {
		t.Fatalf("pending = %+v, %v", entries, err)
	}
}

func TestNewOutboxSyncsParentsForFreshTopology(t *testing.T) {
	staging := t.TempDir()
	recorder := &directorySyncRecorder{}
	outbox, err := newOutboxWithSync(staging, recorder.sync)
	if err != nil {
		t.Fatal(err)
	}
	recorder.require(t, staging, outbox.root)
}

func TestNewOutboxDoesNotClaimCreationSyncsForExistingTopology(t *testing.T) {
	staging := t.TempDir()
	if _, err := newOutboxWithSync(staging, func(string) error { return nil }); err != nil {
		t.Fatal(err)
	}
	recorder := &directorySyncRecorder{}
	if _, err := newOutboxWithSync(staging, recorder.sync); err != nil {
		t.Fatal(err)
	}
	recorder.require(t)
}

func TestNewOutboxPropagatesTopologySyncErrors(t *testing.T) {
	want := errors.New("synthetic topology sync failure")
	for _, failAt := range []int{1, 2} {
		staging := t.TempDir()
		calls := 0
		_, err := newOutboxWithSync(staging, func(string) error {
			calls++
			if calls == failAt {
				return want
			}
			return nil
		})
		if !errors.Is(err, want) {
			t.Fatalf("sync failure %d error = %v, want %v", failAt, err, want)
		}
	}
}

func TestOutboxEnqueueSyncsPublicationBeforeTempRemoval(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	recorder := &directorySyncRecorder{}
	outbox.syncDir = recorder.sync
	if _, err := outbox.Enqueue(testReport()); err != nil {
		t.Fatal(err)
	}
	recorder.require(t, outbox.pending, outbox.pending)
}

func TestOutboxRetryReplacementSyncsNewAndRemovedPendingEntries(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	oldPath, err := outbox.Enqueue(testReport())
	if err != nil {
		t.Fatal(err)
	}
	entry, err := readEnvelope(oldPath)
	if err != nil {
		t.Fatal(err)
	}
	entry.Attempts++
	recorder := &directorySyncRecorder{}
	outbox.syncDir = recorder.sync
	if err := outbox.replace(oldPath, entry); err != nil {
		t.Fatal(err)
	}
	recorder.require(t, outbox.pending, outbox.pending, outbox.pending)
}

func TestOutboxTerminalParkSyncsParkedBeforePendingRemoval(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pendingPath, err := outbox.Enqueue(testReport())
	if err != nil {
		t.Fatal(err)
	}
	entry, err := readEnvelope(pendingPath)
	if err != nil {
		t.Fatal(err)
	}
	entry.Terminal = &TerminalFailure{Status: http.StatusBadRequest}
	recorder := &directorySyncRecorder{}
	outbox.syncDir = recorder.sync
	if err := outbox.park(pendingPath, entry); err != nil {
		t.Fatal(err)
	}
	recorder.require(t, outbox.parked, outbox.parked, outbox.pending)
}

func TestOutboxCorruptParkSyncsParkedBeforePendingRemoval(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pendingPath := filepath.Join(outbox.pending, "corrupt.json")
	if err := os.WriteFile(pendingPath, []byte("{"), privateFilePerm); err != nil {
		t.Fatal(err)
	}
	recorder := &directorySyncRecorder{}
	outbox.syncDir = recorder.sync
	if err := outbox.parkCorrupt(pendingPath, errors.New("decode")); err != nil {
		t.Fatal(err)
	}
	recorder.require(t, outbox.parked, outbox.parked, outbox.pending)
}

func TestOutboxSuccessfulSendRemovalSyncsPending(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pendingPath, err := outbox.Enqueue(testReport())
	if err != nil {
		t.Fatal(err)
	}
	recorder := &directorySyncRecorder{}
	outbox.syncDir = recorder.sync
	if err := outbox.removePending(pendingPath); err != nil {
		t.Fatal(err)
	}
	recorder.require(t, outbox.pending)
}

func TestWorkerSyncsPendingAfterSuccessfulSend(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.Enqueue(testReport()); err != nil {
		t.Fatal(err)
	}
	recorder := &directorySyncRecorder{}
	outbox.syncDir = recorder.sync
	sink := &recordingSink{delivered: make(chan Report, 1)}
	worker := NewWorker(outbox, sink)
	defer shutdownWorker(t, worker)
	select {
	case <-sink.delivered:
	case <-time.After(testTimeout):
		t.Fatal("worker did not deliver pending report")
	}
	if !waitFor(t, func() bool {
		entries, err := outbox.Pending()
		return err == nil && len(entries) == 0 && recorder.count() == 1
	}) {
		t.Fatal("worker did not durably remove the sent report")
	}
	recorder.require(t, outbox.pending)
}

func TestOutboxPropagatesDirectorySyncErrors(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	want := errors.New("synthetic directory sync failure")
	outbox.syncDir = func(string) error { return want }
	if _, err := outbox.Enqueue(testReport()); !errors.Is(err, want) {
		t.Fatalf("enqueue error = %v, want %v", err, want)
	}
	entries, err := os.ReadDir(outbox.pending)
	if err != nil {
		t.Fatal(err)
	}
	var temporary int
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "tmp-") {
			temporary++
		}
	}
	if temporary != 1 {
		t.Fatalf("recoverable temporary envelopes = %d, want 1", temporary)
	}
}

func TestOutboxDoesNotOverwriteExistingEnvelope(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	outbox.name = fixedNames("entry-collision.json", "entry-collision.json", "entry-second.json")
	first := testReport()
	first.GCodeHash = "first0123456789"
	if _, err := outbox.Enqueue(first); err != nil {
		t.Fatal(err)
	}
	second := testReport()
	second.GCodeHash = "second012345678"
	if _, err := outbox.Enqueue(second); err != nil {
		t.Fatal(err)
	}
	entries, err := outbox.Pending()
	if err != nil || len(entries) != 2 {
		t.Fatalf("pending = %+v, %v", entries, err)
	}
	if entries[0].Report.GCodeHash != first.GCodeHash || entries[1].Report.GCodeHash != second.GCodeHash {
		t.Fatalf("collision overwrote a report: %+v", entries)
	}
}

func TestWorkerReplaysOldPendingEnvelopeOnStartup(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.Enqueue(testReport()); err != nil {
		t.Fatal(err)
	}
	sink := &recordingSink{delivered: make(chan Report, 1)}
	worker := NewWorker(outbox, sink)
	defer shutdownWorker(t, worker)
	select {
	case got := <-sink.delivered:
		if got.GCodeHash != testReport().GCodeHash {
			t.Fatalf("report = %+v", got)
		}
	case <-time.After(testTimeout):
		t.Fatal("startup did not replay pending envelope")
	}
}

func TestWorkerParksCorruptEnvelopeAndDeliversLaterEntry(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outbox.pending, "000-corrupt.json"), []byte("{"), privateFilePerm); err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.Enqueue(testReport()); err != nil {
		t.Fatal(err)
	}
	sink := &recordingSink{delivered: make(chan Report, 1)}
	worker := NewWorker(outbox, sink)
	defer shutdownWorker(t, worker)
	select {
	case <-sink.delivered:
	case <-time.After(testTimeout):
		t.Fatal("corrupt envelope blocked later delivery")
	}
	parked, err := os.ReadDir(outbox.parked)
	if err != nil || len(parked) != 1 {
		t.Fatalf("parked = %v, %v", parked, err)
	}
}

func TestWorkerParksTerminalFailure(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sink := SenderFunc(func(context.Context, Report) error {
		return &DeliveryError{Status: http.StatusBadRequest, Body: "bad request"}
	})
	worker := NewWorker(outbox, sink)
	defer shutdownWorker(t, worker)
	if err := worker.Enqueue(testReport()); err != nil {
		t.Fatal(err)
	}
	if !waitFor(t, func() bool { return parkedCount(t, outbox) == 1 }) {
		t.Fatal("terminal delivery was not parked")
	}
	parked, err := outbox.Parked()
	if err != nil || parked[0].Terminal == nil || parked[0].Terminal.Body != "bad request" {
		t.Fatalf("terminal metadata = %+v, %v", parked, err)
	}
}

func TestWorkerDeliversOldestEnvelopeFirst(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	first := testReport()
	first.GCodeHash = "first0123456789"
	second := testReport()
	second.GCodeHash = "second012345678"
	if _, err := outbox.EnqueueAt(first, time.Unix(1, 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.EnqueueAt(second, time.Unix(2, 0)); err != nil {
		t.Fatal(err)
	}
	sink := &orderedSink{done: make(chan struct{})}
	worker := NewWorker(outbox, sink)
	defer shutdownWorker(t, worker)
	select {
	case <-sink.done:
	case <-time.After(testTimeout):
		t.Fatal("worker did not deliver both entries")
	}
	if got := sink.reports(); len(got) != 2 || got[0].GCodeHash != first.GCodeHash || got[1].GCodeHash != second.GCodeHash {
		t.Fatalf("order = %+v", got)
	}
}

func TestWorkerKeepsEqualTimestampHeadBeforeLaterEntryAfterRetry(t *testing.T) {
	outbox, sink := equalTimestampCollisionScenario(t)
	worker := newWorker(outbox, sink, time.Millisecond, time.Millisecond)
	defer shutdownWorker(t, worker)
	if !waitFor(t, func() bool { return len(sink.reports()) == 3 }) {
		t.Fatal("worker did not finish retry and later entry")
	}
	assertFirstFirstSecond(t, sink.reports())
}

func TestWorkerKeepsEqualTimestampHeadBeforeLaterEntryAcrossRestart(t *testing.T) {
	outbox, sink := equalTimestampCollisionScenario(t)
	worker := newWorker(outbox, sink, time.Hour, time.Hour)
	<-sink.firstFailed
	if !waitFor(t, func() bool {
		entries, err := outbox.Pending()
		if err != nil || len(entries) != 2 {
			return false
		}
		for _, entry := range entries {
			if entry.Attempts == 1 {
				return true
			}
		}
		return false
	}) {
		t.Fatal("failed head was not durably rewritten before restart")
	}
	shutdownWorker(t, worker)

	worker = NewWorker(outbox, sink)
	defer shutdownWorker(t, worker)
	if !waitFor(t, func() bool { return len(sink.reports()) == 3 }) {
		t.Fatal("restart did not drain retry and later entry")
	}
	assertFirstFirstSecond(t, sink.reports())
}

func TestWorkerKeepsLegacyEqualTimestampHeadBeforeLaterEntryAfterRetry(t *testing.T) {
	outbox, sink := legacyEqualTimestampScenario(t)
	worker := newWorker(outbox, sink, time.Millisecond, time.Millisecond)
	defer shutdownWorker(t, worker)
	if !waitFor(t, func() bool { return len(sink.reports()) == 3 }) {
		t.Fatal("worker did not finish legacy retry and later entry")
	}
	assertFirstFirstSecond(t, sink.reports())
}

func TestWorkerKeepsLegacyEqualTimestampHeadBeforeLaterEntryAcrossRestart(t *testing.T) {
	outbox, sink := legacyEqualTimestampScenario(t)
	worker := newWorker(outbox, sink, time.Hour, time.Hour)
	<-sink.firstFailed
	if !waitFor(t, func() bool {
		entries, err := outbox.Pending()
		if err != nil || len(entries) != 2 {
			return false
		}
		for _, entry := range entries {
			if entry.Attempts == 1 {
				return true
			}
		}
		return false
	}) {
		t.Fatal("legacy failed head was not durably rewritten before restart")
	}
	shutdownWorker(t, worker)

	worker = NewWorker(outbox, sink)
	defer shutdownWorker(t, worker)
	if !waitFor(t, func() bool { return len(sink.reports()) == 3 }) {
		t.Fatal("restart did not drain legacy retry and later entry")
	}
	assertFirstFirstSecond(t, sink.reports())
}

func equalTimestampCollisionScenario(t *testing.T) (*Outbox, *failOnceSink) {
	t.Helper()
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	outbox.name = fixedNames("entry-a.json", "entry-a.json", "entry-b.json", "entry-z.json")
	createdAt := time.Unix(1, 0)
	first := testReport()
	first.GCodeHash = "first0123456789"
	second := testReport()
	second.GCodeHash = "second012345678"
	if _, err := outbox.EnqueueAt(first, createdAt); err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.EnqueueAt(second, createdAt); err != nil {
		t.Fatal(err)
	}
	sink := &failOnceSink{first: first.GCodeHash, firstFailed: make(chan struct{})}
	return outbox, sink
}

func legacyEqualTimestampScenario(t *testing.T) (*Outbox, *failOnceSink) {
	t.Helper()
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	createdAt := time.Unix(1, 0)
	first := testReport()
	first.GCodeHash = "first0123456789"
	second := testReport()
	second.GCodeHash = "second012345678"
	writeLegacyEnvelope(t, outbox, "entry-a.json", createdAt, first)
	writeLegacyEnvelope(t, outbox, "entry-b.json", createdAt, second)
	outbox.name = fixedNames("entry-z.json")
	return outbox, &failOnceSink{first: first.GCodeHash, firstFailed: make(chan struct{})}
}

func writeLegacyEnvelope(t *testing.T, outbox *Outbox, name string, createdAt time.Time, report Report) {
	t.Helper()
	legacy := struct {
		CreatedAt time.Time `json:"created_at"`
		Attempts  int       `json:"attempts"`
		Report    Report    `json:"report"`
	}{CreatedAt: createdAt, Report: report}
	body, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outbox.pending, name), body, privateFilePerm); err != nil {
		t.Fatal(err)
	}
}

func assertFirstFirstSecond(t *testing.T, got []string) {
	t.Helper()
	if len(got) != 3 || got[0] != "first0123456789" || got[1] != "first0123456789" || got[2] != "second012345678" {
		t.Fatalf("delivery order = %v", got)
	}
}

func TestWorkerSerializesConcurrentWakeups(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sink := &serialSink{release: make(chan struct{}), started: make(chan struct{})}
	worker := NewWorker(outbox, sink)
	defer shutdownWorker(t, worker)
	var enqueues sync.WaitGroup
	errs := make(chan error, 4)
	for range 4 {
		enqueues.Add(1)
		go func() {
			defer enqueues.Done()
			errs <- worker.Enqueue(testReport())
		}()
	}
	select {
	case <-sink.started:
	case <-time.After(testTimeout):
		t.Fatal("worker did not start delivery")
	}
	time.Sleep(time.Millisecond)
	if got := sink.max(); got != 1 {
		t.Fatalf("overlapping deliveries = %d", got)
	}
	close(sink.release)
	enqueues.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if !waitFor(t, func() bool { return sink.calls() == 4 }) {
		t.Fatalf("delivered = %d", sink.calls())
	}
}

func TestWorkerEnqueueDoesNotShortenFailedHeadBackoff(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sink := &timedRetrySink{firstFailed: make(chan time.Time, 1), secondCalled: make(chan time.Time, 1)}
	worker := newWorker(outbox, sink, 40*time.Millisecond, 40*time.Millisecond)
	defer shutdownWorker(t, worker)
	if err := worker.Enqueue(testReport()); err != nil {
		t.Fatal(err)
	}
	first := <-sink.firstFailed
	time.Sleep(20 * time.Millisecond)
	for range 3 {
		go func() { _ = worker.Enqueue(testReport()) }()
	}
	second := <-sink.secondCalled
	if elapsed := second.Sub(first); elapsed < worker.retryInitial {
		t.Fatalf("retry waited %s, want at least %s", elapsed, worker.retryInitial)
	}
}

func TestWorkerShutdownCancelsDeliveryBeforeBlockedAdmissionFinishes(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sink := &cancellingSink{started: make(chan struct{}), cancelled: make(chan struct{})}
	worker := NewWorker(outbox, sink)
	if err := worker.Enqueue(testReport()); err != nil {
		t.Fatal(err)
	}
	<-sink.started
	persistStarted := make(chan struct{})
	releasePersist := make(chan struct{})
	var persistOnce sync.Once
	outbox.beforePublish = func() {
		persistOnce.Do(func() {
			close(persistStarted)
			<-releasePersist
		})
	}
	admitted := make(chan error, 1)
	go func() { admitted <- worker.Enqueue(testReport()) }()
	<-persistStarted
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	err = worker.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown = %v", err)
	}
	select {
	case <-sink.cancelled:
	case <-time.After(testTimeout):
		t.Fatal("shutdown did not cancel delivery")
	}
	if err := worker.Enqueue(testReport()); !errors.Is(err, ErrStopped) {
		t.Fatalf("enqueue after shutdown = %v", err)
	}
	close(releasePersist)
	if err := <-admitted; err != nil {
		t.Fatalf("already admitted enqueue = %v", err)
	}
	if entries, err := outbox.Pending(); err != nil || len(entries) == 0 {
		t.Fatalf("admitted report was not durable: %+v, %v", entries, err)
	}
}

func TestWorkerKeepsRetryingWithoutAnotherEnqueue(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sink := &retrySink{delivered: make(chan struct{})}
	worker := newWorker(outbox, sink, time.Millisecond, time.Millisecond)
	defer shutdownWorker(t, worker)
	if err := worker.Enqueue(testReport()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sink.delivered:
	case <-time.After(testTimeout):
		t.Fatal("retry did not continue without another enqueue")
	}
	if got := sink.calls(); got != 2 {
		t.Fatalf("deliveries = %d", got)
	}
}

func TestWorkerShutdownIsBoundedAndStopsAdmission(t *testing.T) {
	outbox, err := NewOutbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sink := SenderFunc(func(ctx context.Context, _ Report) error {
		<-ctx.Done()
		return ctx.Err()
	})
	worker := NewWorker(outbox, sink)
	if err := worker.Enqueue(testReport()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if err := worker.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := worker.Enqueue(testReport()); !errors.Is(err, ErrStopped) {
		t.Fatalf("enqueue after shutdown = %v", err)
	}
}

func testReport() Report {
	return Report{GCodeHash: "0123456789abcdef", PlateName: "Plate 1", State: StateCompleted}
}

func shutdownWorker(t *testing.T, worker *Worker) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if err := worker.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func parkedCount(t *testing.T, outbox *Outbox) int {
	t.Helper()
	entries, err := outbox.Parked()
	if err != nil {
		t.Fatal(err)
	}
	return len(entries)
}

func waitFor(t *testing.T, check func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for time.Now().Before(deadline) {
		if check() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return check()
}

type recordingSink struct{ delivered chan Report }

type directorySyncRecorder struct {
	mu    sync.Mutex
	calls []string
}

func (r *directorySyncRecorder) sync(dir string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, dir)
	return nil
}

func (r *directorySyncRecorder) require(t *testing.T, want ...string) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.calls) != len(want) {
		t.Fatalf("directory syncs = %v, want %v", r.calls, want)
	}
	for i := range want {
		if r.calls[i] != want[i] {
			t.Fatalf("directory syncs = %v, want %v", r.calls, want)
		}
	}
}

func (r *directorySyncRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func (s *recordingSink) Send(_ context.Context, report Report) error {
	s.delivered <- report
	return nil
}

type orderedSink struct {
	mu      sync.Mutex
	entries []Report
	done    chan struct{}
}

func (s *orderedSink) Send(_ context.Context, report Report) error {
	s.mu.Lock()
	s.entries = append(s.entries, report)
	if len(s.entries) == 2 {
		close(s.done)
	}
	s.mu.Unlock()
	return nil
}

func (s *orderedSink) reports() []Report {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Report(nil), s.entries...)
}

type serialSink struct {
	mu       sync.Mutex
	inFlight int
	maximum  int
	count    int
	release  chan struct{}
	started  chan struct{}
	once     sync.Once
}

func (s *serialSink) Send(_ context.Context, _ Report) error {
	s.mu.Lock()
	s.inFlight++
	s.count++
	if s.inFlight > s.maximum {
		s.maximum = s.inFlight
	}
	s.mu.Unlock()
	s.once.Do(func() { close(s.started) })
	<-s.release
	s.mu.Lock()
	s.inFlight--
	s.mu.Unlock()
	return nil
}

func (s *serialSink) max() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maximum
}

func (s *serialSink) calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.count
}

type failOnceSink struct {
	mu          sync.Mutex
	first       string
	failed      bool
	firstFailed chan struct{}
	entries     []string
}

func (s *failOnceSink) Send(_ context.Context, report Report) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, report.GCodeHash)
	if report.GCodeHash == s.first && !s.failed {
		s.failed = true
		close(s.firstFailed)
		return &DeliveryError{Retryable: true}
	}
	return nil
}

func (s *failOnceSink) reports() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.entries...)
}

type timedRetrySink struct {
	mu           sync.Mutex
	attempts     int
	firstFailed  chan time.Time
	secondCalled chan time.Time
	secondOnce   sync.Once
}

func (s *timedRetrySink) Send(_ context.Context, _ Report) error {
	now := time.Now()
	s.mu.Lock()
	s.attempts++
	attempt := s.attempts
	s.mu.Unlock()
	if attempt == 1 {
		s.firstFailed <- now
		return &DeliveryError{Retryable: true}
	}
	s.secondOnce.Do(func() { s.secondCalled <- now })
	return nil
}

type cancellingSink struct {
	started       chan struct{}
	cancelled     chan struct{}
	startOnce     sync.Once
	cancelledOnce sync.Once
}

func (s *cancellingSink) Send(ctx context.Context, _ Report) error {
	s.startOnce.Do(func() { close(s.started) })
	<-ctx.Done()
	s.cancelledOnce.Do(func() { close(s.cancelled) })
	return ctx.Err()
}

func fixedNames(names ...string) func(time.Time) (string, error) {
	var mu sync.Mutex
	return func(time.Time) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		if len(names) == 0 {
			return "", errors.New("fixed names exhausted")
		}
		name := names[0]
		names = names[1:]
		return name, nil
	}
}

type retrySink struct {
	mu          sync.Mutex
	attempts    int
	delivered   chan struct{}
	deliverOnce sync.Once
}

func (s *retrySink) Send(_ context.Context, _ Report) error {
	s.mu.Lock()
	s.attempts++
	attempt := s.attempts
	s.mu.Unlock()
	if attempt == 1 {
		return &DeliveryError{Retryable: true}
	}
	s.deliverOnce.Do(func() { close(s.delivered) })
	return nil
}

func (s *retrySink) calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts
}
