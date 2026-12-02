package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openserbia/bambu-timelapse/internal/layerdeck"
	"github.com/openserbia/bambu-timelapse/internal/session"
	"github.com/openserbia/bambu-timelapse/internal/telemetry"
)

func TestObservedTerminalReportsCarryExactLifecycleEvidence(t *testing.T) {
	for _, tc := range []struct {
		name        string
		terminal    string
		layer       int
		wantState   layerdeck.TerminalState
		wantResult  string
		wantFailure *int
	}{
		{name: "finish", terminal: telemetry.StateFinish, wantState: layerdeck.StateCompleted, wantResult: "success"},
		{name: "failed layer", terminal: telemetry.StateFailed, layer: 37, wantState: layerdeck.StateFailed, wantFailure: intPtr(37)},
		{name: "continuous idle", terminal: telemetry.StateIdle, wantState: layerdeck.StateCancelled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, sink := lifecycleService(t)
			sess := startLifecycleSession(t, svc, "task-"+tc.name)
			setIdentity(t, sess)
			svc.processReport(terminalPayload(tc.terminal, sess.TaskID, tc.layer))
			svc.finalizing.Wait()

			report := sink.only(t)
			if report.State != tc.wantState || report.Result != tc.wantResult {
				t.Fatalf("report lifecycle = state=%q result=%q, want state=%q result=%q", report.State, report.Result, tc.wantState, tc.wantResult)
			}
			if !sameIntPtr(report.FailureLayer, tc.wantFailure) {
				t.Fatalf("failure_layer = %v, want %v", report.FailureLayer, tc.wantFailure)
			}
		})
	}
}

func TestObservedTerminalCapturesEndBeforeFinalization(t *testing.T) {
	svc, sink := lifecycleService(t)
	clock := &fixedClock{now: time.Date(2026, 8, 30, 12, 0, 0, 0, time.UTC)}
	svc.clock = clock
	sess := startLifecycleSession(t, svc, "timestamp")
	setIdentity(t, sess)

	svc.processReport(terminalPayload(telemetry.StateFinish, sess.TaskID, 0))
	clock.Advance(time.Hour)
	svc.finalizing.Wait()

	got := sink.only(t).EndedAt
	if got == nil || !got.Equal(time.Date(2026, 8, 30, 12, 0, 0, 0, time.UTC)) {
		t.Fatalf("ended_at = %v, want terminal observation time", got)
	}
}

func TestShutdownAdmitsObservedTerminalBeforeReportSinkStops(t *testing.T) {
	svc, sink := lifecycleService(t)
	clock := &fixedClock{now: time.Date(2026, 8, 30, 15, 0, 0, 0, time.UTC)}
	svc.clock = clock
	svc.cfg.LayerdeckShutdownTimeout = time.Second
	sess := startLifecycleSession(t, svc, "shutdown-terminal")
	setIdentity(t, sess)
	entered := make(chan struct{})
	release := make(chan struct{})
	svc.finalizeStartHook = func() {
		close(entered)
		<-release
	}
	svc.capturing.Store(true)

	svc.processReport(terminalPayload(telemetry.StateFinish, sess.TaskID, 0))
	<-entered
	shutdownDone := make(chan struct{})
	go func() {
		svc.shutdown()
		close(shutdownDone)
	}()
	if !waitFor(t, func() bool {
		svc.artifactMu.Lock()
		defer svc.artifactMu.Unlock()
		return svc.artifactOff
	}) {
		t.Fatal("shutdown did not close artifact admission")
	}
	close(release)
	select {
	case <-sink.enqueued:
	case <-time.After(time.Second):
		t.Fatal("observed terminal did not enqueue after shutdown closed artifact admission")
	}
	svc.capturing.Store(false)
	select {
	case <-shutdownDone:
	case <-time.After(time.Second):
		t.Fatal("shutdown did not finish")
	}
	report := sink.only(t)
	if report.EndedAt == nil || !report.EndedAt.Equal(clock.Now()) {
		t.Fatalf("ended_at = %v, want original terminal observation %v", report.EndedAt, clock.Now())
	}
	if !sink.shutdownAfterEnqueue() {
		t.Fatal("report sink stopped before observed terminal was admitted")
	}
}

func TestTerminalReportIsEnqueuedBeforeShortRecordingDiscard(t *testing.T) {
	svc, sink := lifecycleService(t)
	sess := startLifecycleSession(t, svc, "order")
	setIdentity(t, sess)
	sink.before = func() {
		if _, err := os.Stat(sess.Dir()); err != nil {
			t.Fatalf("session was discarded before lifecycle enqueue: %v", err)
		}
	}

	svc.processReport(terminalPayload(telemetry.StateFinish, sess.TaskID, 0))
	svc.finalizing.Wait()
	_ = sink.only(t)
	if _, err := os.Stat(sess.Dir()); !os.IsNotExist(err) {
		t.Fatalf("short recording was not discarded: %v", err)
	}
}

func TestTerminalReportIsEnqueuedBeforeCaptureDrain(t *testing.T) {
	svc, sink := lifecycleService(t)
	sess := startLifecycleSession(t, svc, "drain-order")
	setIdentity(t, sess)
	svc.capturing.Store(true)
	enqueued := make(chan struct{})
	sink.before = func() { close(enqueued) }

	svc.processReport(terminalPayload(telemetry.StateFinish, sess.TaskID, 0))
	select {
	case <-enqueued:
	case <-time.After(time.Second):
		t.Fatal("lifecycle report waited for capture drain")
	}
	svc.capturing.Store(false)
	svc.finalizing.Wait()
}

func TestTerminalReportSettlesIdentityBeforeEnqueueAndPrecedesMedia(t *testing.T) {
	svc, sink := lifecycleService(t)
	fetcher := &blockingIdentityFetcher{started: make(chan struct{}), release: make(chan struct{})}
	svc.artifacts = fetcher
	sess := startLifecycleSession(t, svc, "artifact-order")
	<-fetcher.started
	svc.capturing.Store(true)
	enqueued := make(chan struct{})
	sink.before = func() { close(enqueued) }

	svc.processReport(terminalPayload(telemetry.StateFinish, sess.TaskID, 0))
	select {
	case <-enqueued:
		t.Fatal("report enqueued before identity persistence settled")
	case <-time.After(10 * time.Millisecond):
	}
	close(fetcher.release)
	select {
	case <-enqueued:
	case <-time.After(time.Second):
		t.Fatal("report did not enqueue after identity persistence settled")
	}
	svc.capturing.Store(false)
	svc.finalizing.Wait()
}

func TestTerminalReportProblemsDoNotStopMediaFinalization(t *testing.T) {
	for _, tc := range []struct {
		name     string
		identity bool
		err      error
		wantLog  string
	}{
		{name: "missing identity", wantLog: "Layerdeck lifecycle report skipped; identity is incomplete"},
		{name: "enqueue failure", identity: true, err: errors.New("disk is full"), wantLog: "cannot enqueue Layerdeck lifecycle report"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, out := lifecycleServiceWithLogs(t)
			svc.reports.(*recordingReportSink).err = tc.err
			sess := startLifecycleSession(t, svc, tc.name)
			if tc.identity {
				setIdentity(t, sess)
			}

			svc.processReport(terminalPayload(telemetry.StateFinish, sess.TaskID, 0))
			svc.finalizing.Wait()
			if got := strings.Count(out.String(), tc.wantLog); got != 1 {
				t.Fatalf("%q logged %d times:\n%s", tc.wantLog, got, out)
			}
			if _, err := os.Stat(sess.Dir()); !os.IsNotExist(err) {
				t.Fatalf("media finalization did not continue to short-recording discard: %v", err)
			}
		})
	}
}

func TestOnlyContinuousObservedTerminalTransitionsReport(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop func(*Service, *session.Session)
	}{
		{name: "mqtt gap", stop: func(svc *Service, _ *session.Session) { svc.noteLifecycleGap() }},
		{name: "mismatched task", stop: func(svc *Service, sess *session.Session) {
			svc.processReport(terminalPayload(telemetry.StateFinish, sess.TaskID+"-other", 0))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, sink := lifecycleService(t)
			sess := startLifecycleSession(t, svc, tc.name)
			setIdentity(t, sess)
			tc.stop(svc, sess)
			if tc.name == "mqtt gap" {
				svc.processReport(terminalPayload(telemetry.StateFinish, sess.TaskID, 0))
			}
			svc.finalizing.Wait()
			if got := sink.count(); got != 0 {
				t.Fatalf("suppressed terminal lifecycle enqueued %d reports", got)
			}
		})
	}
}

func TestStartupTerminalAndReplacementHaveUnknownMediaOutcome(t *testing.T) {
	t.Run("startup terminal", func(t *testing.T) {
		svc, out := lifecycleServiceWithLogs(t)
		sink := svc.reports.(*recordingReportSink)
		sess, _, err := svc.store.Create("startup", "Bracket", 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		setIdentity(t, sess)
		svc.processReport(terminalPayload(telemetry.StateFinish, sess.TaskID, 0))
		svc.finalizing.Wait()
		if got := sink.count(); got != 0 {
			t.Fatalf("startup terminal enqueued %d reports", got)
		}
		if !strings.Contains(out.String(), `msg="job ended" state=UNKNOWN`) || strings.Contains(out.String(), `msg="job ended" state=FINISH`) {
			t.Fatalf("startup media outcome was not unknown:\n%s", out)
		}
		assertUnknownCaption(t, svc.caption(sess, unknownOutcome, time.Hour))
	})

	t.Run("replacement", func(t *testing.T) {
		svc, out := lifecycleServiceWithLogs(t)
		sink := svc.reports.(*recordingReportSink)
		old := startLifecycleSession(t, svc, "old")
		setIdentity(t, old)
		svc.processReport([]byte(`{"print":{"gcode_state":"RUNNING","task_id":"new","subtask_name":"new"}}`))
		svc.finalizing.Wait()
		svc.artifactWG.Wait()
		if got := sink.count(); got != 0 {
			t.Fatalf("replacement enqueued %d reports", got)
		}
		if !strings.Contains(out.String(), `msg="job ended" state=UNKNOWN`) || strings.Contains(out.String(), `msg="job ended" state=FINISH`) {
			t.Fatalf("replacement media outcome was not unknown:\n%s", out)
		}
		assertUnknownCaption(t, svc.caption(old, unknownOutcome, time.Hour))
	})
}

func TestPauseReplacementFinalizesOldUnknownAndReportsNewTerminal(t *testing.T) {
	svc, sink := lifecycleService(t)
	fetcher := &recordingArtifactFetcher{}
	svc.artifacts = fetcher
	old := startLifecycleSession(t, svc, "A")
	if !waitFor(t, func() bool { return artifactComplete(svc, old.TaskID) }) {
		t.Fatal("A identity did not persist")
	}

	svc.processReport([]byte(`{"print":{"gcode_state":"PAUSE","task_id":"B","subtask_name":"B","gcode_file":"/data/Metadata/plate_2.gcode"}}`))
	if svc.current == nil || svc.current.TaskID != "B" || svc.current.StartObserved {
		t.Fatalf("PAUSE replacement current = %+v, want recovered B", svc.current)
	}
	if !waitFor(t, func() bool { return fetcher.count() >= 2 }) {
		t.Fatal("PAUSE replacement did not fetch B artifacts")
	}
	if !waitFor(t, func() bool { return artifactComplete(svc, "B") }) {
		t.Fatal("B identity did not persist")
	}
	if got := fetcher.call(fetcher.count() - 1).request; got.JobName != "B" || got.GCodeFile != "/data/Metadata/plate_2.gcode" {
		t.Fatalf("replacement artifact request = %+v, want B plate 2", got)
	}

	svc.processReport(terminalPayload(telemetry.StateFinish, "B", 0))
	svc.finalizing.Wait()
	svc.artifactWG.Wait()
	report := sink.only(t)
	if report.State != layerdeck.StateCompleted || report.StartedAt != nil {
		t.Fatalf("B report = %+v, want completed without started_at", report)
	}
}

func TestLifecycleReportStartTimestampRequiresDurableObservedStart(t *testing.T) {
	for _, tc := range []struct {
		name          string
		initialState  string
		startObserved bool
		wantStarted   bool
	}{
		{name: "pause first recovery", initialState: telemetry.StatePause, wantStarted: false},
		{name: "persisted observed start", initialState: telemetry.StateRunning, startObserved: true, wantStarted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, sink := lifecycleService(t)
			sess, _, err := svc.store.CreateObserved(tc.name, "Bracket", 1, 1, tc.startObserved)
			if err != nil {
				t.Fatal(err)
			}
			setIdentity(t, sess)
			svc.processReport([]byte(`{"print":{"gcode_state":"` + tc.initialState + `","task_id":"` + sess.TaskID + `","subtask_name":"Bracket"}}`))
			svc.processReport(terminalPayload(telemetry.StateFinish, sess.TaskID, 0))
			svc.finalizing.Wait()
			if got := sink.only(t).StartedAt != nil; got != tc.wantStarted {
				t.Fatalf("started_at present = %v, want %v", got, tc.wantStarted)
			}
		})
	}
}

type recordingReportSink struct {
	mu          sync.Mutex
	reports     []layerdeck.Report
	err         error
	before      func()
	enqueued    chan struct{}
	enqueueOnce sync.Once
	shutdown    bool
}

type blockingIdentityFetcher struct {
	started chan struct{}
	release chan struct{}
}

func (f *blockingIdentityFetcher) Fetch(context.Context, ArtifactRequest) (ArtifactResult, error) {
	close(f.started)
	<-f.release
	return ArtifactResult{GCodeHash: "hash", PlateName: "Plate 1"}, nil
}

func (s *recordingReportSink) Enqueue(report layerdeck.Report) error {
	if s.before != nil {
		s.before()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reports = append(s.reports, report)
	if s.enqueued != nil {
		s.enqueueOnce.Do(func() { close(s.enqueued) })
	}
	return s.err
}

func (s *recordingReportSink) Shutdown(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.shutdown = true
	return nil
}

func (s *recordingReportSink) shutdownAfterEnqueue() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.shutdown && len(s.reports) == 1
}

func (s *recordingReportSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.reports)
}

func (s *recordingReportSink) only(t *testing.T) layerdeck.Report {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.reports) != 1 {
		t.Fatalf("reports = %d, want 1", len(s.reports))
	}
	return s.reports[0]
}

func lifecycleService(t *testing.T) (*Service, *recordingReportSink) {
	t.Helper()
	svc := testService(t)
	svc.shutdownCtx = context.Background()
	svc.cfg.MinFrames = 1
	svc.cfg.LayerdeckAPIURL = "https://material.example"
	svc.artifacts = splitArtifactFetcher{}
	sink := &recordingReportSink{enqueued: make(chan struct{})}
	svc.reports = sink
	return svc, sink
}

func lifecycleServiceWithLogs(t *testing.T) (*Service, *strings.Builder) {
	t.Helper()
	svc, _ := lifecycleService(t)
	var out strings.Builder
	svc.log = slog.New(slog.NewTextHandler(&out, nil))
	return svc, &out
}

func startLifecycleSession(t *testing.T, svc *Service, taskID string) *session.Session {
	t.Helper()
	svc.processReport([]byte(`{"print":{"gcode_state":"RUNNING","task_id":"` + taskID + `","subtask_name":"Bracket"}}`))
	if svc.current == nil {
		t.Fatal("RUNNING did not create a session")
	}
	return svc.current
}

func setIdentity(t *testing.T, sess *session.Session) {
	t.Helper()
	if err := sess.SaveIdentity("hash", "Plate 1", "orca_slicer", "2.3.0"); err != nil {
		t.Fatal(err)
	}
}

func terminalPayload(state, taskID string, layer int) []byte {
	return []byte(fmt.Sprintf(`{"print":{"gcode_state":%q,"task_id":%q,"layer_num":%d}}`, state, taskID, layer))
}

func intPtr(value int) *int { return &value }

func sameIntPtr(got, want *int) bool {
	if got == nil || want == nil {
		return got == want
	}
	return *got == *want
}

func assertUnknownCaption(t *testing.T, caption string) {
	t.Helper()
	if !strings.Contains(caption, "Outcome unknown") || strings.Contains(caption, "1h") || strings.HasPrefix(caption, "✅") {
		t.Fatalf("unknown media caption is not honest: %q", caption)
	}
}
