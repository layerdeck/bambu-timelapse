package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openserbia/bambu-timelapse/internal/config"
	"github.com/openserbia/bambu-timelapse/internal/layerdeck"
	"github.com/openserbia/bambu-timelapse/internal/session"
	"github.com/openserbia/bambu-timelapse/internal/telemetry"
)

const testWait = 100 * time.Millisecond

func testService(t *testing.T) *Service {
	t.Helper()
	cfg := &config.Config{
		PrinterName: "p2s-01",
		StagingDir:  t.TempDir(),
		FPS:         20,
	}
	svc, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func TestNewDoesNotCreateLayerdeckOutboxWhenDisabled(t *testing.T) {
	svc := testService(t)
	if _, ok := svc.reports.(noopReportSink); !ok {
		t.Fatalf("disabled report sink = %T", svc.reports)
	}
	if _, err := os.Stat(filepath.Join(svc.store.Root(), "layerdeck")); !os.IsNotExist(err) {
		t.Fatalf("disabled service created Layerdeck storage: %v", err)
	}
}

func TestNewPlacesArtifactScratchUnderStaging(t *testing.T) {
	svc := testService(t)
	fetcher, ok := svc.artifacts.(previewArtifactFetcher)
	if !ok {
		t.Fatalf("artifact fetcher = %T", svc.artifacts)
	}
	want := filepath.Join(svc.store.Root(), artifactScratchDirName)
	if fetcher.scratchDir != want {
		t.Fatalf("artifact scratch = %q, want %q", fetcher.scratchDir, want)
	}
	info, err := os.Stat(want)
	if err != nil {
		t.Fatal(err)
	}
	if !info.IsDir() || info.Mode().Perm() != 0o700 {
		t.Fatalf("artifact scratch mode = %v", info.Mode())
	}
}

func TestNewComposesLayerdeckWorkerWhenConfigured(t *testing.T) {
	cfg := &config.Config{
		PrinterName: "p2s-01", StagingDir: t.TempDir(), FPS: 20,
		LayerdeckAPIURL: "https://material.example/api", LayerdeckAPIToken: "token",
		LayerdeckRequestTimeout: time.Second,
	}
	svc, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	worker, ok := svc.reports.(*layerdeck.Worker)
	if !ok {
		t.Fatalf("configured report sink = %T", svc.reports)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := worker.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
	}()
	for _, dir := range []string{"layerdeck", filepath.Join("layerdeck", "pending"), filepath.Join("layerdeck", "parked")} {
		if info, err := os.Stat(filepath.Join(svc.store.Root(), dir)); err != nil || !info.IsDir() {
			t.Fatalf("configured Layerdeck storage %q: info=%v err=%v", dir, info, err)
		}
	}
}

func TestCaptionMarksPartialCaptures(t *testing.T) {
	svc := testService(t)
	sess := &session.Session{
		JobName: "Bracket", LastLayer: 400, TotalLayers: 499, Partial: true,
	}
	caption := svc.caption(sess, "FINISH", 90*time.Minute)

	// Presenting 1h30m as the print duration when capture began at layer 250
	// is a claim the video itself contradicts.
	if !strings.Contains(caption, "capture started mid-print") {
		t.Fatalf("partial capture not disclosed:\n%s", caption)
	}
}

func TestCaptionEscapesJobNames(t *testing.T) {
	svc := testService(t)
	sess := &session.Session{JobName: `Bracket <v3> & "spare"`}
	caption := svc.caption(sess, "FINISH", time.Minute)

	if strings.Contains(caption, "<v3>") {
		t.Fatalf("job name was not escaped into the HTML caption:\n%s", caption)
	}
	if !strings.Contains(caption, "&lt;v3&gt;") {
		t.Fatalf("expected escaped angle brackets:\n%s", caption)
	}
}

func TestCaptionReflectsOutcome(t *testing.T) {
	svc := testService(t)
	sess := &session.Session{JobName: "Bracket"}

	if got := svc.caption(sess, "FINISH", time.Hour); !strings.HasPrefix(got, "✅") {
		t.Fatalf("finished print caption starts %q", got[:8])
	}
	if got := svc.caption(sess, "FAILED", time.Hour); !strings.HasPrefix(got, "❌") {
		t.Fatalf("failed print caption starts %q", got[:8])
	}
}

func TestCaptionOmitsUnknowns(t *testing.T) {
	svc := testService(t)
	// A print with no AMS data and no temperature samples must not render
	// "Filament: " or "Nozzle 0°C".
	caption := svc.caption(&session.Session{JobName: "x"}, "FINISH", time.Minute)
	for _, unwanted := range []string{"Filament:", "Nozzle", "pause"} {
		if strings.Contains(caption, unwanted) {
			t.Fatalf("caption should omit %q when unknown:\n%s", unwanted, caption)
		}
	}
}

func TestFilenameIsSanitisedAndStamped(t *testing.T) {
	svc := testService(t)
	started := time.Date(2026, 8, 20, 14, 32, 0, 0, time.UTC)
	sess := &session.Session{
		JobName:   "AMS1 Complete Set (0.2mm layer)/../etc",
		StartedAt: started,
	}
	got := svc.filename(sess)

	if strings.ContainsAny(got, "/ ()") {
		t.Fatalf("filename not sanitised: %q", got)
	}
	if !strings.HasPrefix(got, "p2s-01_") || !strings.HasSuffix(got, "_2026-08-20T14-32.mp4") {
		t.Fatalf("filename = %q", got)
	}
}

func TestHumanDuration(t *testing.T) {
	cases := map[time.Duration]string{
		45 * time.Second:             "0m",
		90 * time.Second:             "1m",
		42 * time.Minute:             "42m",
		6*time.Hour + 42*time.Minute: "6h42m",
		25*time.Hour + 5*time.Minute: "25h05m",
	}
	for d, want := range cases {
		if got := humanDuration(d); got != want {
			t.Errorf("humanDuration(%v) = %q, want %q", d, got, want)
		}
	}
}

func TestClean(t *testing.T) {
	cases := map[string]string{ //nolint:gosec // G101: these are job titles, not credentials
		"AMS1 Complete Set": "AMS1_Complete_Set",
		"../../etc/passwd":  "_.._etc_passwd", // leading dots stripped by design
		"":                  "print",
		"...":               "print",
		"Držač":             "Dr_a_",
	}
	for in, want := range cases {
		if got := clean(in, 40); got != want {
			t.Errorf("clean(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestOverlayCountsCapturedLayersNotFrames(t *testing.T) {
	svc := testService(t)
	svc.cfg.Overlay = true
	svc.font = "/font.ttf"
	// Layer 3 was skipped, a grab was still in flight, so frame 3 is layer
	// 4. Numbering the caption off the frame index would say layer 3 while the
	// footage shows the layer after it.
	sess := &session.Session{
		JobName: "Bracket", TotalLayers: 500, Frames: 3, Layers: []int{1, 2, 4},
	}
	o := svc.overlay(sess)
	if o == nil {
		t.Fatal("no overlay built")
	}
	if o.Title != "p2s-01 · Bracket" {
		t.Fatalf("title = %q", o.Title)
	}
	want := []string{"Layer 1/500", "Layer 2/500", "Layer 4/500"}
	for i, line := range want {
		if o.Lines[i] != line {
			t.Errorf("line %d = %q, want %q", i, o.Lines[i], line)
		}
	}
}

func TestOverlayDropsCounterWhenLayersAreUnknown(t *testing.T) {
	svc := testService(t)
	svc.cfg.Overlay = true
	svc.font = "/font.ttf"
	// A state file written before the layer list existed: frames captured,
	// nothing that says which layer any of them is.
	sess := &session.Session{JobName: "Bracket", Frames: 12}

	o := svc.overlay(sess)
	if o == nil {
		t.Fatal("no overlay built")
	}
	if len(o.Lines) != 0 {
		t.Fatalf("counter invented from %d frames and no layers: %v", sess.Frames, o.Lines)
	}
}

func TestOverlayOffProducesNone(t *testing.T) {
	svc := testService(t)
	svc.cfg.Overlay = false
	svc.font = "/font.ttf"
	if o := svc.overlay(&session.Session{Frames: 3, Layers: []int{1, 2, 3}}); o != nil {
		t.Fatalf("overlay built while disabled: %+v", o)
	}
}

func TestOverlayNeedsAFont(t *testing.T) {
	// No font resolved at startup: the print is still recorded and posted,
	// just without a caption drawn over it.
	svc := testService(t)
	svc.cfg.Overlay = true
	svc.font = ""
	if o := svc.overlay(&session.Session{Frames: 3, Layers: []int{1, 2, 3}}); o != nil {
		t.Fatalf("overlay built with no font: %+v", o)
	}
}

func TestBundledFontIsUsedWhenNoneIsConfigured(t *testing.T) {
	svc := testService(t)
	font := svc.resolveFont()
	if font == "" {
		t.Fatal("no font resolved; the binary carries one")
	}
	if _, err := os.Stat(font); err != nil {
		t.Fatalf("resolved font is not on disk: %v", err)
	}
}

func TestUnreadableFontFallsBackToTheBundledOne(t *testing.T) {
	svc := testService(t)
	svc.cfg.OverlayFont = filepath.Join(t.TempDir(), "missing.ttf")

	font := svc.resolveFont()
	if font == "" || font == svc.cfg.OverlayFont {
		t.Fatalf("resolveFont() = %q, want the bundled font", font)
	}
}

func TestDurationCountsBothHelds(t *testing.T) {
	svc := testService(t)
	svc.cfg.Intro = 5 * time.Second
	svc.cfg.Tail = 5 * time.Second
	sess := &session.Session{Frames: 200} // 10s at 20fps

	// No plate preview was fetched, so nothing is held at the head: 10s of
	// footage plus the 5s finished shot at the end.
	if got := svc.duration(sess); got != 15 {
		t.Fatalf("duration = %ds, want 15 (10 footage + 5 tail)", got)
	}
}

func TestChangedLayer(t *testing.T) {
	cases := []struct {
		layer, last int
		want        bool
	}{
		{layer: 1, last: -1, want: true},  // the first layer of a fresh session
		{layer: 12, last: 11, want: true}, // the ordinary case
		{layer: 11, last: 11, want: false},
		// A lower number belongs to a different print. Requiring an increase
		// here is what let a 60-layer job's stale count silence a 13-layer one.
		{layer: 3, last: 60, want: true},
		{layer: 0, last: 60, want: false}, // no layer reported yet
	}
	for _, c := range cases {
		if got := changedLayer(c.layer, c.last); got != c.want {
			t.Errorf("changedLayer(%d, %d) = %v, want %v", c.layer, c.last, got, c.want)
		}
	}
}

func TestRecordingIsKeptInsteadOfPosted(t *testing.T) {
	svc := testService(t)
	out := t.TempDir()
	svc.cfg.APIURL = "" // what puts the service in local mode
	svc.cfg.OutputDir = out

	sess, _, err := svc.store.Create("task-1", "Bracket", 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	sess.Frames = 42
	video := filepath.Join(sess.Dir(), "video.mp4")
	cover := filepath.Join(sess.Dir(), "cover.jpg")
	for _, f := range []string{video, cover} {
		if err := os.WriteFile(f, []byte("bytes"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	svc.deliverLocally(sess, video, cover, "✅ Bracket", "p2s-01_Bracket.mp4")

	for _, want := range []string{
		"p2s-01_Bracket.mp4",
		"p2s-01_Bracket-cover.jpg",
		// The caption the post would have carried, next to the video: reading
		// it is how you check it without a chat on the other end.
		"p2s-01_Bracket.txt",
	} {
		if _, err := os.Stat(filepath.Join(out, want)); err != nil {
			t.Errorf("%s not written: %v", want, err)
		}
	}
	if _, err := os.Stat(sess.Dir()); !os.IsNotExist(err) {
		t.Errorf("staging kept after a local delivery: %v", err)
	}
}

func TestOnceStopsAfterOneRecording(t *testing.T) {
	svc := testService(t)
	svc.cfg.APIURL = ""
	svc.cfg.OutputDir = t.TempDir()
	svc.cfg.Once = true
	stopped := false
	svc.stop = func() { stopped = true }

	sess, _, err := svc.store.Create("task-1", "Bracket", 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	video := filepath.Join(sess.Dir(), "video.mp4")
	if err := os.WriteFile(video, []byte("bytes"), 0o600); err != nil {
		t.Fatal(err)
	}

	svc.deliverLocally(sess, video, "", "caption", "out.mp4")

	if !stopped {
		t.Fatal("-once did not end the run after the print it was started for")
	}
}

func TestUnwritableOutputParksRatherThanLoses(t *testing.T) {
	// The video is the print. If it cannot be saved where the operator asked,
	// it stays in failed/ for them to fetch, not deleted.
	svc := testService(t)
	svc.cfg.APIURL = ""
	svc.cfg.OutputDir = filepath.Join(t.TempDir(), "file", "under", "a", "file")
	if err := os.WriteFile(filepath.Dir(filepath.Dir(filepath.Dir(svc.cfg.OutputDir))), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	sess, _, err := svc.store.Create("task-1", "Bracket", 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	video := filepath.Join(sess.Dir(), "video.mp4")
	if err := os.WriteFile(video, []byte("bytes"), 0o600); err != nil {
		t.Fatal(err)
	}

	svc.deliverLocally(sess, video, "", "caption", "out.mp4")

	parked, err := os.ReadDir(svc.store.FailedDir())
	if err != nil || len(parked) != 1 {
		t.Fatalf("job not parked: %v %v", parked, err)
	}
}

// captureLogs gives a service a logger whose output the test can read.
func captureLogs(t *testing.T) (*Service, *strings.Builder) {
	t.Helper()
	svc := testService(t)
	var out strings.Builder
	svc.log = slog.New(slog.NewTextHandler(&out, nil))
	return svc, &out
}

func TestIdleIsReportedOncePerState(t *testing.T) {
	// The printer reports every few seconds. Saying it every time buries the
	// log; never saying it makes a service that is waiting look like one that
	// has stopped listening.
	svc, out := captureLogs(t)

	svc.noteIdle("IDLE")
	svc.noteIdle("IDLE")
	svc.noteIdle("IDLE")

	if got := strings.Count(out.String(), "waiting for a job"); got != 1 {
		t.Fatalf("logged the idle note %d times, want 1:\n%s", got, out)
	}
	if !strings.Contains(out.String(), "state=IDLE") {
		t.Fatalf("the state is not in the line:\n%s", out)
	}
}

func TestAChangeOfStateIsReportedImmediately(t *testing.T) {
	svc, out := captureLogs(t)

	svc.noteIdle("IDLE")
	svc.noteIdle("FINISH")

	if got := strings.Count(out.String(), "waiting for a job"); got != 2 {
		t.Fatalf("a new state was not reported:\n%s", out)
	}
}

type fixedClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fixedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fixedClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type artifactFetchCall struct {
	request ArtifactRequest
}

type recordingArtifactFetcher struct {
	mu    sync.Mutex
	calls []artifactFetchCall
	errs  []error
}

type splitArtifactFetcher struct {
	result ArtifactResult
}

func (f splitArtifactFetcher) Fetch(context.Context, ArtifactRequest) (ArtifactResult, error) {
	return f.result, nil
}

type blockingArtifactFetcher struct {
	started chan ArtifactRequest
	release chan struct{}
}

func (f *blockingArtifactFetcher) Fetch(_ context.Context, req ArtifactRequest) (ArtifactResult, error) {
	f.started <- req
	<-f.release
	return ArtifactResult{}, nil
}

func (f *recordingArtifactFetcher) Fetch(_ context.Context, request ArtifactRequest) (ArtifactResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, artifactFetchCall{request: request})
	if len(f.errs) == 0 {
		return ArtifactResult{GCodeHash: "hash", PlateName: "Plate 1"}, nil
	}
	err := f.errs[0]
	f.errs = f.errs[1:]
	return ArtifactResult{}, err
}

func (f *recordingArtifactFetcher) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *recordingArtifactFetcher) call(n int) artifactFetchCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[n]
}

func TestLayerdeckFetchesArtifactsWithZeroIntroAndSnapshotsGcodeFile(t *testing.T) {
	svc := testService(t)
	svc.cfg.Intro = 0
	svc.cfg.LayerdeckAPIURL = "https://material.layerdeck.net"
	svc.shutdownCtx = context.Background()
	fetcher := &recordingArtifactFetcher{}
	svc.artifacts = fetcher

	mergeRunning(t, svc, "task-1", "/data/Metadata/plate_2.gcode")
	sess := svc.begin("task-1", false)
	if sess == nil {
		t.Fatal("begin() returned nil")
	}
	mergeRunning(t, svc, "task-1", "/data/Metadata/plate_3.gcode")
	if !waitFor(t, func() bool { return fetcher.count() == 1 }) {
		t.Fatal("Layerdeck did not fetch artifacts with INTRO_HOLD=0")
	}
	if got := fetcher.call(0).request.GCodeFile; got != "/data/Metadata/plate_2.gcode" {
		t.Fatalf("asynchronous fetch used %q, want the filename at job start", got)
	}
	if !waitFor(t, func() bool { return artifactComplete(svc, sess.TaskID) }) {
		t.Fatal("artifact persistence did not complete")
	}
}

func TestStartObservedTracksLiveTransitionsButNotStartupRecovery(t *testing.T) {
	startup := testService(t)
	startup.shutdownCtx = context.Background()
	mergeRunning(t, startup, "startup-task", "/data/Metadata/plate_1.gcode")
	startup.handle(false)
	if startup.current == nil || startup.current.StartObserved {
		t.Fatalf("startup session start_observed = %v", startup.current)
	}

	live := testService(t)
	live.shutdownCtx = context.Background()
	mergeRunning(t, live, "live-task", "/data/Metadata/plate_1.gcode")
	live.handle(true)
	if live.current == nil || !live.current.StartObserved {
		t.Fatalf("live session start_observed = %v", live.current)
	}
}

func TestPausedStartupCreatesRecoverableUnobservedSession(t *testing.T) {
	svc := testService(t)
	svc.shutdownCtx = context.Background()
	mergeState(t, svc, telemetry.StatePause, "paused-task", "/data/Metadata/plate_1.gcode")
	svc.handle(svc.startObserved(true))
	svc.rememberLifecycle()
	mergeRunning(t, svc, "paused-task", "/data/Metadata/plate_1.gcode")
	svc.handle(svc.startObserved(false))
	if svc.current == nil || svc.current.StartObserved {
		t.Fatalf("paused session start_observed = %v", svc.current)
	}
}

func TestArtifactIdentityPersistsWithTheSession(t *testing.T) {
	svc := testService(t)
	svc.cfg.LayerdeckAPIURL = "https://material.layerdeck.net"
	svc.shutdownCtx = context.Background()
	fetcher := &recordingArtifactFetcher{}
	svc.artifacts = fetcher
	mergeRunning(t, svc, "identity-task", "/data/Metadata/plate_1.gcode")
	sess := svc.begin("identity-task", true)
	if sess == nil {
		t.Fatal("begin() returned nil")
	}
	if !waitFor(t, func() bool { return artifactComplete(svc, sess.TaskID) }) {
		t.Fatal("artifact identity was not persisted")
	}
	got, resumed, err := svc.store.CreateObserved("identity-task", "Bracket", 0, 0, false)
	if err != nil || !resumed {
		t.Fatalf("resume=%v err=%v", resumed, err)
	}
	if got.GCodeHash == nil || *got.GCodeHash != "hash" || got.PlateName == nil || *got.PlateName != "Plate 1" ||
		got.Engine != nil || got.SlicerVersion != nil {
		t.Fatalf("durable identity = %+v", got)
	}
}

func TestPreviewPersistsWhenMalformedGcodeFileBlocksIdentity(t *testing.T) {
	svc := testService(t)
	svc.cfg.Intro = time.Second
	svc.cfg.LayerdeckAPIURL = "https://material.layerdeck.net"
	svc.shutdownCtx = context.Background()
	svc.artifacts = splitArtifactFetcher{result: ArtifactResult{
		Preview: []byte("preview"), IdentityErr: errors.New("invalid gcode_file"),
	}}
	sess, _, err := svc.store.Create("preview-malformed", "Bracket", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	svc.requestArtifacts(sess, "malformed.gcode")
	if !waitFor(t, func() bool { return sess.PreviewPath() != "" }) {
		t.Fatal("preview was not persisted")
	}
	if sess.GCodeHash != nil {
		t.Fatal("identity was fabricated after malformed gcode_file")
	}
}

func TestPreviewPersistsWhenAmbiguousArchiveBlocksIdentity(t *testing.T) {
	assertPreviewWithIdentityError(t, errors.New("expected one 3mf for job \"Bracket\", found 2"))
}

func TestPreviewPersistsWhenMissingPlateBlocksIdentity(t *testing.T) {
	assertPreviewWithIdentityError(t, errors.New("3mf has no Metadata/plate_2.gcode"))
}

func TestPreviewPersistsWhenHashFails(t *testing.T) {
	assertPreviewWithIdentityError(t, errors.New("gcode exceeds 1024 bytes"))
}

func assertPreviewWithIdentityError(t *testing.T, identityErr error) {
	t.Helper()
	svc := testService(t)
	svc.cfg.Intro = time.Second
	svc.cfg.LayerdeckAPIURL = "https://material.layerdeck.net"
	svc.shutdownCtx = context.Background()
	svc.artifacts = splitArtifactFetcher{result: ArtifactResult{Preview: []byte("preview"), IdentityErr: identityErr}}
	sess, _, err := svc.store.Create("preview-identity-"+strings.ReplaceAll(identityErr.Error(), " ", "-"), "Bracket", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	svc.requestArtifacts(sess, "/data/Metadata/plate_1.gcode")
	if !waitFor(t, func() bool { return sess.PreviewPath() != "" }) {
		t.Fatalf("preview did not survive identity error: %v", identityErr)
	}
	if sess.GCodeHash != nil {
		t.Fatalf("identity persisted after error: %v", identityErr)
	}
}

func TestStartupRunningThenDelayedTaskIDIsNotAnObservedStart(t *testing.T) {
	svc := testService(t)
	svc.shutdownCtx = context.Background()
	mergeState(t, svc, telemetry.StateRunning, "", "/data/Metadata/plate_1.gcode")
	svc.handle(svc.startObserved(true))
	svc.rememberLifecycle()
	mergeRunning(t, svc, "late-task", "/data/Metadata/plate_1.gcode")
	svc.handle(svc.startObserved(false))
	if svc.current == nil || svc.current.StartObserved {
		t.Fatalf("delayed task start_observed = %v", svc.current)
	}
}

func TestOnlyARealLiveTransitionIntoRunningObservesStart(t *testing.T) {
	svc := testService(t)
	svc.shutdownCtx = context.Background()
	mergeState(t, svc, "PREPARE", "new-task", "")
	svc.handle(svc.startObserved(true))
	svc.rememberLifecycle()
	mergeRunning(t, svc, "new-task", "/data/Metadata/plate_1.gcode")
	svc.handle(svc.startObserved(false))
	if svc.current == nil || !svc.current.StartObserved {
		t.Fatalf("live transition start_observed = %v", svc.current)
	}
}

func TestRepeatedRunningTaskChangeAndPauseDoNotInventStart(t *testing.T) {
	svc := testService(t)
	svc.shutdownCtx = context.Background()
	mergeRunning(t, svc, "first", "/data/Metadata/plate_1.gcode")
	svc.handle(svc.startObserved(true))
	svc.rememberLifecycle()
	mergeRunning(t, svc, "second", "/data/Metadata/plate_1.gcode")
	svc.handle(svc.startObserved(false))
	if svc.current == nil || svc.current.StartObserved {
		t.Fatalf("task-change start_observed = %v", svc.current)
	}
}

func TestReconnectSnapshotCannotClaimAnObservedStart(t *testing.T) {
	svc := testService(t)
	svc.shutdownCtx = context.Background()
	svc.previousGCodeState = telemetry.StateIdle
	svc.lifecycleContinuous = false
	mergeRunning(t, svc, "after-gap", "/data/Metadata/plate_1.gcode")
	svc.handle(svc.startObserved(false))
	if svc.current == nil || svc.current.StartObserved {
		t.Fatalf("post-gap start_observed = %v", svc.current)
	}
}

func TestMergedIdleThenSplitRunningIdentityStartsOnlyTheNewJob(t *testing.T) {
	svc := testService(t)
	svc.shutdownCtx = context.Background()
	svc.processReport([]byte(`{"print":{"gcode_state":"RUNNING","task_id":"A","subtask_name":"A"}}`))
	if svc.current == nil || svc.current.TaskID != "A" {
		t.Fatalf("job A was not handled: %+v", svc.current)
	}
	svc.processReport([]byte(`{"print":{"gcode_state":"IDLE","task_id":"A"}}`))
	if svc.current != nil {
		t.Fatalf("job A remained current after IDLE: %+v", svc.current)
	}
	svc.processReport([]byte(`{"print":{"gcode_state":"RUNNING"}}`))
	if svc.current != nil {
		t.Fatalf("RUNNING without B identity reopened a phantom job: %+v", svc.current)
	}
	svc.processReport([]byte(`{"print":{"task_id":"B","subtask_name":"B"}}`))
	if svc.current == nil || svc.current.TaskID != "B" || !svc.current.StartObserved {
		t.Fatalf("split B identity was not a live observed start: %+v", svc.current)
	}
	svc.finalizing.Wait()
}

func TestReconnectPartialIdentityDeltaCannotRestoreStartContinuity(t *testing.T) {
	svc := testService(t)
	svc.shutdownCtx = context.Background()
	svc.processReport([]byte(`{"print":{"gcode_state":"RUNNING","task_id":"A"}}`))
	svc.noteLifecycleGap()
	svc.processReport([]byte(`{"print":{"task_id":"B"}}`))
	if svc.current == nil || svc.current.TaskID != "B" || svc.current.StartObserved {
		t.Fatalf("partial post-gap identity restored a start claim: %+v", svc.current)
	}
	svc.finalizing.Wait()
}

func TestReconnectStateLessReportCannotRestoreStartContinuity(t *testing.T) {
	for _, tc := range []struct {
		name       string
		firstAfter []byte
	}{
		{
			name:       "identity only",
			firstAfter: []byte(`{"print":{"task_id":"B"}}`),
		},
		{
			name:       "ordinary telemetry only",
			firstAfter: []byte(`{"print":{"nozzle_temper":220}}`),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := testService(t)
			svc.shutdownCtx = context.Background()
			svc.processReport([]byte(`{"print":{"gcode_state":"IDLE","task_id":"A"}}`))
			svc.noteLifecycleGap()
			svc.processReport(tc.firstAfter)
			svc.processReport([]byte(`{"print":{"gcode_state":"RUNNING","task_id":"B"}}`))

			if svc.current == nil || svc.current.TaskID != "B" || svc.current.StartObserved {
				t.Fatalf("post-gap state-less report restored a start claim: %+v", svc.current)
			}
			svc.finalizing.Wait()
		})
	}
}

func TestUninterruptedStateLessReportKeepsStartContinuity(t *testing.T) {
	svc := testService(t)
	svc.shutdownCtx = context.Background()
	svc.processReport([]byte(`{"print":{"gcode_state":"PREPARE","task_id":"B"}}`))
	svc.processReport([]byte(`{"print":{"nozzle_temper":220}}`))
	svc.processReport([]byte(`{"print":{"gcode_state":"RUNNING","task_id":"B"}}`))

	if svc.current == nil || svc.current.TaskID != "B" || !svc.current.StartObserved {
		t.Fatalf("uninterrupted state-less report lost a live start: %+v", svc.current)
	}
	svc.finalizing.Wait()
}

func TestResumedDiskSessionPreservesPreviouslyObservedStart(t *testing.T) {
	svc := testService(t)
	svc.shutdownCtx = context.Background()
	sess, _, err := svc.store.CreateObserved("resumed", "Bracket", 1, 1, true)
	if err != nil {
		t.Fatal(err)
	}
	mergeRunning(t, svc, sess.TaskID, "/data/Metadata/plate_1.gcode")
	svc.reconcile()
	if svc.current == nil || !svc.current.StartObserved {
		t.Fatalf("resumed start_observed = %v", svc.current)
	}
}

func TestLayerdeckRetriesMissingArtifactsForResumedActiveJob(t *testing.T) {
	svc := testService(t)
	svc.cfg.LayerdeckAPIURL = "https://material.layerdeck.net"
	svc.shutdownCtx = context.Background()
	clock := &fixedClock{now: time.Date(2026, 8, 30, 12, 0, 0, 0, time.UTC)}
	svc.clock = clock
	fetcher := &recordingArtifactFetcher{errs: []error{errors.New("identity is not ready")}}
	svc.artifacts = fetcher

	sess, _, err := svc.store.Create("task-1", "Bracket", 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	mergeRunning(t, svc, sess.TaskID, "/data/Metadata/plate_1.gcode")
	svc.reconcile()
	if !waitFor(t, func() bool { return fetcher.count() == 1 }) {
		t.Fatal("resumed active job did not fetch artifacts")
	}
	clock.Advance(artifactRetryInterval)
	svc.handle(false)
	if !waitFor(t, func() bool { return fetcher.count() == 2 }) {
		t.Fatal("active resumed job did not retry missing identity")
	}
}

func TestLayerdeckRetriesMissingArtifactsForResumedPausedJob(t *testing.T) {
	svc := testService(t)
	svc.cfg.LayerdeckAPIURL = "https://material.layerdeck.net"
	svc.shutdownCtx = context.Background()
	clock := &fixedClock{now: time.Date(2026, 8, 30, 12, 0, 0, 0, time.UTC)}
	svc.clock = clock
	fetcher := &recordingArtifactFetcher{errs: []error{errors.New("identity is not ready")}}
	svc.artifacts = fetcher

	sess, _, err := svc.store.Create("task-1", "Bracket", 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	mergeState(t, svc, "PAUSE", sess.TaskID, "/data/Metadata/plate_1.gcode")
	svc.reconcile()
	if !waitFor(t, func() bool { return fetcher.count() == 1 }) {
		t.Fatal("resumed paused job did not fetch artifacts")
	}
	clock.Advance(artifactRetryInterval)
	svc.handle(false)
	if !waitFor(t, func() bool { return fetcher.count() == 2 }) {
		t.Fatal("paused job did not retry missing identity")
	}
}

func TestFinalizationWaitsForAnActiveArtifactFetch(t *testing.T) {
	svc := testService(t)
	svc.cfg.Intro = 0
	svc.cfg.LayerdeckAPIURL = "https://material.layerdeck.net"
	svc.shutdownCtx = context.Background()
	fetcher := &blockingArtifactFetcher{
		started: make(chan ArtifactRequest, 1),
		release: make(chan struct{}),
	}
	svc.artifacts = fetcher
	sess, _, err := svc.store.Create("task-1", "Bracket", 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	svc.requestArtifacts(sess, "/data/Metadata/plate_1.gcode")
	<-fetcher.started

	done := make(chan struct{})
	go func() {
		svc.awaitArtifacts(sess)
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("finalization did not wait for the active artifact fetch")
	case <-time.After(10 * time.Millisecond):
	}
	close(fetcher.release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("finalization remained blocked after artifact persistence completed")
	}
}

type blockingReportSink struct {
	started chan struct{}
}

func (*blockingReportSink) Enqueue(layerdeck.Report) error { return nil }

type cancellingArtifactFetcher struct {
	started  chan struct{}
	finished chan struct{}
	path     string
}

func (f *cancellingArtifactFetcher) Fetch(ctx context.Context, _ ArtifactRequest) (ArtifactResult, error) {
	close(f.started)
	<-ctx.Done()
	time.Sleep(10 * time.Millisecond)
	if ctx.Err() == nil {
		if err := os.WriteFile(f.path, []byte("late artifact"), 0o600); err != nil {
			return ArtifactResult{}, err
		}
	}
	close(f.finished)
	return ArtifactResult{}, ctx.Err()
}

type lateArtifactFetcher struct {
	mu       sync.Mutex
	calls    int
	started  chan struct{}
	release  chan struct{}
	finished chan struct{}
}

type interleavingArtifactFetcher struct {
	firstStarted   chan struct{}
	releaseFirst   chan struct{}
	secondFinished chan struct{}
}

func (f *interleavingArtifactFetcher) Fetch(_ context.Context, req ArtifactRequest) (ArtifactResult, error) {
	switch req.JobName {
	case "First":
		close(f.firstStarted)
		<-f.releaseFirst
		return ArtifactResult{Preview: []byte("first preview")}, nil
	case "Second":
		close(f.secondFinished)
		return ArtifactResult{Preview: []byte("second preview")}, nil
	default:
		return ArtifactResult{}, fmt.Errorf("unexpected job %q", req.JobName)
	}
}

func (f *lateArtifactFetcher) Fetch(_ context.Context, _ ArtifactRequest) (ArtifactResult, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	close(f.started)
	<-f.release
	close(f.finished)
	return ArtifactResult{Preview: []byte("late preview")}, nil
}

func (f *lateArtifactFetcher) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (s *blockingReportSink) Shutdown(ctx context.Context) error {
	close(s.started)
	<-ctx.Done()
	return ctx.Err()
}

func TestShutdownIsBoundedWhileFinalizationAndReportSinkAreBusy(t *testing.T) {
	svc := testService(t)
	svc.cfg.LayerdeckShutdownTimeout = 10 * time.Millisecond
	svc.reports = &blockingReportSink{started: make(chan struct{})}
	svc.finalizing.Add(1)

	done := make(chan struct{})
	go func() {
		svc.shutdown()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("shutdown waited past its configured bound")
	}
	select {
	case <-svc.reports.(*blockingReportSink).started:
	default:
		t.Fatal("shutdown did not coordinate report sink shutdown")
	}
	svc.finalizing.Done()
}

func TestShutdownCancelsAndJoinsArtifactFetches(t *testing.T) {
	svc := testService(t)
	svc.cfg.Intro = 0
	svc.cfg.LayerdeckAPIURL = "https://material.layerdeck.net"
	svc.cfg.LayerdeckShutdownTimeout = 100 * time.Millisecond
	artifactCtx, cancelArtifacts := context.WithCancel(context.Background())
	svc.artifactCtx = artifactCtx
	svc.artifactStop = cancelArtifacts
	fetcher := &cancellingArtifactFetcher{
		started: make(chan struct{}), finished: make(chan struct{}),
		path: filepath.Join(t.TempDir(), "late-artifact"),
	}
	svc.artifacts = fetcher
	sess, _, err := svc.store.Create("task-1", "Bracket", 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	svc.requestArtifacts(sess, "/data/Metadata/plate_1.gcode")
	<-fetcher.started

	svc.shutdown()
	select {
	case <-fetcher.finished:
	default:
		t.Fatal("artifact fetch goroutine survived shutdown")
	}
	if _, err := os.Stat(fetcher.path); !os.IsNotExist(err) {
		t.Fatalf("artifact persisted after shutdown: %v", err)
	}
}

func TestShutdownRejectsLateNonCooperativeArtifactResult(t *testing.T) {
	svc := testService(t)
	svc.cfg.Intro = time.Second
	svc.cfg.LayerdeckShutdownTimeout = 10 * time.Millisecond
	svc.shutdownCtx = context.Background()
	fetcher := &lateArtifactFetcher{
		started: make(chan struct{}), release: make(chan struct{}), finished: make(chan struct{}),
	}
	svc.artifacts = fetcher
	sess, _, err := svc.store.Create("task-1", "Bracket", 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	svc.requestArtifacts(sess, "/data/Metadata/plate_1.gcode")
	<-fetcher.started
	svc.startFinalize(sess, telemetry.StateFinish)

	svc.shutdown()
	select {
	case <-fetcher.finished:
		t.Fatal("non-cooperative fetch completed before its late release")
	default:
	}
	close(fetcher.release)
	<-fetcher.finished
	if got := sess.PreviewPath(); got != "" {
		t.Fatalf("late artifact persisted at %q after shutdown", got)
	}
	svc.requestArtifacts(sess, "/data/Metadata/plate_1.gcode")
	if got := fetcher.count(); got != 1 {
		t.Fatalf("late artifact restarted work %d times", got)
	}
}

func TestTerminalFinalizationReleasesArtifactCoordination(t *testing.T) {
	svc := testService(t)
	svc.cfg.Intro = 0
	svc.cfg.MinFrames = 1
	svc.cfg.LayerdeckAPIURL = "https://material.layerdeck.net"
	svc.shutdownCtx = context.Background()
	fetcher := &recordingArtifactFetcher{}
	svc.artifacts = fetcher
	sess, _, err := svc.store.Create("task-1", "Bracket", 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	svc.requestArtifacts(sess, "/data/Metadata/plate_1.gcode")
	if !waitFor(t, func() bool { return artifactComplete(svc, sess.TaskID) }) {
		t.Fatal("artifact coordination did not complete")
	}

	svc.finalize(sess, telemetry.StateFinish, true)
	if artifactExists(svc, sess.TaskID) {
		t.Fatal("terminal session kept completed artifact coordination")
	}
}

func TestReusedTaskIDStartsFreshArtifactCoordination(t *testing.T) {
	svc := testService(t)
	svc.cfg.Intro = 0
	svc.cfg.LayerdeckAPIURL = "https://material.layerdeck.net"
	svc.shutdownCtx = context.Background()
	fetcher := &recordingArtifactFetcher{}
	svc.artifacts = fetcher
	first, _, err := svc.store.Create("reused-id", "First", 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	svc.requestArtifacts(first, "/data/Metadata/plate_1.gcode")
	if !waitFor(t, func() bool { return artifactComplete(svc, first.TaskID) }) {
		t.Fatal("first artifact coordination did not complete")
	}
	svc.store.Discard(first)

	second, _, err := svc.store.Create("reused-id", "Second", 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	svc.requestArtifacts(second, "/data/Metadata/plate_2.gcode")
	if !waitFor(t, func() bool { return fetcher.count() == 2 && artifactComplete(svc, second.TaskID) }) {
		t.Fatal("reused task ID inherited completed artifact coordination")
	}

	svc.releaseArtifactJob(first)
	if !artifactOwnedBy(svc, second.TaskID, second) {
		t.Fatal("old finalizer removed newer session artifact coordination")
	}
}

func TestOldFinalizerCannotTouchReplacementSessionAfterArtifactWake(t *testing.T) {
	svc := testService(t)
	svc.cfg.Intro = time.Second
	svc.cfg.MinFrames = 1
	svc.cfg.LayerdeckAPIURL = "https://material.layerdeck.net"
	svc.shutdownCtx = context.Background()
	fetcher := &interleavingArtifactFetcher{
		firstStarted: make(chan struct{}), releaseFirst: make(chan struct{}), secondFinished: make(chan struct{}),
	}
	svc.artifacts = fetcher
	first, _, err := svc.store.Create("reused-id", "First", 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	svc.requestArtifacts(first, "/data/Metadata/plate_1.gcode")
	<-fetcher.firstStarted
	awaitEntered := make(chan struct{})
	svc.artifactAwaitHook = func(sess *session.Session) {
		if sess == first {
			close(awaitEntered)
		}
	}
	svc.startFinalize(first, telemetry.StateFinish)
	select {
	case <-awaitEntered:
	case <-time.After(time.Second):
		t.Fatal("old finalizer did not capture its artifact wait")
	}

	svc.store.Discard(first)
	second, _, err := svc.store.Create("reused-id", "Second", 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	svc.requestArtifacts(second, "/data/Metadata/plate_2.gcode")
	<-fetcher.secondFinished
	if !waitFor(t, func() bool {
		return second.PreviewPath() != "" && artifactOwnedBy(svc, second.TaskID, second)
	}) {
		t.Fatal("replacement session did not install its own artifact state")
	}

	close(fetcher.releaseFirst)
	finalized := make(chan struct{})
	go func() {
		svc.finalizing.Wait()
		close(finalized)
	}()
	select {
	case <-finalized:
	case <-time.After(time.Second):
		t.Fatal("old finalizer did not exit after its artifact completed")
	}
	preview, err := os.ReadFile(second.PreviewPath())
	if err != nil || string(preview) != "second preview" {
		t.Fatalf("old finalizer touched replacement staging: preview=%q err=%v", preview, err)
	}
	if !artifactOwnedBy(svc, second.TaskID, second) {
		t.Fatal("old finalizer removed replacement artifact coordination")
	}
}

func artifactComplete(svc *Service, taskID string) bool {
	svc.artifactMu.Lock()
	defer svc.artifactMu.Unlock()
	job := svc.artifactJobs[taskID]
	return job != nil && job.complete && !job.fetching
}

func artifactExists(svc *Service, taskID string) bool {
	svc.artifactMu.Lock()
	defer svc.artifactMu.Unlock()
	return svc.artifactJobs[taskID] != nil
}

func artifactOwnedBy(svc *Service, taskID string, sess *session.Session) bool {
	svc.artifactMu.Lock()
	defer svc.artifactMu.Unlock()
	job := svc.artifactJobs[taskID]
	return job != nil && job.session == sess
}

func mergeRunning(t *testing.T, svc *Service, taskID, gcodeFile string) {
	t.Helper()
	mergeState(t, svc, "RUNNING", taskID, gcodeFile)
}

func mergeState(t *testing.T, svc *Service, state, taskID, gcodeFile string) {
	t.Helper()
	payload := `{"print":{"gcode_state":"` + state + `","task_id":"` + taskID +
		`","subtask_name":"Bracket","gcode_file":"` + gcodeFile + `"}}`
	if !svc.state.Merge([]byte(payload)) {
		t.Fatal("running report did not merge")
	}
}

func waitFor(t *testing.T, check func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(testWait)
	for time.Now().Before(deadline) {
		if check() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return check()
}

func TestTheReminderRepeatsAfterTheInterval(t *testing.T) {
	svc, out := captureLogs(t)

	svc.noteIdle("IDLE")
	svc.idleLogged = time.Now().Add(-idleReminder - time.Second)
	svc.noteIdle("IDLE")

	if got := strings.Count(out.String(), "waiting for a job"); got != 2 {
		t.Fatalf("the reminder did not repeat:\n%s", out)
	}
}
