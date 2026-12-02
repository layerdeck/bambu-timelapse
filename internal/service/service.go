// Package service wires telemetry, capture, encoding and upload together.
package service

import (
	"context"
	"errors"
	"fmt"
	"html"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"github.com/openserbia/bambu-timelapse/internal/camera"
	"github.com/openserbia/bambu-timelapse/internal/config"
	"github.com/openserbia/bambu-timelapse/internal/layerdeck"
	"github.com/openserbia/bambu-timelapse/internal/preview"
	"github.com/openserbia/bambu-timelapse/internal/session"
	"github.com/openserbia/bambu-timelapse/internal/telemetry"
	"github.com/openserbia/bambu-timelapse/internal/uploader"
)

const (
	// uploadAttempts is how many times a retryable upload failure is retried
	// before the job is parked for inspection.
	uploadAttempts = 3

	// MQTT connection tuning. The printer is on the LAN and reports
	// continuously, so a lost session should be re-established quickly but
	// back off rather than hammer a powered-off printer.
	connectRetryInterval = 10 * time.Second
	maxReconnectInterval = 60 * time.Second
	mqttKeepAlive        = 30 * time.Second
	disconnectGraceMS    = 2000

	// captureDrainLimit bounds how long finalisation waits for an in-flight
	// grab; a stuck ffmpeg must not hold up the post forever.
	captureDrainLimit = 10 * time.Second

	// idleReminder is how often an unchanged idle state is repeated, so a
	// waiting service is visibly alive without flooding the log with a line
	// per report.
	idleReminder = 5 * time.Minute

	// Filename component limits, matching what the media API enforces.
	printerNameLimit = 20
	jobNameLimit     = 60

	// mqttPort is the printer's TLS MQTT listener.
	mqttPort = "8883"

	// mibShift converts bytes to MiB for log lines.
	mibShift = 20
	// captionPerm keeps the caption file owner-only, like the rest of staging.
	captionPerm = 0o600
	// previewPerm matches it: the plate render says what is being printed.
	previewPerm = 0o600
	// artifactScratchPerm keeps transient printer archives private under the
	// same staging tree that preflight proves writable.
	artifactScratchPerm    = 0o700
	artifactScratchDirName = "artifacts"

	// artifactRetryInterval lets the printer finish publishing a cloud job's
	// 3mf before we ask again. It also prevents a missing file from turning
	// every MQTT delta into an FTPS connection attempt.
	artifactRetryInterval = 10 * time.Second

	// unknownOutcome keeps stale and displaced sessions useful as media without
	// inventing a printer result that this process did not observe.
	unknownOutcome = "UNKNOWN"
)

// Clock supplies timestamps used by lifecycle coordination. Keeping it at
// the point of use makes retry timing deterministic in tests without moving
// wall-clock policy into telemetry or session storage.
type Clock interface {
	Now() time.Time
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// ArtifactRequest is the immutable printer state that an asynchronous
// artifact lookup needs. gcode_file is a merged MQTT field, so the service
// takes this copy before releasing the callback to another goroutine.
type ArtifactRequest struct {
	JobName      string
	GCodeFile    string
	NeedPreview  bool
	NeedIdentity bool
}

// ArtifactResult is data fetched from the printer. The service owns all
// persistence, so it can reject a late result once shutdown closes admission.
type ArtifactResult struct {
	Preview       []byte
	PreviewErr    error
	GCodeHash     string
	PlateName     string
	Engine        string
	SlicerVersion string
	IdentityErr   error
}

// ArtifactFetcher retrieves print artifacts while the printer still retains
// them. Its implementation belongs here because service.go is the one place
// that joins printer state, preview storage, and later lifecycle identity.
// A valid implementation must return promptly when ctx is cancelled. It must
// return data only; it never writes session state or staging files itself.
type ArtifactFetcher interface {
	Fetch(context.Context, ArtifactRequest) (ArtifactResult, error)
}

// ReportSink is the consumer-owned Layerdeck outbox seam. Keeping persistence
// here lets terminal reporting happen before media work without coupling the
// camera and uploader packages to Material's delivery machinery.
type ReportSink interface {
	Enqueue(layerdeck.Report) error
	Shutdown(context.Context) error
}

type noopReportSink struct{}

func (noopReportSink) Enqueue(layerdeck.Report) error { return nil }
func (noopReportSink) Shutdown(context.Context) error { return nil }

// terminalObservation is copied from the MQTT callback before it gives any
// asynchronous finalizer a chance to drain, sleep, encode, or upload.
type terminalObservation struct {
	state        string
	endedAt      time.Time
	failureLayer *int
	reportable   bool
}

// finalizationOutcome separates the printer outcome shown with media from a
// lifecycle report. Reconciled and replaced sessions retain their video but
// deliberately carry no report because their terminal state is unknown.
type finalizationOutcome struct {
	mediaState string
	report     *terminalObservation
}

type previewArtifactFetcher struct {
	host         string
	accessCode   string
	scratchDir   string
	timeout      time.Duration
	archiveLimit int64
	gcodeLimit   int64
}

func (f previewArtifactFetcher) Fetch(ctx context.Context, req ArtifactRequest) (ArtifactResult, error) {
	var result ArtifactResult
	if req.NeedPreview {
		result.Preview, result.PreviewErr = preview.FetchPreview(ctx, f.host, f.accessCode, req.JobName,
			req.GCodeFile, f.scratchDir, f.archiveLimit, f.timeout)
	}
	if req.NeedIdentity {
		artifact, err := preview.Fetch(ctx, f.host, f.accessCode, req.JobName, req.GCodeFile,
			f.scratchDir, f.archiveLimit, f.gcodeLimit, f.timeout)
		if err != nil {
			result.IdentityErr = err
		} else {
			result.GCodeHash = artifact.GCodeHash
			result.PlateName = artifact.PlateName
			result.Engine = artifact.Engine
			result.SlicerVersion = artifact.SlicerVersion
			if len(artifact.Preview) > 0 {
				result.Preview = artifact.Preview
				result.PreviewErr = nil
			}
		}
	}
	return result, nil
}

type artifactJob struct {
	session    *session.Session
	fetching   bool
	complete   bool
	finalizing bool
	retryAt    time.Time
	done       chan struct{}
}

// Service is the running daemon.
type Service struct {
	cfg       *config.Config
	log       *slog.Logger
	state     *telemetry.State
	store     *session.Store
	cam       *camera.Camera
	tools     camera.Tools
	up        *uploader.Uploader
	m         *Metrics
	clock     Clock
	artifacts ArtifactFetcher
	reports   ReportSink

	mu      sync.Mutex
	current *session.Session
	// previous lifecycle state records what this process saw, rather than
	// mistaking a delayed delta for proof that a print just began.
	previousGCodeState    string
	lifecycleContinuous   bool
	lifecycleTaskID       string
	lifecycleStartPending bool
	// reconciled guards the startup pass so it runs once, on the first
	// snapshot that actually carries a printer state.
	reconciled bool
	// idleState and idleLogged rate-limit the "nothing to capture" line. The
	// printer reports every few seconds; saying it every time would bury the
	// log, and never saying it leaves a waiting service looking like a hung
	// one.
	idleState  string
	idleLogged time.Time

	// font is the path drawtext draws with, resolved once at startup. Empty
	// means captions are off for this run.
	font string

	// stop ends Run early, which is how a one-shot recording finishes after
	// the print it was started for.
	stop context.CancelFunc

	capturing   atomic.Bool
	lastReport  atomic.Int64
	mqttUp      atomic.Bool
	finalizing  sync.WaitGroup
	shutdownCtx context.Context

	artifactMu   sync.Mutex
	artifactJobs map[string]*artifactJob
	artifactCtx  context.Context
	artifactStop context.CancelFunc
	artifactWG   sync.WaitGroup
	artifactOff  bool
	artifactDone chan struct{}
	// artifactAwaitHook is nil in normal construction. Tests use it to prove
	// ownership replacement after a finalizer captures its old wait channel.
	artifactAwaitHook func(*session.Session)
	// finalizeStartHook is a test-only interleaving seam for the narrow gap
	// between observing a terminal MQTT delta and entering its finalizer.
	finalizeStartHook func()
}

// New builds the service.
func New(cfg *config.Config, log *slog.Logger) (*Service, error) {
	store, err := session.NewStore(cfg.StagingDir)
	if err != nil {
		return nil, fmt.Errorf("staging: %w", err)
	}
	artifactScratch := filepath.Join(store.Root(), artifactScratchDirName)
	if err := os.MkdirAll(artifactScratch, artifactScratchPerm); err != nil {
		return nil, fmt.Errorf("artifact scratch: %w", err)
	}
	if err := os.Chmod(artifactScratch, artifactScratchPerm); err != nil {
		return nil, fmt.Errorf("artifact scratch permissions: %w", err)
	}
	tools := camera.NewTools(cfg.FFmpegBin, cfg.FFprobeBin)
	artifactCtx, artifactStop := context.WithCancel(context.Background())
	svc := &Service{
		cfg:   cfg,
		tools: tools,
		log:   log,
		state: telemetry.NewState(),
		store: store,
		cam:   camera.New(cfg.Host, cfg.AccessCode, cfg.CaptureTimeout, tools),
		up:    uploader.New(cfg.APIURL, cfg.APIToken, cfg.APIFields),
		m:     NewMetrics(),
		clock: systemClock{},
		artifacts: previewArtifactFetcher{
			host: cfg.Host, accessCode: cfg.AccessCode, timeout: cfg.PreviewTimeout,
			scratchDir: artifactScratch, archiveLimit: cfg.LayerdeckArchiveMax, gcodeLimit: cfg.LayerdeckGCodeMax,
		},
		reports:      noopReportSink{},
		artifactJobs: make(map[string]*artifactJob),
		artifactCtx:  artifactCtx,
		artifactStop: artifactStop,
		artifactDone: make(chan struct{}),
	}
	if cfg.LayerdeckEnabled() {
		client, err := layerdeck.NewClient(cfg.LayerdeckAPIURL, cfg.LayerdeckAPIToken, cfg.LayerdeckRequestTimeout)
		if err != nil {
			return nil, fmt.Errorf("layerdeck client: %w", err)
		}
		outbox, err := layerdeck.NewOutbox(cfg.StagingDir)
		if err != nil {
			return nil, fmt.Errorf("layerdeck outbox: %w", err)
		}
		svc.reports = layerdeck.NewWorker(outbox, client)
	}
	if cfg.Overlay {
		svc.font = svc.resolveFont()
	}
	return svc, nil
}

// resolveFont settles on a font once, at startup, rather than at the encode,
// which runs once, at the end of a print. Failing to find one costs the
// caption and says so; it is never a reason not to record the print.
func (s *Service) resolveFont() string {
	if s.cfg.OverlayFont != "" {
		_, err := os.Stat(s.cfg.OverlayFont)
		if err == nil {
			return s.cfg.OverlayFont
		}
		s.log.Warn("OVERLAY_FONT is unreadable; using the bundled font",
			"path", s.cfg.OverlayFont, "err", err)
	}
	font, err := camera.BundledFont(s.store.Root())
	if err != nil {
		s.log.Warn("no font to draw with; captions are off for this run", "err", err)
		return ""
	}
	return font
}

// RunTimed captures on a clock rather than on layer changes, and never speaks
// to the printer's telemetry at all.
//
// It exists because the interesting parts of this service are testable in a
// minute: the crop, the caption, the held ends, the encode. Meanwhile a
// layer-synced capture needs a print. An idle printer still serves its camera.
// The result is deliberately not layer synced and carries no layer counter:
// there are no layers, and a caption that implied otherwise would be a claim
// the video contradicts.
func (s *Service) RunTimed(ctx context.Context, every time.Duration, maxFrames int) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.stop = cancel
	s.shutdownCtx = ctx
	s.resetArtifactContext(ctx)

	if err := s.preflight(ctx); err != nil {
		return err
	}

	// A synthetic identity: the resume key exists to survive restarts, and a
	// timed capture that outlives one is not something anyone wants resumed.
	taskID := fmt.Sprintf("timed-%d", s.clock.Now().Unix())
	sess, _, err := s.store.Create(taskID, "timed capture", 0, 0)
	if err != nil {
		return fmt.Errorf("staging: %w", err)
	}
	s.log.Info("capturing on a timer",
		"every", every, "frames", maxFrames, "dir", sess.Dir())

	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for maxFrames <= 0 || sess.Frames < maxFrames {
		select {
		case <-ctx.Done():
			s.log.Info("stopping; encoding what was captured", "frames", sess.Frames)
			s.finalize(sess, telemetry.StateFinish, true)
			return nil
		case <-ticker.C:
		}

		dest := sess.FramePath()
		if err := s.cam.Grab(ctx, dest); err != nil {
			// Not fatal: one refused RTSPS session should not end a capture
			// that is otherwise working.
			s.log.Warn("frame grab failed", "err", err)
			s.m.CaptureFailures.Inc()
			continue
		}
		sess.Frames++
		_ = sess.Save()
		s.m.FramesCaptured.Inc()
		s.m.SessionFrames.Set(float64(sess.Frames))
		s.log.Info("frame captured", "n", sess.Frames)
	}

	s.finalize(sess, telemetry.StateFinish, true)
	return nil
}

// Run connects to the printer and blocks until ctx is cancelled.
func (s *Service) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.stop = cancel
	s.shutdownCtx = ctx
	s.resetArtifactContext(ctx)

	// Before anything is captured: a print runs for hours, and finding out at
	// the encode that ffmpeg was never installed wastes all of them.
	if err := s.preflight(ctx); err != nil {
		return err
	}

	if n := s.store.SweepFailed(s.cfg.FailedTTL); n > 0 {
		s.log.Info("swept expired failed jobs", "count", n)
	}
	if s.cfg.APIURL != "" {
		go s.retryParked(ctx)
	}

	opts := mqtt.NewClientOptions().
		AddBroker("ssl://" + net.JoinHostPort(s.cfg.Host, mqttPort)).
		SetClientID(fmt.Sprintf("bambu-timelapse-%d", s.clock.Now().UnixNano())).
		SetUsername("bblp").
		SetPassword(s.cfg.AccessCode).
		// The printer presents a self-signed certificate for its own LAN IP.
		SetTLSConfig(insecureTLS()).
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetConnectRetryInterval(connectRetryInterval).
		SetMaxReconnectInterval(maxReconnectInterval).
		SetKeepAlive(mqttKeepAlive).
		// Sequential delivery: onMessage merges into shared state and trips the
		// one-shot reconcile latch. Concurrent callbacks would race both.
		SetOrderMatters(true)

	opts.OnConnect = s.onConnect
	opts.OnConnectionLost = func(_ mqtt.Client, err error) {
		s.mqttUp.Store(false)
		s.m.MQTTUp.Set(0)
		s.noteLifecycleGap()
		s.log.Warn("mqtt connection lost", "err", err)
	}

	client := mqtt.NewClient(opts)
	token := client.Connect()
	token.Wait()
	if err := token.Error(); err != nil {
		// Not fatal: SetConnectRetry keeps trying, and a printer that is simply
		// powered off should not crash-loop the container.
		s.log.Error("initial mqtt connect failed; retrying in background", "err", err)
	}

	<-ctx.Done()
	s.log.Info("shutting down; waiting for in-flight finalisation")
	client.Disconnect(disconnectGraceMS)
	s.shutdown()
	return nil
}

// shutdown gives finalisation and the report worker one bounded window to
// stop. A capture archive is valuable, but a container that never exits is
// harder to recover than a parked job on the next boot.
func (s *Service) shutdown() {
	s.stopArtifacts()
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.LayerdeckShutdownTimeout)
	defer cancel()

	finalizingWait := make(chan struct{})
	go func() {
		s.finalizing.Wait()
		close(finalizingWait)
	}()
	artifactsWait := make(chan struct{})
	go func() {
		s.artifactWG.Wait()
		close(artifactsWait)
	}()
	var finalizingDone <-chan struct{} = finalizingWait
	var artifactsDone <-chan struct{} = artifactsWait
	for finalizingDone != nil || artifactsDone != nil {
		select {
		case <-finalizingDone:
			finalizingDone = nil
		case <-artifactsDone:
			artifactsDone = nil
		case <-ctx.Done():
			s.log.Warn("shutdown timed out waiting for finalisation or artifacts",
				"timeout", s.cfg.LayerdeckShutdownTimeout)
			finalizingDone, artifactsDone = nil, nil
		}
	}
	if err := s.reports.Shutdown(ctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		s.log.Warn("report sink shutdown failed", "err", err)
	}
}

// resetArtifactContext gives this run a cancellable owner for every artifact
// fetch. It is separate from finalization so shutdown can stop fetches before
// it waits for either worker group.
func (s *Service) resetArtifactContext(parent context.Context) {
	s.artifactMu.Lock()
	defer s.artifactMu.Unlock()
	s.artifactStop()
	s.artifactCtx, s.artifactStop = context.WithCancel(parent)
	s.artifactOff = false
	s.artifactDone = make(chan struct{})
}

// stopArtifacts closes the admission gate before waiting on the group. That
// keeps a late MQTT callback from adding a fetch while shutdown is already
// waiting for the in-flight set to drain.
func (s *Service) stopArtifacts() {
	s.artifactMu.Lock()
	defer s.artifactMu.Unlock()
	if s.artifactOff {
		return
	}
	s.artifactOff = true
	s.artifactStop()
	close(s.artifactDone)
}

func (s *Service) onConnect(client mqtt.Client) {
	s.mqttUp.Store(true)
	s.m.MQTTUp.Set(1)

	topic := fmt.Sprintf("device/%s/report", s.cfg.Serial)
	if token := client.Subscribe(topic, 0, s.onMessage); token.Wait() && token.Error() != nil {
		s.log.Error("subscribe failed", "topic", topic, "err", token.Error())
		return
	}
	s.log.Info("connected", "topic", topic)

	// Ask for a full snapshot immediately. Reports are deltas and a full one
	// arrives only every 20-55s, so without this a reconnect leaves the service
	// blind for up to a minute, exactly when it most needs to know whether a
	// job is still running and which one.
	req := fmt.Sprintf("device/%s/request", s.cfg.Serial)
	payload := `{"pushing":{"sequence_id":"0","command":"pushall"}}`
	if token := client.Publish(req, 0, false, payload); token.Wait() && token.Error() != nil {
		s.log.Warn("pushall request failed; falling back to periodic reports",
			"err", token.Error())
	}
}

func (s *Service) onMessage(_ mqtt.Client, msg mqtt.Message) {
	s.lastReport.Store(s.clock.Now().Unix())
	s.processReport(msg.Payload())
}

// processReport is the MQTT callback's lifecycle path, factored so tests can
// feed ordinary merged deltas without fabricating an mqtt.Message.
func (s *Service) processReport(payload []byte) {
	evidence, report := telemetry.Evidence(payload)
	if !report || !s.state.Merge(payload) {
		return
	}
	s.observe()

	startup := !s.reconciled && s.state.GcodeState() != ""
	if startup {
		s.reconciled = true
		s.reconcile()
	}
	taskID, startedHere, terminal := s.observeLifecycle(startup, evidence)
	s.handleTask(taskID, startedHere, terminal)
}

// startObserved is true only when the live stream showed a transition into
// RUNNING. A startup snapshot, a repeated RUNNING delta, a pause resume, or a
// task id that arrives after RUNNING do not prove when the job started.
func (s *Service) startObserved(startup bool) bool {
	s.mu.Lock()
	continuous, previous := s.lifecycleContinuous, s.previousGCodeState
	s.mu.Unlock()
	if startup || !continuous || s.state.TaskID() == "" || s.state.GcodeState() != telemetry.StateRunning {
		return false
	}
	return previous != telemetry.StateRunning && previous != telemetry.StatePause
}

func (s *Service) rememberLifecycle() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.previousGCodeState = s.state.GcodeState()
	s.lifecycleContinuous = true
}

// observeLifecycle returns the identity this report sequence has earned and
// whether it includes a trustworthy observed start. Terminal reports clear
// the candidate. A RUNNING delta without an explicit identity waits for a
// later task-id delta rather than borrowing one from merged telemetry.
func (s *Service) observeLifecycle(startup bool, evidence telemetry.LifecycleEvidence) (taskID string, startedHere bool, terminal *terminalObservation) {
	s.mu.Lock()
	defer s.mu.Unlock()

	terminal = s.observeTerminalLocked(startup, evidence)
	s.applyLifecycleEvidence(evidence)
	startedHere = s.observedStartFromEvidence(startup, evidence)

	if evidence.HasState {
		s.previousGCodeState = evidence.State
		// A state-less report may be an ordinary delta after a continuous
		// stream, but after a connection gap it cannot prove that no lifecycle
		// transition was missed. Only explicit state evidence re-establishes
		// continuity.
		s.lifecycleContinuous = true
	}
	taskID = s.lifecycleTaskID
	return taskID, startedHere, terminal
}

// observeTerminalLocked distinguishes a terminal delta the process actually
// watched happen from a merged terminal value that merely arrived after a
// restart or MQTT gap. The state has already merged, so FAILED takes its layer
// from the same terminal observation rather than from later telemetry.
func (s *Service) observeTerminalLocked(startup bool, evidence telemetry.LifecycleEvidence) *terminalObservation {
	if !evidence.HasState || !isTerminalState(evidence.State) {
		return nil
	}
	observation := &terminalObservation{state: evidence.State, endedAt: s.clock.Now().UTC()}
	if evidence.State == telemetry.StateFailed {
		layer := s.state.Layer()
		observation.failureLayer = &layer
	}
	if startup || !s.lifecycleContinuous || !isActiveState(s.previousGCodeState) || s.lifecycleTaskID == "" ||
		s.current == nil || s.current.TaskID != s.lifecycleTaskID {
		return observation
	}
	if evidence.HasTaskID && evidence.TaskID != s.lifecycleTaskID {
		return observation
	}
	observation.reportable = true
	return observation
}

func isActiveState(state string) bool {
	return state == telemetry.StateRunning || state == telemetry.StatePause
}

func (s *Service) applyLifecycleEvidence(evidence telemetry.LifecycleEvidence) {
	if evidence.HasState && isTerminalState(evidence.State) {
		s.lifecycleTaskID = ""
		return
	}
	if evidence.HasTaskID {
		s.lifecycleTaskID = evidence.TaskID
	}
}

func (s *Service) observedStartFromEvidence(startup bool, evidence telemetry.LifecycleEvidence) bool {
	switch {
	case startup || !s.lifecycleContinuous:
		s.lifecycleStartPending = false
	case evidence.HasState && evidence.State != telemetry.StateRunning:
		s.lifecycleStartPending = false
	case evidence.HasState && s.previousGCodeState != telemetry.StateRunning && s.previousGCodeState != telemetry.StatePause:
		return s.startOrPend()
	case s.lifecycleStartPending && s.lifecycleTaskID != "" && s.state.GcodeState() == telemetry.StateRunning:
		s.lifecycleStartPending = false
		return true
	}
	return false
}

func (s *Service) startOrPend() bool {
	if s.lifecycleTaskID == "" {
		s.lifecycleStartPending = true
		return false
	}
	s.lifecycleStartPending = false
	return true
}

func isTerminalState(state string) bool {
	return state == telemetry.StateFinish || state == telemetry.StateFailed || state == telemetry.StateIdle
}

func (s *Service) noteLifecycleGap() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lifecycleContinuous = false
	s.lifecycleStartPending = false
	s.lifecycleTaskID = ""
}

// observe refreshes the gauges that mirror printer state.
func (s *Service) observe() {
	s.m.Layer.Set(float64(s.state.Layer()))
	s.m.TotalLayers.Set(float64(s.state.TotalLayers()))
	s.m.Progress.Set(float64(s.state.Progress()))
	s.m.Nozzle.Set(s.state.Nozzle())
	s.m.Bed.Set(s.state.Bed())
	s.m.SetState(s.state.GcodeState())
}

// reconcile settles what to do with sessions left on disk by a previous
// process: a crash, a reboot, or a container restart mid-print.
func (s *Service) reconcile() {
	live := s.state.TaskID()
	running := s.state.GcodeState() == telemetry.StateRunning || s.state.GcodeState() == telemetry.StatePause

	sessions, err := s.store.List()
	if err != nil {
		s.log.Error("cannot list staging", "err", err)
		return
	}
	for _, sess := range sessions {
		switch {
		case running && sess.TaskID == live:
			// Same job still printing: adopt it. Keeping StartedAt from disk
			// is what keeps the caption's duration honest across a restart.
			s.mu.Lock()
			s.current = sess
			s.mu.Unlock()
			s.m.SessionFrames.Set(float64(sess.Frames))
			s.log.Info("resumed session after restart",
				"task_id", sess.TaskID, "frames", sess.Frames,
				"last_layer", sess.LastLayer, "started_at", sess.StartedAt)
			s.requestArtifacts(sess, s.state.GcodeFile())
		default:
			// Either the printer moved on to another job or it is idle: this
			// one ended while we were down. Post what was captured rather than
			// throw away hours of frames.
			s.log.Info("finalising a session left by a previous run",
				"task_id", sess.TaskID, "frames", sess.Frames)
			s.startFinalize(sess, unknownOutcome)
		}
	}
}

// retryParked re-attempts uploads that were parked by an earlier run, so an
// endpoint outage during the night resolves itself rather than needing a
// human.
func (s *Service) retryParked(ctx context.Context) {
	entries, err := os.ReadDir(s.store.FailedDir())
	if err != nil {
		return
	}
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), "upload-failed-") {
			continue
		}
		dir := filepath.Join(s.store.FailedDir(), e.Name())
		video := findVideo(dir)
		if video == "" {
			continue
		}
		s.log.Info("retrying a parked upload", "dir", e.Name())
		cover := filepath.Join(dir, "cover.jpg")
		if _, err := os.Stat(cover); err != nil {
			cover = ""
		}
		w, h := s.tools.Dimensions(ctx, video)
		req := uploader.Request{
			VideoPath: video, CoverPath: cover,
			Filename: filepath.Base(video),
			Caption:  readCaption(dir),
			Width:    w, Height: h,
		}
		if ids, err := s.up.Post(ctx, req); err == nil {
			s.log.Info("parked upload succeeded", "ids", ids)
			s.m.Uploads.WithLabelValues("ok").Inc()
			_ = os.RemoveAll(dir)
		}
	}
}

// handle drives the job lifecycle from the merged state.
func (s *Service) handle(startedHere bool) {
	s.handleTask(s.state.TaskID(), startedHere, nil)
}

func (s *Service) handleTask(taskID string, startedHere bool, terminal *terminalObservation) {
	st := s.state.GcodeState()

	s.mu.Lock()
	cur := s.current
	s.mu.Unlock()

	switch st {
	case telemetry.StateRunning, telemetry.StatePause:
		cur = s.replaceActiveSession(cur, taskID)
		if cur == nil {
			observedStart := st == telemetry.StateRunning && startedHere
			cur = s.begin(taskID, observedStart)
			if cur == nil {
				return
			}
		}
		s.requestArtifacts(cur, s.state.GcodeFile())
		if st == telemetry.StatePause {
			return
		}
		s.mu.Lock()
		s.record(cur)
		layer := s.state.Layer()
		newLayer := changedLayer(layer, cur.LastLayer)
		if newLayer {
			cur.LastLayer = layer
			_ = cur.Save()
		}
		s.mu.Unlock()
		if newLayer {
			s.capture(cur, layer)
		}
	case telemetry.StateFinish, telemetry.StateFailed, telemetry.StateIdle:
		s.handleTerminal(cur, st, terminal)
	}
}

// replaceActiveSession keeps frames from a prior job out of a newly active
// one, regardless of whether the first state we see for the replacement is
// RUNNING or PAUSE. The old job did not earn a terminal report.
func (s *Service) replaceActiveSession(cur *session.Session, taskID string) *session.Session {
	if cur == nil || taskID == "" || cur.TaskID == taskID {
		return cur
	}
	s.log.Info("a new job became active while one was open",
		"was", cur.TaskID, "now", taskID, "frames", cur.Frames)
	s.mu.Lock()
	s.current = nil
	s.mu.Unlock()
	s.startFinalize(cur, unknownOutcome)
	return nil
}

func (s *Service) handleTerminal(cur *session.Session, state string, terminal *terminalObservation) {
	if terminal == nil {
		return
	}
	if cur == nil {
		s.noteIdle(state)
		return
	}
	s.mu.Lock()
	s.current = nil
	s.mu.Unlock()
	outcome := finalizationOutcome{mediaState: unknownOutcome}
	if terminal.reportable {
		outcome.mediaState = terminal.state
		outcome.report = terminal
	}
	s.startFinalizeOutcome(cur, outcome, false)
}

// noteIdle reports that the printer has nothing to capture, on every change
// of state and occasionally after that.
//
// Silence is ambiguous: a service waiting for someone to press print and one
// that has stopped listening produce exactly the same log, and the first
// thing anyone does with a recorder that "did nothing" is restart it.
func (s *Service) noteIdle(state string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now()
	if state == s.idleState && now.Sub(s.idleLogged) < idleReminder {
		return
	}
	s.idleState, s.idleLogged = state, now
	s.log.Info("printer is not printing; waiting for a job to start",
		"state", state, "next_note_in", idleReminder)
}

// changedLayer decides whether this report is worth a frame.
//
// Any change counts, not just an increase. Layer numbers only climb within a
// job, so a lower one means the number belongs to a different print.
// Requiring an increase there is what let one job's stale count lock out the
// whole of the next one.
func changedLayer(layer, last int) bool {
	return layer != last && layer > 0
}

func (s *Service) begin(taskID string, observedStart bool) *session.Session {
	if taskID == "" {
		// Without an identity there is no safe resume key, and a restart would
		// silently start a second session for the same print.
		s.log.Warn("printer is RUNNING but reports no task id; waiting")
		return nil
	}
	sess, resumed, err := s.store.CreateObserved(taskID, s.state.JobName(),
		s.state.TotalLayers(), s.state.Layer(), observedStart)
	if err != nil {
		s.log.Error("cannot open session", "err", err)
		return nil
	}
	s.mu.Lock()
	s.current = sess
	// Forget the idle note, so the next quiet spell is reported at once
	// rather than swallowed by the reminder interval.
	s.idleState = ""
	s.mu.Unlock()
	s.log.Info("job started",
		"task_id", taskID, "job", sess.JobName,
		"layers", sess.TotalLayers, "resumed", resumed, "partial", sess.Partial,
		"start_observed", sess.StartObserved)

	// Now or never: the printer keeps a cloud job's 3mf only while it is
	// printing it. The filename is copied before the asynchronous work starts;
	// later MQTT deltas can already describe another plate or another job.
	s.requestArtifacts(sess, s.state.GcodeFile())
	return sess
}

// requestArtifacts starts at most one lookup per session. Preview-only jobs
// get one best-effort attempt. Layerdeck jobs retry a missing artifact while
// the same job remains active, including sessions adopted after a restart.
func (s *Service) requestArtifacts(sess *session.Session, gcodeFile string) {
	needPreview := s.cfg.Intro > 0 && sess.PreviewPath() == ""
	needIdentity := s.cfg.LayerdeckEnabled()
	if !needPreview && !needIdentity {
		return
	}

	job, done, artifactCtx, ok := s.beginArtifactFetch(sess)
	if !ok {
		return
	}

	req := ArtifactRequest{
		JobName: sess.JobName, GCodeFile: gcodeFile, NeedPreview: needPreview, NeedIdentity: needIdentity,
	}
	go func() {
		defer s.artifactWG.Done()
		result, err := s.artifacts.Fetch(artifactCtx, req)
		admitted, err := s.finishArtifactFetch(sess, job, result, err, needPreview, needIdentity, done)
		if err != nil {
			s.log.Info("artifacts are not ready yet", "task_id", sess.TaskID, "err", err)
			return
		}
		if admitted && needPreview && sess.PreviewPath() != "" {
			s.log.Info("plate preview saved", "path", sess.PreviewPath())
		}
	}()
}

// beginArtifactFetch owns the short locked transition from an idle job to an
// in-flight fetch. A terminal lease blocks replacement until its finalizer
// releases the entry, which keeps a reused task id from sharing staging work.
func (s *Service) beginArtifactFetch(sess *session.Session) (*artifactJob, chan struct{}, context.Context, bool) {
	s.artifactMu.Lock()
	defer s.artifactMu.Unlock()

	if s.artifactOff {
		return nil, nil, nil, false
	}
	job := s.artifactJobs[sess.TaskID]
	if job != nil && job.session != sess && job.finalizing {
		return nil, nil, nil, false
	}
	if job == nil || job.session != sess {
		job = &artifactJob{session: sess}
		s.artifactJobs[sess.TaskID] = job
	}
	if job.fetching || job.complete || job.finalizing || s.clock.Now().Before(job.retryAt) {
		return nil, nil, nil, false
	}
	job.fetching = true
	job.done = make(chan struct{})
	s.artifactWG.Add(1)
	return job, job.done, s.artifactCtx, true
}

// finishArtifactFetch is the sole point that persists fetched data. It holds
// artifactMu while checking admission and writing the small preview, so a
// shutdown cannot delete or finalize the session between those two actions.
func (s *Service) finishArtifactFetch(
	sess *session.Session,
	job *artifactJob,
	result ArtifactResult,
	err error,
	needPreview bool,
	needIdentity bool,
	done chan struct{},
) (bool, error) {
	s.artifactMu.Lock()
	defer s.artifactMu.Unlock()

	admitted := !s.artifactOff && s.artifactJobs[sess.TaskID] == job && job.session == sess
	fetchErr := err
	var identityErr error
	if admitted && err == nil {
		s.mu.Lock()
		previewErr, persistedIdentityErr := persistArtifact(sess, result, needPreview, needIdentity)
		s.mu.Unlock()
		identityErr = persistedIdentityErr
		err = errors.Join(previewErr, identityErr)
	}
	job.fetching = false
	if admitted {
		if !needIdentity || (fetchErr == nil && identityErr == nil) {
			job.complete = true
		} else {
			job.retryAt = s.clock.Now().Add(artifactRetryInterval)
		}
	}
	close(done)
	return admitted, err
}

func persistArtifact(sess *session.Session, result ArtifactResult, needPreview, needIdentity bool) (previewErr, identityErr error) {
	if needPreview && len(result.Preview) > 0 {
		path := filepath.Join(sess.Dir(), session.PreviewFile)
		if err := os.WriteFile(path, result.Preview, previewPerm); err != nil {
			previewErr = fmt.Errorf("save plate preview: %w", err)
		}
	}
	if result.PreviewErr != nil {
		previewErr = result.PreviewErr
	}
	if !needIdentity {
		return previewErr, nil
	}
	if result.IdentityErr != nil {
		return previewErr, result.IdentityErr
	}
	if result.GCodeHash == "" || result.PlateName == "" {
		return previewErr, errors.New("artifact identity is incomplete")
	}
	if err := sess.SaveIdentity(result.GCodeHash, result.PlateName, result.Engine, result.SlicerVersion); err != nil {
		return previewErr, fmt.Errorf("save artifact identity: %w", err)
	}
	return previewErr, nil
}

// releaseArtifactJob removes terminal coordination only when this exact
// session still owns the task-id slot. A later printer job may reuse an id,
// and an old finalizer must never erase that new job's retry state.
func (s *Service) releaseArtifactJob(sess *session.Session) {
	s.artifactMu.Lock()
	defer s.artifactMu.Unlock()

	job := s.artifactJobs[sess.TaskID]
	if job != nil && job.session == sess && !job.fetching {
		delete(s.artifactJobs, sess.TaskID)
	}
}

// awaitArtifacts prevents finalisation from deleting a session while its fetch
// still writes into it. It returns false when shutdown closes admission or a
// newer session owns this task id, leaving the old session staged for a later
// reconciliation rather than touching the newer job's coordination.
func (s *Service) awaitArtifacts(sess *session.Session) bool {
	s.artifactMu.Lock()
	if s.artifactOff {
		s.artifactMu.Unlock()
		return false
	}
	job := s.artifactJobs[sess.TaskID]
	if job != nil && job.session != sess {
		s.artifactMu.Unlock()
		return false
	}
	artifactDone := s.artifactDone
	var done <-chan struct{}
	if job != nil && job.fetching {
		done = job.done
	}
	s.artifactMu.Unlock()
	if done == nil {
		return s.reserveArtifactFinalization(sess, job)
	}
	if hook := s.artifactAwaitHook; hook != nil {
		hook(sess)
	}
	select {
	case <-done:
		return s.reserveArtifactFinalization(sess, job)
	case <-artifactDone:
		return false
	}
}

// reserveArtifactFinalization revalidates ownership after a fetch wakeup and
// marks the entry busy through destructive terminal work. A new session may
// replace an entry while its old owner waits, but never once finalization has
// claimed this lease.
func (s *Service) reserveArtifactFinalization(sess *session.Session, wanted *artifactJob) bool {
	s.artifactMu.Lock()
	defer s.artifactMu.Unlock()

	if s.artifactOff {
		return false
	}
	current := s.artifactJobs[sess.TaskID]
	if current != wanted || (current != nil && current.session != sess) {
		return false
	}
	if current != nil {
		current.finalizing = true
	}
	return true
}

func (s *Service) record(sess *session.Session) {
	sess.Nozzle.Add(s.state.Nozzle())
	sess.Bed.Add(s.state.Bed())
	if sess.Filament == "" {
		sess.Filament = s.state.Filament()
	}
	if sess.TotalLayers == 0 {
		sess.TotalLayers = s.state.TotalLayers()
	}
}

func (s *Service) capture(sess *session.Session, layer int) {
	if s.capturing.Load() {
		// A grab takes ~2s and fast layers can outrun it. Skipping is right:
		// blocking would stall the MQTT callback, and queueing would capture a
		// layer that has already been printed over.
		s.log.Debug("skipping layer; capture in flight", "layer", layer)
		return
	}
	if free, err := freeBytes(s.store.Root()); err == nil && free < s.cfg.MinFree {
		s.log.Warn("below the free-space floor; not capturing", "free_mb", free>>mibShift)
		return
	}
	s.capturing.Store(true)
	go func() {
		defer s.capturing.Store(false)

		// Wait before shooting: the instant layer_num increments the toolhead
		// is mid-Z-hop and usually dead centre, so a frame taken right then is
		// the worst one available. Held in the capture goroutine, never in the
		// MQTT callback.
		if s.cfg.CaptureDelay > 0 {
			select {
			case <-time.After(s.cfg.CaptureDelay):
			case <-s.shutdownCtx.Done():
				return
			}
		}

		dest := sess.FramePath()
		started := s.clock.Now()
		if err := s.cam.Grab(s.shutdownCtx, dest); err != nil {
			s.log.Warn("frame grab failed", "layer", layer, "err", err)
			s.m.CaptureFailures.Inc()
			return
		}
		s.mu.Lock()
		sess.Frames++
		sess.Layers = append(sess.Layers, layer)
		_ = sess.Save()
		frames := sess.Frames
		s.mu.Unlock()
		s.m.FramesCaptured.Inc()
		s.m.SessionFrames.Set(float64(frames))
		s.log.Info("frame captured", "n", frames, "layer", layer,
			"took", s.clock.Now().Sub(started).Round(time.Millisecond))
	}()
}

func (s *Service) startFinalize(sess *session.Session, endState string) {
	s.startFinalizeOutcome(sess, finalizationOutcome{mediaState: endState}, true)
}

func (s *Service) startFinalizeOutcome(sess *session.Session, outcome finalizationOutcome, skipDelay bool) {
	s.finalizing.Add(1)
	go func() {
		defer s.finalizing.Done()
		if hook := s.finalizeStartHook; hook != nil {
			hook()
		}
		s.finalizeOutcome(sess, outcome, skipDelay)
	}()
}

func (s *Service) finalize(sess *session.Session, endState string, skipDelay bool) {
	s.finalizeOutcome(sess, finalizationOutcome{mediaState: endState}, skipDelay)
}

func (s *Service) finalizeOutcome(sess *session.Session, outcome finalizationOutcome, skipDelay bool) {
	if outcome.report != nil {
		s.awaitReportIdentity(sess)
		s.enqueueLifecycleReport(sess, outcome.report)
	}
	if !s.awaitArtifacts(sess) {
		s.log.Info("finalization stopped before artifact completion", "task_id", sess.TaskID)
		return
	}
	defer s.releaseArtifactJob(sess)

	// A grab may still be writing frame N+1. Encoding while it lands would
	// either miss it or read a half-written JPEG, so drain only after durable
	// lifecycle evidence has been admitted to the outbox.
	s.awaitCapture(captureDrainLimit)

	elapsed := s.clock.Now().Sub(sess.StartedAt)
	s.log.Info("job ended", "state", outcome.mediaState, "frames", sess.Frames,
		"elapsed", elapsed.Round(time.Second))

	ctx := context.WithoutCancel(s.shutdownCtx)

	cover := s.coverFrame(ctx, sess, skipDelay)

	if sess.Frames < s.cfg.MinFrames {
		s.log.Info("too few frames; discarding",
			"frames", sess.Frames, "min", s.cfg.MinFrames)
		s.m.Uploads.WithLabelValues("skipped").Inc()
		s.store.Discard(sess)
		return
	}

	filename := s.filename(sess)
	video := filepath.Join(sess.Dir(), filename)
	if err := s.encode(ctx, sess, video, cover); err != nil {
		s.log.Error("encode failed", "err", err)
		s.m.Uploads.WithLabelValues("failed").Inc()
		_ = s.store.Park(sess, "encode-failed")
		return
	}

	caption := s.caption(sess, outcome.mediaState, elapsed)
	_ = os.WriteFile(filepath.Join(sess.Dir(), "caption.txt"), []byte(caption), captionPerm)

	if s.cfg.APIURL == "" {
		s.deliverLocally(sess, video, cover, caption, filename)
		return
	}

	w, h := s.tools.Dimensions(ctx, video)
	req := uploader.Request{
		VideoPath: video, CoverPath: cover, Filename: filename, Caption: caption,
		Duration: s.duration(sess), Width: w, Height: h,
	}

	for attempt := 1; attempt <= uploadAttempts; attempt++ {
		ids, err := s.up.Post(ctx, req)
		if err == nil {
			s.log.Info("posted", "file", filename, "ids", ids)
			s.m.Uploads.WithLabelValues("ok").Inc()
			s.m.LastUpload.SetToCurrentTime()
			// The 200 IS the delete token: the endpoint is synchronous and only
			// answers once Telegram holds the bytes.
			s.store.Discard(sess)
			return
		}
		s.log.Error("upload failed", "attempt", attempt, "err", err)
		var apiErr *uploader.Error
		if errors.As(err, &apiErr) && !apiErr.Retryable {
			break
		}
		select {
		case <-time.After(time.Duration(5<<attempt) * time.Second):
		case <-s.shutdownCtx.Done():
			// Park rather than keep retrying through a shutdown; the next boot
			// picks it up from failed/.
		}
	}
	s.m.Uploads.WithLabelValues("failed").Inc()
	_ = s.store.Park(sess, "upload-failed")
}

// awaitReportIdentity lets a terminal observation use an identity fetch that
// is already under way, but never lets post-shutdown media admission erase
// evidence this process has already earned. Once shutdown closes artifact
// admission, the durable identity available at that instant is reported, or
// the one terminal finalizer records an honest incomplete-identity skip.
func (s *Service) awaitReportIdentity(sess *session.Session) {
	s.artifactMu.Lock()
	job := s.artifactJobs[sess.TaskID]
	if s.artifactOff || job == nil || job.session != sess || !job.fetching {
		s.artifactMu.Unlock()
		return
	}
	done := job.done
	artifactDone := s.artifactDone
	s.artifactMu.Unlock()
	select {
	case <-done:
	case <-artifactDone:
	}
}

// enqueueLifecycleReport records only a lifecycle observation earned by this
// process. A missing archive identity affects the bridge report alone: the
// already-captured media still gets its normal finalization path.
func (s *Service) enqueueLifecycleReport(sess *session.Session, observation *terminalObservation) {
	if observation == nil || !observation.reportable || !s.cfg.LayerdeckEnabled() {
		return
	}
	if sess.GCodeHash == nil || *sess.GCodeHash == "" || sess.PlateName == nil || *sess.PlateName == "" {
		s.log.Warn("Layerdeck lifecycle report skipped; identity is incomplete", "task_id", sess.TaskID)
		return
	}

	report := layerdeck.Report{
		GCodeHash: *sess.GCodeHash, PlateName: *sess.PlateName, PrinterID: s.cfg.LayerdeckPrinterID,
		EndedAt: &observation.endedAt,
	}
	if sess.Engine != nil {
		report.Engine = *sess.Engine
	}
	if sess.SlicerVersion != nil {
		report.SlicerVersion = *sess.SlicerVersion
	}
	if sess.StartObserved {
		startedAt := sess.StartedAt.UTC()
		report.StartedAt = &startedAt
	}
	switch observation.state {
	case telemetry.StateFinish:
		report.State = layerdeck.StateCompleted
		report.Result = "success"
	case telemetry.StateFailed:
		report.State = layerdeck.StateFailed
		report.FailureLayer = observation.failureLayer
	case telemetry.StateIdle:
		report.State = layerdeck.StateCancelled
	}
	if err := s.reports.Enqueue(report); err != nil {
		s.log.Error("cannot enqueue Layerdeck lifecycle report", "task_id", sess.TaskID, "err", err)
	}
}

// deliverLocally keeps the recording instead of posting it, which is what
// `record` is for: checking a crop or a caption should not need a chat on the
// other end, or put a test print in one.
func (s *Service) deliverLocally(sess *session.Session, video, cover, caption, filename string) {
	out := s.cfg.OutputDir
	if err := os.MkdirAll(out, outputDirPerm); err != nil {
		s.log.Error("cannot write to the output directory; leaving the job staged",
			"dir", out, "err", err)
		_ = s.store.Park(sess, "output-unwritable")
		return
	}

	dest := filepath.Join(out, filename)
	if err := move(video, dest); err != nil {
		s.log.Error("cannot save the video; leaving the job staged", "err", err)
		_ = s.store.Park(sess, "output-unwritable")
		return
	}
	base := strings.TrimSuffix(dest, filepath.Ext(dest))
	if cover != "" {
		if err := move(cover, base+"-cover.jpg"); err != nil {
			s.log.Warn("cover not saved", "err", err)
		}
	}
	// The caption alongside the video rather than inside it: it is what the
	// posted message would have said, and reading it is how you check it.
	if err := os.WriteFile(base+".txt", []byte(caption), captionPerm); err != nil {
		s.log.Warn("caption not saved", "err", err)
	}

	s.log.Info("recorded", "file", dest, "frames", sess.Frames)
	s.m.Uploads.WithLabelValues("local").Inc()
	s.store.Discard(sess)

	if s.cfg.Once && s.stop != nil {
		s.log.Info("one print recorded; stopping")
		s.stop()
	}
}

// coverFrame produces the poster image: a fresh grab once the bed has dropped
// and the head parked, falling back to the last captured frame, cropped to
// match the footage it introduces. Returns "" when there is nothing usable.
func (s *Service) coverFrame(ctx context.Context, sess *session.Session, skipDelay bool) string {
	lastFrame := filepath.Join(sess.Dir(), fmt.Sprintf("frame-%05d.jpg", sess.Frames))
	cover := filepath.Join(sess.Dir(), "cover.jpg")

	if skipDelay {
		// Recovered from disk: the print ended long ago, so there is nothing
		// to wait for and the camera now shows an empty or reloaded bed.
		cover = lastFrame
	} else {
		select {
		case <-time.After(s.cfg.FinalDelay):
		case <-s.shutdownCtx.Done():
		}
		if err := s.cam.Grab(ctx, cover); err != nil {
			s.log.Warn("final grab failed; using the last frame", "err", err)
			cover = lastFrame
		}
	}

	if _, err := os.Stat(cover); err != nil {
		return ""
	}
	if s.cfg.Crop == "" {
		return cover
	}

	cropped := filepath.Join(sess.Dir(), "cover-cropped.jpg")
	if err := s.tools.Crop(ctx, cover, cropped, s.cfg.Crop); err != nil {
		// A mismatched cover is cosmetic; a missing video is not.
		s.log.Warn("cover crop failed; using the uncropped frame", "err", err)
		return cover
	}
	return cropped
}

// awaitCapture blocks until no grab is in flight, or the deadline passes.
// A stuck ffmpeg must not hold up the post forever.
func (s *Service) awaitCapture(limit time.Duration) {
	deadline := s.clock.Now().Add(limit)
	for s.capturing.Load() && s.clock.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
}

// encode renders the video, and if that fails with a caption, renders it
// again without one.
//
// The overlay is decoration; the footage is a print that took hours and
// cannot be repeated. Parking a finished job over a drawtext argument would
// be the wrong way round.
func (s *Service) encode(ctx context.Context, sess *session.Session, video, cover string) error {
	opts := camera.EncodeOptions{
		FPS:  s.cfg.FPS,
		Crop: s.cfg.Crop,
		// What it was meant to be, then what it became. The preview is the
		// slicer's render, fetched from the printer while the job ran; when
		// there is none the video simply opens on the first layer.
		Intro:    camera.Still{Path: sess.PreviewPath(), Hold: s.cfg.Intro},
		Outro:    camera.Still{Path: cover, Hold: s.cfg.Tail},
		TailHold: s.cfg.Tail,
		Overlay:  s.overlay(sess),
	}
	err := s.tools.Encode(ctx, sess.Dir(), video, opts)
	if err == nil || opts.Overlay == nil {
		return err
	}
	s.log.Error("encode failed; retrying without the caption", "err", err)
	opts.Overlay = nil
	return s.tools.Encode(ctx, sess.Dir(), video, opts)
}

// overlay builds the caption burned into the footage: a fixed title line and,
// under it, the layer the frame on screen was actually captured on.
func (s *Service) overlay(sess *session.Session) *camera.Overlay {
	if !s.cfg.Overlay {
		return nil
	}
	if s.font == "" {
		return nil
	}
	o := &camera.Overlay{FontFile: s.font, Title: s.cfg.PrinterName}
	if sess.JobName != "" {
		o.Title += " · " + sess.JobName
	}
	// A state file written before the layer list existed cannot say which
	// layer any given frame belongs to, and a counter that is merely plausible
	// is worse than no counter: the video contradicts it on the way past.
	if len(sess.Layers) != sess.Frames {
		return o
	}
	o.Lines = make([]string, sess.Frames)
	for i, layer := range sess.Layers {
		if sess.TotalLayers > 0 {
			o.Lines[i] = fmt.Sprintf("Layer %d/%d", layer, sess.TotalLayers)
			continue
		}
		o.Lines[i] = fmt.Sprintf("Layer %d", layer)
	}
	return o
}

// duration is what the destination is told the video runs for: the footage
// plus whatever is held at either end, so a player's scrubber matches the
// file it is scrubbing.
func (s *Service) duration(sess *session.Session) int {
	total := time.Duration(sess.Frames) * time.Second / time.Duration(s.cfg.FPS)
	// The tail is held either way: on the finished shot when there is one, on
	// the last captured frame when there is not.
	total += s.cfg.Tail
	if sess.PreviewPath() != "" {
		total += s.cfg.Intro
	}
	return max(1, int(total.Seconds()))
}

func (s *Service) filename(sess *session.Session) string {
	stamp := sess.StartedAt.Format("2006-01-02T15-04")
	return fmt.Sprintf("%s_%s_%s.mp4",
		clean(s.cfg.PrinterName, printerNameLimit), clean(sess.JobName, jobNameLimit), stamp)
}

func (s *Service) caption(sess *session.Session, endState string, elapsed time.Duration) string {
	icon := "❔"
	switch endState {
	case telemetry.StateFinish:
		icon = "✅"
	case telemetry.StateFailed:
		icon = "❌"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s <b>%s</b>\n", icon, html.EscapeString(sess.JobName))
	fmt.Fprint(&b, html.EscapeString(s.cfg.PrinterName))
	if endState == unknownOutcome {
		b.WriteString(" · Outcome unknown")
	} else {
		fmt.Fprintf(&b, " · %s", humanDuration(elapsed))
	}
	if sess.Partial {
		// Never present a partial capture's elapsed time as the print duration:
		// the video would visibly contradict it.
		b.WriteString(" (capture started mid-print)")
	}
	if sess.TotalLayers > 0 {
		fmt.Fprintf(&b, " · %d/%d layers", sess.LastLayer, sess.TotalLayers)
	}
	if sess.Filament != "" {
		fmt.Fprintf(&b, "\nFilament: %s", html.EscapeString(sess.Filament))
	}
	if sess.Nozzle.Count > 0 {
		fmt.Fprintf(&b, "\nNozzle %.0f°C avg / %.0f peak · Bed %.0f°C",
			sess.Nozzle.Avg(), sess.Nozzle.Peak, sess.Bed.Avg())
	}
	if sess.Pauses > 0 {
		fmt.Fprintf(&b, "\n%d pause(s)", sess.Pauses)
	}
	// No filament weight: the printer reports only coarse AMS remaining
	// percentages, and the slicer's gram estimate lives in the 3MF, which this
	// pipeline never reads.
	return b.String()
}
