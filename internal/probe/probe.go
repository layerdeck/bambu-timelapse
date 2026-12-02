// Package probe answers the four questions every failure of this service
// starts with: is the printer there, does the access code work, is LAN Only
// Liveview on, and does a frame actually come back.
//
// It lives on its own because both the daemon's preflight and the debug dump
// ask them, and the answers are worth nothing if the two disagree.
package probe

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	bambuprobe "github.com/layerdeck/bambu-mqtt/probe"

	"github.com/openserbia/bambu-timelapse/internal/camera"
)

// framePerm keeps the probe still owner-only, like everything else the
// service writes.
const framePerm = 0o700

// Names are stable so a log line or a grep finds the same check in both
// callers. The first three are the shared module's.
const (
	CheckPrinter  = bambuprobe.CheckPrinter
	CheckAccess   = bambuprobe.CheckAccess
	CheckLiveview = bambuprobe.CheckLiveview
	CheckCamera   = "camera"
)

// Result is one answer, phrased so it reads the same logged or printed.
type Result struct {
	Name   string
	Detail string
	OK     bool
}

// Printer asks all four, in the order in which one answer makes the next
// worth asking: an unreachable printer cannot refuse an access code, and a
// refused access code says nothing about the camera.
//
// The network checks are github.com/layerdeck/bambu-mqtt/probe's; this adds
// the camera grab and names this service's settings in the failures.
//
// frame, when set, is where the test still is kept; otherwise it is taken to
// a temporary file and discarded. A nil cam skips the grab, since the caller
// has already reported the missing ffmpeg and does not need it twice.
func Printer(ctx context.Context, host, accessCode string, cam *camera.Camera, frame string) []Result {
	shared := bambuprobe.Printer(ctx, host, accessCode, bambuprobe.Options{})
	results := make([]Result, 0, len(shared)+1)
	for _, r := range shared {
		results = append(results, Result{Name: r.Name, Detail: r.Detail + hint(r), OK: r.OK})
	}
	if !shared[0].OK {
		return append(results, Result{Name: CheckCamera, Detail: bambuprobe.Skipped(CheckCamera, host).Detail})
	}
	if cam == nil {
		return results
	}
	return append(results, grab(ctx, cam, frame))
}

// hint names the setting of this service that a failed check points at. A
// skipped check has no error and gets none.
func hint(r bambuprobe.Result) string {
	if r.OK || r.Err == nil {
		return ""
	}
	switch r.Name {
	case CheckPrinter:
		return " (wrong PRINTER_HOST, or the printer is off)"
	case CheckAccess:
		if !errors.Is(r.Err, context.DeadlineExceeded) {
			return "; PRINTER_ACCESS_CODE is the setting"
		}
	}
	return ""
}

// grab is the only check that proves the thing the service actually does. An
// open 322 that hands back no frame is a real state: another viewer holds the
// stream, or the access code is stale on the camera side alone.
func grab(ctx context.Context, cam *camera.Camera, frame string) Result {
	dest := frame
	if dest == "" {
		dir, err := os.MkdirTemp("", "bambu-probe")
		if err != nil {
			return Result{Name: CheckCamera, Detail: fmt.Sprintf("no temp dir to grab into: %v", err)}
		}
		defer func() { _ = os.RemoveAll(dir) }()
		dest = filepath.Join(dir, "probe.jpg")
	} else if err := os.MkdirAll(filepath.Dir(dest), framePerm); err != nil {
		return Result{Name: CheckCamera, Detail: fmt.Sprintf("%s: %v", dest, err)}
	}

	if err := cam.Grab(ctx, dest); err != nil {
		return Result{Name: CheckCamera, Detail: fmt.Sprintf("no frame: %v", err)}
	}
	info, err := os.Stat(dest)
	if err != nil {
		return Result{Name: CheckCamera, Detail: fmt.Sprintf("grabbed but unreadable: %v", err)}
	}
	if frame == "" {
		return Result{Name: CheckCamera, Detail: fmt.Sprintf("live view returns frames (%d bytes)", info.Size()), OK: true}
	}
	return Result{Name: CheckCamera, Detail: fmt.Sprintf("%s (%d bytes)", filepath.Clean(dest), info.Size()), OK: true}
}
