// Package preview retrieves the slicer's plate render and identity evidence.
package preview

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/openserbia/bambu-timelapse/internal/ftps"
)

const previewLimit = 8 << 20

var searchDirs = []string{"/", "/cache/", "/sdcard/", "/model/"}

// ErrSelectedGCodeIdentity marks a 3MF whose exact selected plate G-code is
// missing or duplicated. Either case makes the archive unsuitable as durable
// print identity evidence.
var ErrSelectedGCodeIdentity = errors.New("selected G-code identity is not unique")

var (
	plateFromGcode = regexp.MustCompile(`(?:^|/)Metadata/plate_(\d+)\.gcode$`)
	unixListEntry  = regexp.MustCompile(`^([bcdlps-])[rwxStTs-]{9}\s+\d+\s+\S+\s+\S+\s+\d+\s+\S+\s+\d{1,2}\s+(?:\d{2}:\d{2}|\d{4})\s+(.+)$`)
	engineRE       = regexp.MustCompile(`(?i)(BambuStudio|OrcaSlicer|PrusaSlicer)\s+v?([\d.]+)`)
)

// Artifact is printer-observed evidence from the selected plate. Preview is
// optional, while the other fields are all-or-nothing identity evidence.
type Artifact struct {
	Preview       []byte
	GCodeHash     string
	PlateName     string
	Engine        string
	SlicerVersion string
}

// Fetch retrieves the named job's archive into a temporary file before ZIP
// parsing it. The 3MF never enters the process as an unbounded byte slice.
func Fetch(
	ctx context.Context,
	host, accessCode, jobName, gcodeFile, scratchDir string,
	archiveLimit, gcodeLimit int64,
	timeout time.Duration,
) (Artifact, error) {
	client, err := ftps.Dial(ctx, host, accessCode, timeout)
	if err != nil {
		return Artifact{}, err
	}
	defer func() { _ = client.Close() }()

	archive, err := findArchive(ctx, client, jobName, timeout)
	if err != nil {
		return Artifact{}, err
	}
	return fetchIdentityArchive(ctx, client, archive, gcodeFile, scratchDir, archiveLimit, gcodeLimit, timeout)
}

// FetchPreview preserves the old best-effort preview path. It is deliberately
// separate from Fetch: a malformed running filename may block Layerdeck
// identity, but it must not stop the video from using any available render.
func FetchPreview(
	ctx context.Context,
	host, accessCode, jobName, gcodeFile, scratchDir string,
	archiveLimit int64,
	timeout time.Duration,
) ([]byte, error) {
	client, err := ftps.Dial(ctx, host, accessCode, timeout)
	if err != nil {
		return nil, err
	}
	defer func() { _ = client.Close() }()
	archive, err := findPreviewArchive(ctx, client, jobName, timeout)
	if err != nil {
		return nil, err
	}
	tmp, err := fetchArchiveFile(ctx, client, archive, scratchDir, archiveLimit, timeout)
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.Remove(tmp) }()
	return extractPreview(tmp, gcodeFile)
}

func fetchIdentityArchive(
	ctx context.Context,
	client *ftps.Client,
	archive, gcodeFile, scratchDir string,
	archiveLimit, gcodeLimit int64,
	timeout time.Duration,
) (Artifact, error) {
	tmpName, err := fetchArchiveFile(ctx, client, archive, scratchDir, archiveLimit, timeout)
	if err != nil {
		return Artifact{}, err
	}
	defer func() { _ = os.Remove(tmpName) }()
	return extractArchive(tmpName, gcodeFile, gcodeLimit)
}

func fetchArchiveFile(
	ctx context.Context,
	client *ftps.Client,
	archive, scratchDir string,
	archiveLimit int64,
	timeout time.Duration,
) (string, error) {
	tmp, err := createArchiveFile(scratchDir)
	if err != nil {
		return "", fmt.Errorf("create archive file: %w", err)
	}
	tmpName := tmp.Name()
	if err := client.RetrieveTo(ctx, archive, tmp, archiveLimit, timeout); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("fetch %s: %w", archive, err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("close archive file: %w", err)
	}
	return tmpName, nil
}

func createArchiveFile(scratchDir string) (*os.File, error) {
	return os.CreateTemp(scratchDir, "bambu-timelapse-*.3mf")
}

// findArchive accepts exactly one 3MF with the snapshotted job name. A title
// is evidence only when it picks one file, never a reason to choose the first.
func findArchive(ctx context.Context, client *ftps.Client, jobName string, timeout time.Duration) (string, error) {
	want := archiveJobStem(jobName)
	if want == "" {
		return "", errors.New("3mf job name is empty")
	}
	var found []string
	for _, dir := range searchDirs {
		lines, err := client.List(ctx, dir, timeout)
		if err != nil {
			return "", err
		}
		found = append(found, exactArchiveCandidates(jobName, dir, lines)...)
	}
	return selectArchive(jobName, found)
}

func exactArchiveCandidates(jobName, dir string, lines []string) []string {
	want := archiveJobStem(jobName)
	if want == "" {
		return nil
	}
	var found []string
	for _, line := range lines {
		name := listedFile(line)
		if !strings.EqualFold(path.Ext(name), ".3mf") {
			continue
		}
		stem := strings.TrimSuffix(path.Base(name), path.Ext(name))
		if strings.EqualFold(stem, want) {
			found = append(found, path.Join(dir, name))
		}
	}
	return found
}

func archiveJobStem(jobName string) string {
	name := path.Base(jobName)
	if name == "." {
		return ""
	}
	if ext := path.Ext(name); strings.EqualFold(ext, ".3mf") {
		return strings.TrimSuffix(name, ext)
	}
	return name
}

func selectArchive(jobName string, found []string) (string, error) {
	if len(found) != 1 {
		return "", fmt.Errorf("expected one 3mf for job %q, found %d", jobName, len(found))
	}
	return found[0], nil
}

func findPreviewArchive(ctx context.Context, client *ftps.Client, jobName string, timeout time.Duration) (string, error) {
	var found []string
	for _, dir := range searchDirs {
		lines, err := client.List(ctx, dir, timeout)
		if err != nil {
			return "", err
		}
		for _, line := range lines {
			name := listedFile(line)
			if strings.EqualFold(path.Ext(name), ".3mf") {
				found = append(found, path.Join(dir, name))
			}
		}
	}
	if len(found) == 0 {
		return "", errors.New("no 3mf on the printer")
	}
	for _, candidate := range found {
		if jobName != "" && strings.Contains(strings.ToLower(candidate), strings.ToLower(jobName)) {
			return candidate, nil
		}
	}
	return found[0], nil
}

func listedFile(line string) string {
	match := unixListEntry.FindStringSubmatch(line)
	if match == nil {
		return ""
	}
	name := match[2]
	if name == "." || name == ".." || strings.Contains(name, "/") || strings.ContainsRune(name, 0) {
		return ""
	}
	return name
}

// plateNumber returns zero when gcode_file does not identify a real plate.
func plateNumber(gcodeFile string) int {
	match := plateFromGcode.FindStringSubmatch(gcodeFile)
	if match == nil {
		return 0
	}
	n, err := strconv.Atoi(match[1])
	if err != nil || n < 1 {
		return 0
	}
	return n
}

// extractArchive hashes the exact selected G-code. A missing preview does not
// invalidate that identity because the render is decoration, not evidence.
func extractArchive(archivePath, gcodeFile string, gcodeLimit int64) (Artifact, error) {
	plate := plateNumber(gcodeFile)
	if plate == 0 {
		return Artifact{}, fmt.Errorf("invalid gcode_file %q", gcodeFile)
	}
	r, err := zip.OpenReader(archivePath)
	if err != nil {
		return Artifact{}, fmt.Errorf("3mf: %w", err)
	}
	defer func() { _ = r.Close() }()

	gcodeName := fmt.Sprintf("Metadata/plate_%d.gcode", plate)
	gcode, err := exactIdentityEntry(r.File, gcodeName)
	if err != nil {
		return Artifact{}, err
	}
	raw, err := gcode.Open()
	if err != nil {
		return Artifact{}, fmt.Errorf("3mf %s: %w", gcodeName, err)
	}
	hash, engine, version, hashErr := hashGCode(raw, gcodeLimit)
	closeErr := raw.Close()
	if hashErr != nil {
		return Artifact{}, fmt.Errorf("3mf %s: %w", gcodeName, hashErr)
	}
	if closeErr != nil {
		return Artifact{}, fmt.Errorf("3mf %s: %w", gcodeName, closeErr)
	}

	result := Artifact{
		GCodeHash:     hash,
		PlateName:     fmt.Sprintf("Plate %d", plate),
		Engine:        engine,
		SlicerVersion: version,
	}
	if image := findEntry(r.File, fmt.Sprintf("Metadata/plate_%d.png", plate)); image != nil {
		result.Preview, _ = readEntry(image)
	}
	return result, nil
}

func exactIdentityEntry(entries []*zip.File, wanted string) (*zip.File, error) {
	var match *zip.File
	matches := 0
	for _, entry := range entries {
		if entry.Name == wanted {
			match = entry
			matches++
		}
	}
	if matches != 1 {
		return nil, fmt.Errorf("%w: expected exactly one %q entry, found %d", ErrSelectedGCodeIdentity, wanted, matches)
	}
	return match, nil
}

func extractPreview(archivePath, gcodeFile string) ([]byte, error) {
	r, err := zip.OpenReader(archivePath)
	if err != nil {
		return nil, fmt.Errorf("3mf: %w", err)
	}
	defer func() { _ = r.Close() }()
	plate := plateNumber(gcodeFile)
	if plate == 0 {
		plate = 1
	}
	if entry := findEntry(r.File, pickPreviewPlate(r.File, plate)); entry != nil {
		return readEntry(entry)
	}
	return nil, errors.New("3mf carries no plate render")
}

func findEntry(entries []*zip.File, wanted string) *zip.File {
	for _, entry := range entries {
		if entry.Name == wanted {
			return entry
		}
	}
	return nil
}

// hashGCode matches Material's Python oracle. It reads raw lines rather than
// tokenizing them, preserving CRLF and the missing final newline in the hash.
func hashGCode(r io.Reader, limit int64) (hashValue, engine, version string, err error) {
	if limit < 1 {
		return "", "", "", errors.New("gcode limit must be positive")
	}
	reader := bufio.NewReader(io.LimitReader(r, limit+1))
	hash := sha256.New()
	var read int64
	for {
		line, err := reader.ReadString('\n')
		if line != "" {
			read += int64(len(line))
			if read > limit {
				return "", "", "", fmt.Errorf("gcode exceeds %d bytes", limit)
			}
			if engine == "" {
				engine, version = engineFromLine(line)
			}
			if !commentLine([]byte(line)) {
				if _, writeErr := hash.Write([]byte(line)); writeErr != nil {
					return "", "", "", fmt.Errorf("hash gcode: %w", writeErr)
				}
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", "", "", fmt.Errorf("read gcode: %w", err)
		}
	}
	return hex.EncodeToString(hash.Sum(nil)), engine, version, nil
}

func commentLine(line []byte) bool {
	// Python's bytes.lstrip() removes this ASCII byte set. Do not use Unicode
	// whitespace here: a non-ASCII leading byte remains part of the toolpath.
	return bytes.HasPrefix(bytes.TrimLeft(line, " \t\r\n\v\f"), []byte(";"))
}

func engineFromLine(line string) (engine, version string) {
	match := engineRE.FindStringSubmatch(line)
	if match == nil {
		return "", ""
	}
	engine = strings.ToLower(match[1])
	switch engine {
	case "bambustudio":
		engine = "bambu_studio"
	case "orcaslicer":
		engine = "orca_slicer"
	case "prusaslicer":
		engine = "prusa_slicer"
	}
	return engine, match[2]
}

func plateImage(archive []byte, plate int) ([]byte, error) {
	r, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		return nil, fmt.Errorf("3mf: %w", err)
	}
	entry := findEntry(r.File, fmt.Sprintf("Metadata/plate_%d.png", plate))
	if entry == nil {
		return nil, errors.New("3mf carries no plate render")
	}
	return readEntry(entry)
}

func readEntry(entry *zip.File) ([]byte, error) {
	r, err := entry.Open()
	if err != nil {
		return nil, fmt.Errorf("3mf %s: %w", entry.Name, err)
	}
	body, err := io.ReadAll(io.LimitReader(r, previewLimit+1))
	closeErr := r.Close()
	if err != nil {
		return nil, fmt.Errorf("3mf %s: %w", entry.Name, err)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("3mf %s: %w", entry.Name, closeErr)
	}
	if len(body) > previewLimit {
		return nil, fmt.Errorf("3mf %s exceeds preview limit", entry.Name)
	}
	return body, nil
}

func pickPlate(names []string, plate int) string {
	wanted := fmt.Sprintf("Metadata/plate_%d.png", plate)
	for _, name := range names {
		if name == wanted {
			return name
		}
	}
	return ""
}

func pickPreviewPlate(entries []*zip.File, plate int) string {
	exact := fmt.Sprintf("Metadata/plate_%d.png", plate)
	for _, entry := range entries {
		if entry.Name == exact {
			return exact
		}
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name, "Metadata/plate_") &&
			strings.HasSuffix(entry.Name, ".png") && !strings.Contains(entry.Name, "_small") {
			return entry.Name
		}
	}
	return ""
}
