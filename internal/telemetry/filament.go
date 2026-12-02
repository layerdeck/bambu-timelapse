// Package telemetry holds what this service makes of the printer's reports
// beyond decoding them. Decoding and merging live in
// github.com/layerdeck/bambu-mqtt/report, shared with the Layerdeck CLI.
package telemetry

import (
	"strings"

	"github.com/layerdeck/bambu-mqtt/report"
)

const (
	// colourHexLen is how much of an AMS tray_color is the RGB triplet; the
	// remaining two characters are alpha.
	colourHexLen = 6
	// maxFilaments bounds the caption's filament list.
	maxFilaments = 4
)

// Filament summarises the loaded AMS trays as "PLA #0086D6, PETG #161616",
// deduplicated: four slots of the same material should read as one entry.
func Filament(state *report.State) string {
	var out []string
	seen := make(map[string]bool)
	for _, tray := range state.Trays() {
		if tray.Type == "" {
			continue
		}
		colour := tray.Colour
		if len(colour) > colourHexLen {
			colour = colour[:colourHexLen]
		}
		entry := tray.Type
		if colour != "" {
			entry += " #" + colour
		}
		if !seen[entry] {
			seen[entry] = true
			out = append(out, entry)
		}
	}
	if len(out) > maxFilaments {
		out = out[:maxFilaments]
	}
	return strings.Join(out, ", ")
}
