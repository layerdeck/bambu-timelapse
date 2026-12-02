package telemetry

import (
	"testing"

	"github.com/layerdeck/bambu-mqtt/report"
)

func TestFilamentDeduplicates(t *testing.T) {
	s := report.NewState()
	s.Merge([]byte(`{"print":{"ams":{"ams":[{"tray":[
		{"tray_type":"PLA","tray_color":"0086D6FF"},
		{"tray_type":"PLA","tray_color":"0086D6FF"},
		{"tray_type":"PETG","tray_color":"161616FF"},
		{"tray_type":""}
	]}]}}}`))
	// Four slots of the same PLA should read as one entry, not four.
	if got, want := Filament(s), "PLA #0086D6, PETG #161616"; got != want {
		t.Fatalf("Filament() = %q, want %q", got, want)
	}
}
