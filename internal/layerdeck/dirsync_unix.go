//go:build darwin || linux

package layerdeck

import (
	"errors"
	"os"
)

func syncDirectory(path string) error {
	dir, err := os.Open(path) //nolint:gosec // Outbox supplies its private pending and parked directories.
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
