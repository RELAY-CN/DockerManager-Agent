package agent

import (
	"errors"
	"os"
	"sort"
)

var errTargetVolumeNotEmpty = errors.New("target volume is not empty; retained data requires reconciliation")

func sortArchiveEntries(entries []os.DirEntry) {
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
}
