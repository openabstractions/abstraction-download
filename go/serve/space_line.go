package serve

import (
	download "github.com/openabstractions/abstraction-download/go"
	"strings"

	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"

	"fmt"
	"regexp"
	"strconv"
)

var diskFloorSizes = regexp.MustCompile(`needs ([0-9.]+) (B|KiB|MiB|GiB|TiB) and the disk (?:([A-Za-z]:) )?has ([0-9.]+) (B|KiB|MiB|GiB|TiB) free; OpenAbstractions keeps ([0-9.]+) (B|KiB|MiB|GiB|TiB) free`)

var unitBytes = map[string]float64{"B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "TiB": 1 << 40}

// plainDiskSpace is the disk floor's refusal as one line for the person: the
// free space still missing. The sizes in full stay in the job log.
func plainDiskSpace(message string) string {
	m := diskFloorSizes.FindStringSubmatch(message)
	if m == nil {
		return "Needs more free space on this disk to finish."
	}
	size := func(n, unit string) float64 {
		v, _ := strconv.ParseFloat(n, 64)
		return v * unitBytes[unit]
	}
	disk := "this disk"
	if m[3] != "" {
		disk = strings.ToUpper(m[3])
	}
	short := size(m[1], m[2]) - size(m[4], m[5]) + size(m[6], m[7])
	if short <= 0 {
		return "Needs more free space on " + disk + " to finish."
	}
	for _, u := range []string{"TiB", "GiB", "MiB", "KiB"} {
		if short >= unitBytes[u] {
			return fmt.Sprintf("Needs %.1f %s more free space on %s to finish.", short/unitBytes[u], u, disk)
		}
	}
	return fmt.Sprintf("Needs %.0f B more free space on %s to finish.", short, disk)
}

// finishWaiting is disk:space for an unfinished unit the disk floor holds,
// and delivery for one whose bytes are all in. A unit still transferring has
// none.
func finishWaiting(u acceptanceprovider.KindUnit, unfinished bool) string {
	if !unfinished {
		return ""
	}
	if f := u.Unit.Failure; f != nil && strings.HasPrefix(f.Message, "not enough disk space: ") {
		return download.WaitDiskSpace
	}
	if p := u.Unit.Progress; p.Total <= 0 || p.Done < p.Total {
		return ""
	}
	return download.WaitDelivery
}
