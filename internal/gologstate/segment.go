package gologstate

import (
	"strconv"
	"strings"
)

// SegmentRange accepts the same fixed-width, positive sequence numbers as
// Rust recovery. Both the writer's statistics and replication read these names.
func SegmentRange(name string) (uint64, uint64, bool) {
	body, prefix := strings.CutPrefix(name, "log-")
	span, suffix := strings.CutSuffix(body, ".seg")
	start, end, _ := strings.Cut(span, "-")
	if !prefix || !suffix || len(start) != 20 || len(end) != 20 {
		return 0, 0, false
	}
	first, firstErr := strconv.ParseUint(start, 10, 64)
	last, lastErr := strconv.ParseUint(end, 10, 64)
	if firstErr != nil || lastErr != nil || first == 0 || first > last {
		return 0, 0, false
	}
	return first, last, true
}
