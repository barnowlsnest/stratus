package groups

// idRange is the IDs From to To, both included.
type idRange struct {
	From uint64 `json:"from"`
	To   uint64 `json:"to"`
}

// addIDs returns ranges with ids added. Both are in rising order, and so is the
// result; its ranges neither overlap nor touch. It takes one pass, so a long
// list of scattered IDs costs no more than its length.
func addIDs(ranges []idRange, ids []uint64) []idRange {
	out := make([]idRange, 0, len(ranges)+1)
	add := func(r idRange) {
		if n := len(out); n > 0 && r.From <= out[n-1].To+1 {
			out[n-1].To = max(out[n-1].To, r.To)
			return
		}
		out = append(out, r)
	}

	next := 0
	for _, id := range ids {
		for next < len(ranges) && ranges[next].From <= id {
			add(ranges[next])
			next++
		}
		add(idRange{From: id, To: id})
	}
	for _, r := range ranges[next:] {
		add(r)
	}

	return out
}

// dropBelow returns ranges without the IDs below first, and how many IDs it
// dropped.
func dropBelow(ranges []idRange, first uint64) (rest []idRange, dropped uint64) {
	for i, r := range ranges {
		if r.To >= first {
			rest = append(rest, ranges[i:]...)
			if r.From < first {
				dropped += first - r.From
				rest[0].From = first
			}

			return rest, dropped
		}
		dropped += r.To - r.From + 1
	}

	return nil, dropped
}

func countIDs(ranges []idRange) uint64 {
	var count uint64
	for _, r := range ranges {
		count += r.To - r.From + 1
	}

	return count
}
