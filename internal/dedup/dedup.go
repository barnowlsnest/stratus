package dedup

import (
	"cmp"
	"slices"
	"sync"
	"time"
)

type (
	// Deduplicator remembers each key for ttl after it was first tried.
	Deduplicator struct {
		// start is when the Deduplicator was made. Expiry times are kept as the
		// time since start, 8 bytes instead of a 24-byte time.Time, and still
		// use the monotonic clock.
		start time.Time
		ttl   time.Duration
		keys  map[uint64]struct{}
		// added lists the remembered keys in the order they were added. Every key
		// is kept for the same ttl, so this is also the order they expire in and
		// the expired keys are always at the front.
		added []addedKey
		mux   sync.Mutex
	}

	// Restored is a key and the time its record was written, for RestoreAll.
	Restored struct {
		WrittenAt time.Time
		Key       uint64
	}

	addedKey struct {
		// expiresAt is the time since start when the key expires.
		expiresAt time.Duration
		key       uint64
	}
)

func New(ttl time.Duration) *Deduplicator {
	return &Deduplicator{
		start: time.Now(),
		ttl:   ttl,
		keys:  make(map[uint64]struct{}),
	}
}

func (d *Deduplicator) Try(key uint64) error {
	d.mux.Lock()
	defer d.mux.Unlock()

	// Read under the lock so added stays ordered by expiry.
	now := time.Since(d.start)
	d.expire(now)

	if _, exists := d.keys[key]; exists {
		return ErrDuplicate
	}

	d.keys[key] = struct{}{}
	d.added = append(d.added, addedKey{expiresAt: now + d.ttl, key: key})

	return nil
}

// TryAll is Try for a batch under one lock. It sets keep[i] for every key it
// remembers and clears it for a key already remembered, including one seen
// earlier in keys. keep must be as long as keys. With a ttl of zero or less
// dedup is off: every key is kept and none is remembered, as Try expires each
// key by the next call.
func (d *Deduplicator) TryAll(keys []uint64, keep []bool) {
	if d.ttl <= 0 {
		for i := range keep {
			keep[i] = true
		}

		return
	}

	d.mux.Lock()
	defer d.mux.Unlock()

	now := time.Since(d.start)
	d.expire(now)

	for i, key := range keys {
		if _, exists := d.keys[key]; exists {
			keep[i] = false

			continue
		}

		d.keys[key] = struct{}{}
		d.added = append(d.added, addedKey{expiresAt: now + d.ttl, key: key})
		keep[i] = true
	}
}

// TTL is how long a key is remembered; zero or less means dedup is off.
func (d *Deduplicator) TTL() time.Duration {
	return d.ttl
}

// RestoreAll remembers each key as if it was first tried at its WrittenAt, for
// what is left of its ttl, to rebuild the keys of records written before a
// restart. A key whose ttl has passed is skipped, and a WrittenAt later than
// now counts as now, so a clock that moved back keeps the key for the full
// ttl. A key listed more than once, or remembered already, keeps its latest
// expiry. With dedup off it does nothing.
//
// It takes every key at once so that repeated keys, which a WAL written with
// dedup off or a shorter window holds, cost one map lookup each and the list
// is sorted once: restoring them one by one searched and shifted the list per
// repeat, quadratic in the number of keys.
func (d *Deduplicator) RestoreAll(entries []Restored) {
	if d.ttl <= 0 || len(entries) == 0 {
		return
	}

	d.mux.Lock()
	defer d.mux.Unlock()

	now := time.Since(d.start)
	d.expire(now)

	fresh, pos := d.latestExpiries(entries, now)
	if len(fresh) == 0 {
		return
	}

	// A key remembered already keeps the later of its two expiries: drop its
	// old entry or skip the restored one.
	skip := make([]bool, len(fresh))
	kept := 0
	for _, entry := range d.added {
		if i, ok := pos[entry.key]; ok {
			if entry.expiresAt < fresh[i].expiresAt {
				continue
			}

			skip[i] = true
		}

		d.added[kept] = entry
		kept++
	}
	d.added = d.added[:kept]

	for i, entry := range fresh {
		if skip[i] {
			continue
		}

		d.keys[entry.key] = struct{}{}
		d.added = append(d.added, entry)
	}

	// Stable, so keys with one expiry keep the order they were listed in.
	slices.SortStableFunc(d.added, func(a, b addedKey) int { return cmp.Compare(a.expiresAt, b.expiresAt) })
}

// latestExpiries turns entries into one entry per key with its latest expiry,
// in the order keys were first listed, leaving out keys whose ttl has passed.
// pos maps each key to its index in fresh. Callers must hold d.mux.
func (d *Deduplicator) latestExpiries(entries []Restored, now time.Duration) (fresh []addedKey, pos map[uint64]int) {
	fresh = make([]addedKey, 0, len(entries))
	pos = make(map[uint64]int, len(entries))

	for _, entry := range entries {
		// WrittenAt carries no monotonic reading, so Sub compares wall-clock
		// times against the fixed start: equal write times give equal expiries.
		expiresAt := min(entry.WrittenAt.Sub(d.start), now) + d.ttl
		if expiresAt <= now {
			continue
		}

		if i, ok := pos[entry.Key]; ok {
			fresh[i].expiresAt = max(fresh[i].expiresAt, expiresAt)

			continue
		}

		pos[entry.Key] = len(fresh)
		fresh = append(fresh, addedKey{expiresAt: expiresAt, key: entry.Key})
	}

	return fresh, pos
}

// Forget removes keys so they are accepted again, for a write that failed after
// its keys were remembered. Their entries leave added too, so the old expiry
// never removes the same key once it has been remembered again. It searches
// added from its end, where the keys of a failed write are, and only runs on
// the failure path.
func (d *Deduplicator) Forget(keys []uint64) {
	if len(keys) == 0 {
		return
	}

	d.mux.Lock()
	defer d.mux.Unlock()

	forget := make(map[uint64]struct{}, len(keys))
	for _, key := range keys {
		if _, exists := d.keys[key]; !exists {
			continue
		}

		delete(d.keys, key)
		forget[key] = struct{}{}
	}

	// Find the earliest entry to drop, then compact the suffix after it in one
	// pass: removing entries one by one would copy the suffix once per key.
	first := len(d.added)
	for remaining := len(forget); first > 0 && remaining > 0; {
		first--
		if _, ok := forget[d.added[first].key]; ok {
			remaining--
		}
	}

	kept := first
	for _, entry := range d.added[first:] {
		if _, ok := forget[entry.key]; ok {
			continue
		}

		d.added[kept] = entry
		kept++
	}

	d.added = d.added[:kept]
}

// expire forgets every key whose ttl has passed. Expiring here instead of with
// a time.AfterFunc per key saves a runtime timer, a closure and a second lock
// per written record. With expiry kept as time since start, Try went from
// 290 ns and 2 allocations to 112 ns and none, and a remembered key from 73 to
// 56 heap bytes, on an M1 Max. Keys are not forgotten while no Try runs, which
// only delays freeing their memory.
//
// Callers must hold d.mux.
func (d *Deduplicator) expire(now time.Duration) {
	expired := 0
	for expired < len(d.added) && now >= d.added[expired].expiresAt {
		delete(d.keys, d.added[expired].key)
		expired++
	}

	if expired == len(d.added) {
		// Reuse the backing array from its start instead of moving along it.
		d.added = d.added[:0]

		return
	}

	d.added = d.added[expired:]
}
