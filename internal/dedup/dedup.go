package dedup

import (
	"slices"
	"sort"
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

// Restore remembers key as if it was first tried at writtenAt, for what is left
// of its ttl, to rebuild the keys of records written before a restart. A key
// whose ttl has passed is skipped, and a writtenAt later than now counts as now,
// so a clock that moved back keeps the key for the full ttl. A key remembered
// already keeps the later of its two expiries. With dedup off it does nothing.
func (d *Deduplicator) Restore(key uint64, writtenAt time.Time) {
	if d.ttl <= 0 {
		return
	}

	d.mux.Lock()
	defer d.mux.Unlock()

	now := time.Since(d.start)
	d.expire(now)

	// writtenAt carries no monotonic reading, so Sub compares wall-clock
	// times against the fixed start: equal write times give equal expiries,
	// and write times in order append, instead of each expiry moving with
	// the moment it is computed and landing mid-list.
	expiresAt := min(writtenAt.Sub(d.start), now) + d.ttl
	if expiresAt <= now {
		return
	}

	if _, exists := d.keys[key]; exists {
		i := d.indexOf(key)
		if d.added[i].expiresAt >= expiresAt {
			return
		}

		d.added = slices.Delete(d.added, i, i+1)
	}

	// Keep added ordered by expiry: restored keys usually expire last, so
	// this is an append, but a clock that moved back can place one earlier.
	at := sort.Search(len(d.added), func(i int) bool { return d.added[i].expiresAt > expiresAt })
	d.keys[key] = struct{}{}
	d.added = slices.Insert(d.added, at, addedKey{expiresAt: expiresAt, key: key})
}

// indexOf returns the position of key in added, searching from the end. The
// key must be remembered. Callers must hold d.mux.
func (d *Deduplicator) indexOf(key uint64) int {
	for i := len(d.added) - 1; i >= 0; i-- {
		if d.added[i].key == key {
			return i
		}
	}

	return -1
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
