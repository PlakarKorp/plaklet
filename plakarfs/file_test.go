//go:build linux || darwin

package plakarfs

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/PlakarKorp/kloset/caching/lru"
	"github.com/anacrolix/fuse"
)

// S is the cache slice / readahead granularity under test.
const S = int64(CacheSliceSize)

// fakeReaderAt mimics vfs.ObjectReader.ReadAt: it fills as much as it can and
// reports io.EOF on a short or past-the-end read (io.ReadFull semantics). It
// also counts ReadAt calls so tests can assert cache hits avoid the backend.
type fakeReaderAt struct {
	data    []byte
	readAtN int
}

func (f *fakeReaderAt) ReadAt(p []byte, off int64) (int, error) {
	f.readAtN++
	if off < 0 {
		return 0, io.EOF
	}
	if off >= int64(len(f.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *fakeReaderAt) Read(p []byte) (int, error) { return 0, io.EOF } // unused by Read()
func (f *fakeReaderAt) Close() error               { return nil }

// patternData returns n deterministic bytes so content can be checked against
// the source slice for any offset/length.
func patternData(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i)
	}
	return b
}

func newTestHandle(data []byte) (*fileHandle, *fakeReaderAt) {
	ra := &fakeReaderAt{data: data}
	f := &File{cache: lru.New[int64, []byte](50, nil)}
	return &fileHandle{f: ra, parent: f}, ra
}

// doRead invokes Read and converts a panic into a test failure so a single
// out-of-bounds slice (the straddle bug) doesn't tear down the whole suite.
func doRead(t *testing.T, h *fileHandle, offset int64, size int) []byte {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("Read panicked at offset=%d size=%d: %v", offset, size, r)
		}
	}()
	req := &fuse.ReadRequest{Offset: offset, Size: size}
	resp := &fuse.ReadResponse{}
	if err := h.Read(context.Background(), req, resp); err != nil {
		t.Fatalf("Read(offset=%d size=%d) returned error: %v", offset, size, err)
	}
	return resp.Data
}

// expect is data[lo:hi] clamped to the file end — the bytes a correct read must
// return for [offset, offset+size).
func want(data []byte, offset int64, size int) []byte {
	lo := offset
	hi := offset + int64(size)
	if lo > int64(len(data)) {
		lo = int64(len(data))
	}
	if hi > int64(len(data)) {
		hi = int64(len(data))
	}
	return data[lo:hi]
}

func TestReadWithinSlice(t *testing.T) {
	data := patternData(int(S))
	h, _ := newTestHandle(data)

	for _, off := range []int64{0, 4096, 8192, S - 8192} {
		got := doRead(t, h, off, 4096)
		if !bytes.Equal(got, want(data, off, 4096)) {
			t.Errorf("offset=%d: content mismatch (len got=%d)", off, len(got))
		}
	}
}

// A read that crosses a CacheSliceSize boundary must be served in full, not
// truncated at the slice edge (and must not panic).
func TestReadStraddleBoundary(t *testing.T) {
	data := patternData(int(S) + 64*1024)
	h, _ := newTestHandle(data)

	off := S - 32*1024
	size := 64 * 1024
	got := doRead(t, h, off, size)
	if len(got) != size {
		t.Fatalf("straddling read returned %d bytes, want %d (mid-file truncation)", len(got), size)
	}
	if !bytes.Equal(got, want(data, off, size)) {
		t.Fatalf("straddling read content mismatch")
	}
}

// A straddling read must return all requested bytes even when its first slice
// is already cached (warm cache goes through the hit path, which must not
// truncate at the slice boundary).
func TestReadStraddleWarmCache(t *testing.T) {
	data := patternData(int(S) + 64*1024)
	h, _ := newTestHandle(data)

	_ = doRead(t, h, 0, 4096) // warm: fills slice 0 fully

	off := S - 32*1024
	size := 64 * 1024
	got := doRead(t, h, off, size)
	if len(got) != size {
		t.Fatalf("warm straddling read returned %d bytes, want %d", len(got), size)
	}
	if !bytes.Equal(got, want(data, off, size)) {
		t.Fatalf("warm straddling read content mismatch")
	}
}

func TestReadEOFExact(t *testing.T) {
	data := patternData(100)
	h, _ := newTestHandle(data)

	got := doRead(t, h, 0, 100)
	if !bytes.Equal(got, data) {
		t.Fatalf("exact-EOF read mismatch: got %d bytes", len(got))
	}
}

// Reading more than the file holds yields a short read of exactly the available
// bytes — never zero-padding up to the requested size.
func TestReadShortAtEOF(t *testing.T) {
	data := patternData(100)
	h, _ := newTestHandle(data)

	got := doRead(t, h, 0, 200)
	if len(got) != 100 {
		t.Fatalf("short read returned %d bytes, want 100 (zero-padding regression)", len(got))
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("short read content mismatch")
	}
}

// A read starting entirely past EOF returns no data (not zero bytes from the
// padding of an over-allocated buffer).
func TestReadEntirelyPastEOF(t *testing.T) {
	data := patternData(100)
	h, _ := newTestHandle(data)

	got := doRead(t, h, 200, 50)
	if len(got) != 0 {
		t.Fatalf("past-EOF read returned %d bytes, want 0", len(got))
	}
}

// The last slice of a file is partial; both the fill and a subsequent cache hit
// must return exactly the available bytes.
func TestReadPartialLastSlice(t *testing.T) {
	data := patternData(int(S) + 100)
	h, ra := newTestHandle(data)

	got := doRead(t, h, S, 200) // miss: fills the partial slice at key S
	if !bytes.Equal(got, want(data, S, 200)) || len(got) != 100 {
		t.Fatalf("partial slice fill: got %d bytes", len(got))
	}

	calls := ra.readAtN
	got = doRead(t, h, S, 200) // hit: same partial slice, no backend read
	if !bytes.Equal(got, want(data, S, 200)) || len(got) != 100 {
		t.Fatalf("partial slice hit: got %d bytes", len(got))
	}
	if ra.readAtN != calls {
		t.Fatalf("partial last slice was re-read on hit (calls %d -> %d)", calls, ra.readAtN)
	}
}

// A file smaller than a slice must be cached at its real length, and the cached
// buffer must be detached from the oversized backend buffer (cap == len),
// otherwise a 4KB file pins a full CacheSliceSize allocation.
// Once a slice is filled, every read inside it — including one ending exactly on
// the slice boundary (the off-by-one) — is served from cache without touching
// the backend.
func TestCacheHitNoBackendRead(t *testing.T) {
	data := patternData(int(S))
	h, ra := newTestHandle(data)

	_ = doRead(t, h, 0, 4096) // miss: one fill of the whole slice
	if ra.readAtN != 1 {
		t.Fatalf("fill issued %d backend reads, want 1", ra.readAtN)
	}

	// Read ending exactly at the slice boundary: pageOffset+size == len(v) - 1.
	got := doRead(t, h, S-4096, 4095)
	if !bytes.Equal(got, want(data, S-4096, 4095)) {
		t.Fatalf("boundary read content mismatch")
	}
	if ra.readAtN != 1 {
		t.Fatalf("read ending at slice boundary re-hit the backend (calls now %d)", ra.readAtN)
	}
}

// A full sequential 4KB sweep of one slice should cost exactly one backend
// read: the first miss fills, the remaining 1023 reads drain the cache.
func TestSequentialSweepSingleFill(t *testing.T) {
	data := patternData(int(S))
	h, ra := newTestHandle(data)

	for off := int64(0); off < S; off += 4096 {
		got := doRead(t, h, off, 4096)
		if !bytes.Equal(got, want(data, off, 4096)) {
			t.Fatalf("sweep offset=%d content mismatch", off)
		}
	}
	if ra.readAtN != 1 {
		t.Fatalf("sequential sweep issued %d backend reads, want 1", ra.readAtN)
	}
}

// Reads larger than a slice are served correctly and not cached (the slice key
// scheme only holds CacheSliceSize-aligned slices).
func TestReadLargerThanSliceNotCached(t *testing.T) {
	data := patternData(2 * int(S))
	h, _ := newTestHandle(data)

	size := int(S) + 4096
	got := doRead(t, h, 0, size)
	if !bytes.Equal(got, want(data, 0, size)) {
		t.Fatalf("oversized read content mismatch (got %d bytes)", len(got))
	}
	if _, ok := h.parent.cache.Get(0); ok {
		t.Fatalf("oversized read should not populate the slice cache")
	}
}

// Exhaustive content check across miss then hit for a spread of offsets and
// sizes spanning slice boundaries and the EOF tail.
func TestReadContentMissThenHit(t *testing.T) {
	data := patternData(2*int(S) + 1234)
	h, _ := newTestHandle(data)

	type rc struct {
		off  int64
		size int
	}
	cases := []rc{
		{0, 1},
		{0, 4096},
		{4095, 2},          // crosses a page, within slice
		{S - 1, 2},         // crosses the slice boundary by one byte
		{S - 4096, 8192},   // straddles the boundary
		{S, 4096},          // start of second slice
		{2 * S, 1234},      // last partial slice, exact
		{2*S + 1000, 9999}, // last partial slice, short at EOF
		{2*S + 1234, 10},   // exactly at EOF -> empty
	}

	for _, c := range cases {
		exp := want(data, c.off, c.size)
		got := doRead(t, h, c.off, c.size) // miss
		if !bytes.Equal(got, exp) {
			t.Errorf("miss off=%d size=%d: got %d bytes, want %d", c.off, c.size, len(got), len(exp))
		}
		got = doRead(t, h, c.off, c.size) // hit (where cacheable)
		if !bytes.Equal(got, exp) {
			t.Errorf("hit off=%d size=%d: got %d bytes, want %d", c.off, c.size, len(got), len(exp))
		}
	}
}
