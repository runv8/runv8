// Package grant is the table of words a Manager shows one of its Hosts, which accepts Pods'
// requests itself. The Manager writes it, the Host only reads it.
//
// Word 0 is the ban: once it is not 0 the Host runs none of those requests, for good. Each
// further word belongs to one Pod on this Host and says which task takes the Pod's requests:
// the task's CreateSequence, or 0 for none.
package grant

import (
	"fmt"
	"os"
	"runtime"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	// Size is the table's size in bytes. A page is taken only once one of its words is written.
	Size  = 1 << 20
	words = Size / 8
)

// Table is one Host's words. It stays mapped as long as anything refers to it.
type Table struct {
	words []uint64
	// file is a read-only descriptor of the memory, for the Host.
	file   *os.File
	banned atomic.Bool
	// slots gives each Pod its word. A word is never given to a second Pod. The user's lock
	// guards it.
	slots map[string]int
}

// New makes a table of zeros. Its size is sealed, and so is every way to write it but the
// mapping made here.
func New() (*Table, error) {
	fd, err := unix.MemfdCreate("runv8-grants", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		return nil, fmt.Errorf("make the grant table: %w", err)
	}
	memory := os.NewFile(uintptr(fd), "runv8-grants")
	defer memory.Close()
	if err := unix.Ftruncate(fd, Size); err != nil {
		return nil, fmt.Errorf("size the grant table: %w", err)
	}
	mapped, err := unix.Mmap(fd, 0, Size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("map the grant table: %w", err)
	}
	// F_SEAL_FUTURE_WRITE leaves the mapping above writable and refuses every later one.
	if _, err := unix.FcntlInt(uintptr(fd), unix.F_ADD_SEALS,
		unix.F_SEAL_SHRINK|unix.F_SEAL_GROW|unix.F_SEAL_FUTURE_WRITE|unix.F_SEAL_SEAL); err != nil {
		_ = unix.Munmap(mapped)
		return nil, fmt.Errorf("seal the grant table: %w", err)
	}
	readOnly, err := os.Open(fmt.Sprintf("/proc/self/fd/%d", fd))
	if err != nil {
		_ = unix.Munmap(mapped)
		return nil, fmt.Errorf("open the grant table for reading: %w", err)
	}
	t := &Table{words: unsafe.Slice((*uint64)(unsafe.Pointer(&mapped[0])), words), file: readOnly, slots: make(map[string]int)}
	runtime.AddCleanup(t, func(mapped []byte) { _ = unix.Munmap(mapped) }, mapped)
	return t, nil
}

// File is the descriptor the Host is given.
func (t *Table) File() *os.File { return t.file }

// Ban stops every word of the table from counting, for good.
func (t *Table) Ban() {
	atomic.StoreUint64(&t.words[0], 1)
	t.banned.Store(true)
	runtime.KeepAlive(t)
}

// Banned reports whether Ban has been called.
func (t *Table) Banned() bool { return t.banned.Load() }

// Slot is the word of the Pod named, given at the first call. It reports false once every word
// has been given. The caller serializes the calls.
func (t *Table) Slot(pod string) (int, bool) {
	if slot, found := t.slots[pod]; found {
		return slot, true
	}
	slot := len(t.slots) + 1
	if slot >= words {
		return 0, false
	}
	t.slots[pod] = slot
	return slot, true
}

// Store writes a Pod's word. The store is sequentially consistent: what the Manager says after
// it, a Host that hears it reads after it.
func (t *Table) Store(slot int, sequence uint64) {
	atomic.StoreUint64(&t.words[slot], sequence)
	runtime.KeepAlive(t)
}

// Load reads a word as the Manager wrote it.
func (t *Table) Load(slot int) uint64 {
	value := atomic.LoadUint64(&t.words[slot])
	runtime.KeepAlive(t)
	return value
}
