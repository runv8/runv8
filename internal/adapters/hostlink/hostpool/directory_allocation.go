package hostpool

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/files/privatedir"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

const managerHostDirectoryKind = "manager-host-directory"

type hostDirectoryRow struct {
	SchemaVersion uint32      `json:"schema_version"`
	HostID        string      `json:"host_id"`
	ManagerBootID string      `json:"manager_boot_id"`
	Group         string      `json:"group"`
	Phase         string      `json:"phase"`
	Hosts         fsguard.Pin `json:"hosts"`
	Directory     fsguard.Pin `json:"directory"`
}

// hostDirectory returns the allocation note of hostID, if any.
func (p *Pool) hostDirectory(hostID string) (hostDirectoryRow, bool) {
	p.socketPinMu.RLock()
	defer p.socketPinMu.RUnlock()
	row, ok := p.hostDirectories[hostID]
	return row, ok
}

func (p *Pool) putHostDirectory(row hostDirectoryRow) {
	p.socketPinMu.Lock()
	defer p.socketPinMu.Unlock()
	if p.hostDirectories == nil {
		p.hostDirectories = make(map[string]hostDirectoryRow)
	}
	p.hostDirectories[row.HostID] = row
}

// insertHostDirectory adds row unless its HostID already has a note; the check
// and the insert are one hold of socketPinMu, so two allocations of one ID
// cannot both succeed.
func (p *Pool) insertHostDirectory(row hostDirectoryRow) bool {
	p.socketPinMu.Lock()
	defer p.socketPinMu.Unlock()
	if _, exists := p.hostDirectories[row.HostID]; exists {
		return false
	}
	if p.hostDirectories == nil {
		p.hostDirectories = make(map[string]hostDirectoryRow)
	}
	p.hostDirectories[row.HostID] = row
	return true
}

func (p *Pool) deleteHostDirectory(hostID string) {
	p.socketPinMu.Lock()
	defer p.socketPinMu.Unlock()
	delete(p.hostDirectories, hostID)
}

// The allocation note precedes mkdir; the full directory pins precede Spawn.
func (p *Pool) allocateHostSocketDirectory(group string) (string, string, error) {
	hosts := filepath.Join(p.config.RuntimeDir, "hosts")
	runtimeFD, err := privatedir.Open(p.config.RuntimeDir, p.config.RuntimeDir)
	if err != nil {
		return "", "", err
	}
	defer unix.Close(runtimeFD)
	hostsFD, err := fsguard.MakePrivateDirectoryAt(runtimeFD, "hosts")
	if err != nil {
		return "", "", err
	}
	defer unix.Close(hostsFD)
	var parentStat unix.Stat_t
	if err := unix.Fstat(hostsFD, &parentStat); err != nil {
		return "", "", err
	}
	parent := fsguard.IdentityFromStat(&parentStat)
	for range 4 {
		hostID, err := fsguard.RandomID()
		if err != nil {
			return "", "", err
		}
		hostDir := filepath.Join(hosts, hostID)
		var existingStat unix.Stat_t
		if err := unix.Fstatat(hostsFD, hostID, &existingStat, unix.AT_SYMLINK_NOFOLLOW); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", "", err
		}
		row := hostDirectoryRow{SchemaVersion: diag.RecordSchema, HostID: hostID, ManagerBootID: p.config.ManagerBootID,
			Group: group, Phase: "allocating", Hosts: fsguard.PinOf(parent)}
		if !p.insertHostDirectory(row) {
			continue
		}
		// An uncertain allocation still names its HostID: its note is what
		// settles the directory (RetireFailedStart).
		uncertain := func(err error) (string, string, error) {
			return hostID, "", errors.Join(supervisor.ErrUncertainSpawn, err)
		}
		if err := unix.Mkdirat(hostsFD, hostID, fsguard.DirectoryMode); err != nil {
			return uncertain(err)
		}
		dirFD, err := unix.Openat(hostsFD, hostID, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		if err != nil {
			return uncertain(err)
		}
		var dirStat unix.Stat_t
		if err := errors.Join(unix.Fstat(dirFD, &dirStat), unix.Fsync(dirFD), unix.Close(dirFD), unix.Fsync(hostsFD)); err != nil {
			return uncertain(err)
		}
		if !fsguard.IsPrivateDirectory(fsguard.IdentityFromStat(&dirStat)) {
			return uncertain(api.ErrUncertainCleanup)
		}
		row.Phase, row.Directory = "ready", fsguard.PinOf(fsguard.IdentityFromStat(&dirStat))
		p.putHostDirectory(row)
		return hostID, hostDir, nil
	}
	return "", "", fmt.Errorf("allocate unique Host directory: %w", api.ErrAlreadyExists)
}
