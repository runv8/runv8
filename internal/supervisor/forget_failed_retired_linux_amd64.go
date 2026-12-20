//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"
)

// ForgetFailedRetired discards a completed failed-start receipt after its owner
// has retired every mapping and resource consumer. Unlike ForgetRetired, it
// neither requires nor creates a task/process exit proof: a failed spawn may
// never have issued a PID identity. The complete saved record is the authority.
// Pass a bounded cleanup context and the record exactly as Process returned it.
func (s *Supervisor) ForgetFailedRetired(ctx context.Context, expected ProcessRecord) error {
	if err := s.validateFailedRetired(ctx, expected); err != nil {
		return err
	}
	lock := s.lockFor(expected.SpawnID)
	lock.Lock()
	defer lock.Unlock()
	current, err := s.loadExactFailedRetired(expected)
	if errors.Is(err, ErrUnknownProcess) {
		s.removeRecord(expected.SpawnID)
		return nil
	}
	if err != nil {
		return err
	}
	if err := s.confirmFailedRetiredInactive(ctx, current); err != nil {
		return err
	}
	s.removeRecord(expected.SpawnID)
	return nil
}
