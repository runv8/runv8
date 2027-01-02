package access

// OwnerScope identifies a sandbox's owner during one manager boot.
type OwnerScope struct {
	SandboxID string
	Session   string
	BootID    string
}

// OwnsTask matches the owner of a task resolved by its full generation key.
func (owner OwnerScope) OwnsTask(sandboxID, ownerSession, bootID string) bool {
	return owner.SandboxID == sandboxID && owner.Session == ownerSession && owner.BootID == bootID
}
