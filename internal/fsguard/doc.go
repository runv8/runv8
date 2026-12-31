// Package fsguard holds the exact-identity file operations that the Host pool
// and the Manager share: private directories and sockets identified by
// device, inode, mode and owner, the pins that record them, and the guarded
// unlink that removes only a pinned inode. The Manager and the placement
// records also share here the removal of what a rootfs probe leaves behind.
//
// fsguard is a leaf: it imports no product package but api, so every role can
// use it.
package fsguard
