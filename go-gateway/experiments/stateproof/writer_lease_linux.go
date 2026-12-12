//go:build linux

package stateproof

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

const (
	syntheticWriterLock = ".kivastep-stateproof.writer.lock"
	legacyGatewayLock   = "state.sqlite.lock"
)

var errSyntheticWriterBusy = errors.New("synthetic SQLite writer already active")
var errSyntheticWriterPath = errors.New("unsafe synthetic SQLite writer path")

// withSyntheticWriter is an opt-in, Linux-only switching proof. It holds the
// stable sibling lock from before the first SQLite open until work returns.
// The fixture uses short-lived SQLite connections: work must join its workers,
// finish/roll back all transactions, and not let the ledger escape the callback.
// Other paths (including legacy Python) do not take this advisory lock.
func withSyntheticWriter(ctx context.Context, directory string, busy time.Duration, now func() time.Time, work func(*ledger) error) error {
	return withSyntheticWriterProtocol(ctx, directory, busy, now, false, work)
}

// The runnable fixture also participates in the exact lock used by the pinned
// Python gateway CLI. The legacy standalone disposer does not take either lock.
func withFixtureGatewayWriter(ctx context.Context, directory string, busy time.Duration, now func() time.Time, work func(*ledger) error) error {
	return withSyntheticWriterProtocol(ctx, directory, busy, now, true, work)
}

func withSyntheticWriterProtocol(ctx context.Context, directory string, busy time.Duration, now func() time.Time, fenceLegacy bool, work func(*ledger) error) error {
	if work == nil || now == nil || busy < time.Millisecond || busy > defaultBusy {
		return errInput
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !filepath.IsAbs(directory) || filepath.Clean(directory) != directory {
		return errSyntheticWriterPath
	}
	real, err := filepath.EvalSymlinks(directory)
	if err != nil || real != directory {
		return errSyntheticWriterPath
	}
	dirfd, err := syscall.Open(directory, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return errSyntheticWriterPath
	}
	dir := os.NewFile(uintptr(dirfd), "stateproof-directory")
	defer dir.Close()
	dirInfo, err := dir.Stat()
	if err != nil || !dirInfo.IsDir() || dirInfo.Mode().Perm() != 0o700 || !syntheticWriterOwned(dirInfo, false) {
		return errSyntheticWriterPath
	}
	if !syntheticWriterMarked(dirfd) {
		return errNotSynthetic
	}

	// Keep a stable inode for each writer lock. Never truncate, rename
	// or unlink either lock. Take the legacy lock first so a running
	// Python gateway prevents even opening the SQLite file.
	type heldLock struct {
		name string
		info os.FileInfo
	}
	names := []string{syntheticWriterLock}
	if fenceLegacy {
		names = []string{legacyGatewayLock, syntheticWriterLock}
	}
	held := make([]heldLock, 0, len(names))
	for _, name := range names {
		lock, info, err := syntheticWriterFile(dirfd, name, syscall.O_RDWR|syscall.O_CREAT)
		if err != nil {
			return errSyntheticWriterPath
		}
		defer lock.Close()
		if info.Mode().Perm() != 0o600 || info.Size() != 0 {
			return errSyntheticWriterPath
		}
		if err := lockFixtureWriter(ctx, lock); err != nil {
			return err
		}
		held = append(held, heldLock{name, info})
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// No SQLite file was opened before acquiring the leases. Recheck path
	// identity and refuse redirected database/sidecar names. A same-UID
	// process can still mutate its private directory; this is not a fence
	// for writers that don't participate in these locks.
	samePath, err := os.Lstat(directory)
	if err != nil || !os.SameFile(dirInfo, samePath) || !syntheticWriterMarked(dirfd) {
		return errSyntheticWriterPath
	}
	for _, lock := range held {
		current, info, err := syntheticWriterFile(dirfd, lock.name, syscall.O_RDONLY)
		if err != nil {
			return errSyntheticWriterPath
		}
		_ = current.Close()
		if !os.SameFile(lock.info, info) || info.Mode().Perm() != 0o600 || info.Size() != 0 {
			return errSyntheticWriterPath
		}
	}

	for _, name := range []string{"state.sqlite", "state.sqlite-wal", "state.sqlite-shm", "state.sqlite-journal"} {
		f, _, err := syntheticWriterFile(dirfd, name, syscall.O_RDONLY)
		if err == syscall.ENOENT && name != "state.sqlite" {
			continue
		}
		if err != nil {
			return errSyntheticWriterPath
		}
		_ = f.Close()
	}

	l, err := openSynthetic(ctx, directory, busy, now)
	if err != nil {
		return err
	}
	return work(l)
}

func lockFixtureWriter(ctx context.Context, lock *os.File) error {
	for {
		err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return nil
		}
		if err == syscall.EWOULDBLOCK {
			return errSyntheticWriterBusy
		}
		if err != syscall.EINTR {
			return errSyntheticWriterPath
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

func syntheticWriterOwned(info os.FileInfo, singleLink bool) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && stat.Uid == uint32(os.Geteuid()) && (!singleLink || stat.Nlink == 1) &&
		info.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) == 0
}

func syntheticWriterFile(dirfd int, name string, flags int) (*os.File, os.FileInfo, error) {
	fd, err := syscall.Openat(dirfd, name, flags|syscall.O_NOFOLLOW|syscall.O_CLOEXEC|syscall.O_NONBLOCK|syscall.O_NOCTTY, 0o600)
	if err != nil {
		return nil, nil, err
	}
	f := os.NewFile(uintptr(fd), name)
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o022 != 0 || !syntheticWriterOwned(info, true) {
		_ = f.Close()
		return nil, nil, errSyntheticWriterPath
	}
	return f, info, nil
}

func syntheticWriterMarked(dirfd int) bool {
	f, info, err := syntheticWriterFile(dirfd, ".kivastep-stateproof", syscall.O_RDONLY)
	if err != nil {
		return false
	}
	defer f.Close()
	if info.Size() != int64(len(syntheticSentinel)) {
		return false
	}
	value, err := io.ReadAll(io.LimitReader(f, int64(len(syntheticSentinel)+1)))
	return err == nil && string(value) == syntheticSentinel
}
