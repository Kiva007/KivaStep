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

const syntheticWriterLock = ".kivastep-stateproof.writer.lock"

var errSyntheticWriterBusy = errors.New("synthetic SQLite writer already active")
var errSyntheticWriterPath = errors.New("unsafe synthetic SQLite writer path")

// withSyntheticWriter is an opt-in, Linux-only switching proof. It holds the
// stable sibling lock from before the first SQLite open until work returns.
// The fixture uses short-lived SQLite connections: work must join its workers,
// finish/roll back all transactions, and not let the ledger escape the callback.
// Other paths (including legacy Python) do not take this advisory lock.
func withSyntheticWriter(ctx context.Context, directory string, busy time.Duration, now func() time.Time, work func(*ledger) error) error {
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

	// Never truncate, rename or unlink this inode. All participating
	// processes must open the same sibling; the kernel releases the lease
	// when the owning descriptor closes, including on process death.
	lock, lockInfo, err := syntheticWriterFile(dirfd, syntheticWriterLock, syscall.O_RDWR|syscall.O_CREAT)
	if err != nil {
		return errSyntheticWriterPath
	}
	defer lock.Close()
	if lockInfo.Mode().Perm() != 0o600 || lockInfo.Size() != 0 {
		return errSyntheticWriterPath
	}
	for {
		err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			break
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
	if err := ctx.Err(); err != nil {
		return err
	}

	// No SQLite file was opened before acquiring the lease. Recheck path
	// identity and refuse redirected database/sidecar names. An operator or
	// other process with this same UID can still mutate the private directory;
	// the deployment must exclude non-participating writers separately.
	samePath, err := os.Lstat(directory)
	if err != nil || !os.SameFile(dirInfo, samePath) || !syntheticWriterMarked(dirfd) {
		return errSyntheticWriterPath
	}
	other, otherInfo, err := syntheticWriterFile(dirfd, syntheticWriterLock, syscall.O_RDONLY)
	if err != nil {
		return errSyntheticWriterPath
	}
	_ = other.Close()
	if !os.SameFile(lockInfo, otherInfo) || otherInfo.Mode().Perm() != 0o600 {
		return errSyntheticWriterPath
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
