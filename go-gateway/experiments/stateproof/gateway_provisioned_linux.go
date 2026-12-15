//go:build linux

package stateproof

import (
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
)

const (
	provisionedProviderFile = "fixture-provider.key"
	provisionedAdminFile = "fixture-admin.password"
	provisionedCipherFile = "fixture-ledger.key"
	rotatedFixtureProviderKey = "rotated-provider-fixture-not-a-secret"
)

var errProvisioning = errors.New("invalid private synthetic gateway credentials")
var fixtureAdminToken = regexp.MustCompile(`^fixture-admin-[A-Za-z0-9_-]{16,80}$`)

// All three files are required. No fallback to canned credentials. The
// synthetic marker, private directory, and restricted formats keep real keys
// out of this rehearsal. The serving path separately verifies both locks.
func loadProvisionedFixture(directory string) (provider, admin string, key []byte, err error) {
	real, e := filepath.EvalSymlinks(directory)
	if e != nil || real != directory {
		return "", "", nil, errProvisioning
	}
	fd, e := syscall.Open(directory, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if e != nil {
		return "", "", nil, errProvisioning
	}
	dir := os.NewFile(uintptr(fd), "fixture-credential-directory")
	defer dir.Close()
	info, e := dir.Stat()
	if e != nil || info.Mode().Perm() != 0o700 || !syntheticWriterOwned(info, false) || !syntheticWriterMarked(fd) {
		return "", "", nil, errProvisioning
	}
	read := func(name string) (string, error) {
		f, st, e := syntheticWriterFile(fd, name, syscall.O_RDONLY)
		if e != nil {
			return "", errProvisioning
		}
		defer f.Close()
		if (st.Mode().Perm() != 0o400 && st.Mode().Perm() != 0o600) || st.Size() <= 0 || st.Size() > 256 {
			return "", errProvisioning
		}
		value, e := io.ReadAll(io.LimitReader(f, 257))
		defer clear(value)
		if e != nil || int64(len(value)) != st.Size() {
			return "", errProvisioning
		}
		return strings.TrimSuffix(string(value), "\n"), nil
	}
	provider, e = read(provisionedProviderFile)
	if e != nil || (provider != FixtureProviderKey && provider != rotatedFixtureProviderKey) {
		return "", "", nil, errProvisioning
	}
	admin, e = read(provisionedAdminFile)
	if e != nil || !fixtureAdminToken.MatchString(admin) {
		return "", "", nil, errProvisioning
	}
	raw, e := read(provisionedCipherFile)
	hexKey, ok := strings.CutPrefix(raw, "synthetic-key:")
	if e != nil || !ok || len(hexKey) != 64 {
		return "", "", nil, errProvisioning
	}
	key, e = hex.DecodeString(hexKey)
	if e != nil {
		clear(key)
		return "", "", nil, errProvisioning
	}
	return provider, admin, key, nil
}
