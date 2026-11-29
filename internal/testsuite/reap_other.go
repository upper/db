//go:build integration && !linux && !windows

package testsuite

// Other POSIX hosts use their init process for orphan adoption.
func prepareChildReaping() error { return nil }
