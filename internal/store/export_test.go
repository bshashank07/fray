package store

// WithAfterLockHook returns a copy of s that calls f inside CompleteJob right
// after the job's row lock is taken. Compiled into test binaries only.
func WithAfterLockHook(s *Store, f func()) *Store {
	c := *s
	c.afterLock = f
	return &c
}
