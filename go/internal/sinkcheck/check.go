// Package sinkcheck carries the legacy profile's sink admission to the
// runner's local file operations.
package sinkcheck

import "context"

type contextKey struct{}

type lookup func(ctx context.Context, id, partial, final string) (bool, error)

// WithLegacySinkCheck gives the runner the owning executor's folder check.
func WithLegacySinkCheck(ctx context.Context, check func(ctx context.Context, id, partial, final string) (bool, error)) context.Context {
	return context.WithValue(ctx, contextKey{}, lookup(check))
}

// LegacySinkCheck binds the check to one job and its prepared sink. The check
// reports whether the legacy folder rule prepared both parents.
func LegacySinkCheck(ctx context.Context, id, partial, final string) func() (bool, error) {
	check, _ := ctx.Value(contextKey{}).(lookup)
	if check == nil {
		return nil
	}
	return func() (bool, error) { return check(ctx, id, partial, final) }
}
