package workflow

import (
	"math/rand"
	"time"

	"github.com/cespare/xxhash/v2"
)

// Now is the deterministic equivalent of time.Now().
func Now(ctx Context) time.Time {
	return ctx.Now()
}

// Sleep is the deterministic equivalent of time.Sleep().
// It blocks the current goroutine until the timer has fired in the workflow history.
func Sleep(ctx Context, d time.Duration) error {
	err := ctx.Sleep(d).Get(ctx, nil)
	return err
}

// NewRandom returns a deterministic math/rand.Rand seeded from the Workflow RunID.
func NewRandom(ctx Context) *rand.Rand {
	hash := xxhash.Sum64String(ctx.RunID())
	return rand.New(rand.NewSource(int64(hash))) // Use a non-crypto fast hash to generate a seed
}
