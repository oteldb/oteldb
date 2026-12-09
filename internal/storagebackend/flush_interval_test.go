package storagebackend

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFlushInterval(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		configured time.Duration
		want       time.Duration
	}{
		{name: "default", want: time.Minute},
		{name: "shorter", configured: 10 * time.Second, want: 10 * time.Second},
		{name: "longer", configured: 2 * time.Minute, want: 2 * time.Minute},
		{name: "negative uses default", configured: -1, want: time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := Config{FlushInterval: tc.configured}
			require.Equal(t, tc.want, cfg.flushInterval())
		})
	}
}
