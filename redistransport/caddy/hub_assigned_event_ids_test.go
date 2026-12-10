package caddy

import (
	"context"
	"encoding/json"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/caddyserver/caddy/v2/caddyconfig"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/dunglas/mercure"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUnmarshalCaddyfileHubAssignedEventIDs(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		line string
		want bool
	}{
		{"hub_assigned_event_ids", "hub_assigned_event_ids", true},
		{"hub_assigned_event_ids on", "hub_assigned_event_ids on", true},
		{"hub_assigned_event_ids true", "hub_assigned_event_ids true", true},
		{"hub_assigned_event_ids off", "hub_assigned_event_ids off", false},
		{"hub_assigned_event_ids false", "hub_assigned_event_ids false", false},
		{"directive absent", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			d := caddyfile.NewTestDispenser("redis {\n\turl redis://localhost:6379\n\t" + tc.line + "\n}")
			r := &Redis{}
			require.NoError(t, r.UnmarshalCaddyfile(d))
			assert.Equal(t, tc.want, r.HubAssignedEventIDs)

			// caddyconfig.JSON is how the Caddyfile adapter encodes the module.
			b := caddyconfig.JSON(r, nil)
			assert.Equal(t, tc.want, strings.Contains(string(b), `"hub_assigned_event_ids":true`), string(b))

			var back Redis
			require.NoError(t, json.Unmarshal(b, &back))
			assert.Equal(t, tc.want, back.HubAssignedEventIDs, "JSON round-trip")
		})
	}
}

func TestUnmarshalCaddyfileHubAssignedEventIDsInvalid(t *testing.T) {
	t.Parallel()

	d := caddyfile.NewTestDispenser("redis {\n\turl redis://localhost:6379\n\thub_assigned_event_ids maybe\n}")
	err := (&Redis{}).UnmarshalCaddyfile(d)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `"maybe"`)
}

// answerInfoServerCountingScans is answerInfoServer that also counts the
// history replay's XRANGE scans from the stream's start. The history-window
// gauge's XRANGE ends at "+", so it is not counted.
func answerInfoServerCountingScans(mr *miniredis.Miniredis, scans *atomic.Int64) {
	mr.Server().SetPreHook(func(c *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "XRANGE") && len(args) >= 3 && args[1] == "-" && args[2] != "+" {
			scans.Add(1)
		}

		if !strings.EqualFold(cmd, "INFO") || len(args) != 1 || !strings.EqualFold(args[0], "server") {
			return false
		}

		c.WriteBulk("# Server\r\nredis_version:7.2.4\r\n")

		return true
	})
}

// Provision passes the directive to the transport: a Last-Event-ID that is not
// a "urn:uuid:" UUIDv7 is scanned for only when the directive is off.
func TestProvisionWiresHubAssignedEventIDs(t *testing.T) {
	t.Parallel()

	for _, enabled := range []bool{true, false} {
		t.Run(strconv.FormatBool(enabled), func(t *testing.T) {
			t.Parallel()

			var scans atomic.Int64

			mr := miniredis.RunT(t)
			answerInfoServerCountingScans(mr, &scans)

			r := &Redis{URL: "redis://" + mr.Addr(), HubAssignedEventIDs: enabled}
			require.NoError(t, r.Provision(hubContext(t, "hub-assigned-event-ids")))
			t.Cleanup(func() { assert.NoError(t, r.Cleanup()) })

			tss, err := mercure.NewTopicMatcherStore(0)
			require.NoError(t, err)

			sub := mercure.NewLocalSubscriber("custom-event", slog.New(slog.DiscardHandler), tss)
			sub.SetMatchers([]mercure.TopicMatcher{{Type: mercure.MatcherTypeExact, Pattern: "https://example.com/hub-assigned"}}, nil)
			require.NoError(t, r.transport.AddSubscriber(context.Background(), sub))
			t.Cleanup(func() { assert.NoError(t, r.transport.RemoveSubscriber(context.Background(), sub)) })

			if enabled {
				assert.Zero(t, scans.Load(), "no scan for a non-hub-assigned ID")

				return
			}

			assert.Positive(t, scans.Load(), "the ID is scanned for")
		})
	}
}
