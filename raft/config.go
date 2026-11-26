package raft

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"
)

// Config configures a RawNode.
type Config struct {
	// ID is this server's identity. Must be non-zero.
	ID NodeID
	// Storage persists the log and HardState. Required.
	Storage Storage

	// ElectionTick is the number of Ticks a follower waits without hearing
	// from a leader before campaigning. The actual timeout is randomised in
	// [ElectionTick, 2*ElectionTick). Default 10.
	ElectionTick int
	// HeartbeatTick is the number of Ticks between leader heartbeats.
	// Must be less than ElectionTick. Default 1.
	HeartbeatTick int

	// PreVote enables the pre-vote phase (dissertation §9.6): a server
	// first asks whether it could win an election, and only increments its
	// term if a majority says yes.
	PreVote bool
	// CheckQuorum makes a leader step down if it has not heard from a
	// majority within an election timeout, and makes followers that heard
	// from a leader recently ignore vote requests (leader stickiness).
	CheckQuorum bool

	// MaxEntriesPerMsg bounds the number of entries in one MsgApp.
	// Default 256.
	MaxEntriesPerMsg int
	// MaxInflightMsgs bounds the number of MsgApp messages sent to a
	// follower in one burst while pipelining. Default 16.
	MaxInflightMsgs int

	// Seed seeds the RNG used for randomised election timeouts. Zero means
	// "seed from the clock and ID". The simulator always sets it so runs
	// are reproducible.
	Seed int64

	// Logger receives structured debug/info logs. Nil discards logs.
	Logger *slog.Logger
}

func (c *Config) validateAndDefault() error {
	if c.ID == None {
		return errors.New("raft: config: ID must be non-zero")
	}
	if c.Storage == nil {
		return errors.New("raft: config: Storage is required")
	}
	if c.ElectionTick == 0 {
		c.ElectionTick = 10
	}
	if c.HeartbeatTick == 0 {
		c.HeartbeatTick = 1
	}
	if c.HeartbeatTick < 0 || c.ElectionTick <= c.HeartbeatTick {
		return fmt.Errorf("raft: config: ElectionTick (%d) must be greater than HeartbeatTick (%d)", c.ElectionTick, c.HeartbeatTick)
	}
	if c.MaxEntriesPerMsg <= 0 {
		c.MaxEntriesPerMsg = 256
	}
	if c.MaxInflightMsgs <= 0 {
		c.MaxInflightMsgs = 16
	}
	if c.Seed == 0 {
		c.Seed = time.Now().UnixNano() ^ int64(c.ID)<<32
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return nil
}
