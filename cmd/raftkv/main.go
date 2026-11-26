// Command raftkv runs one server of a replicated key-value store.
//
// Start a three-node cluster on one machine:
//
//	raftkv --id 1 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
//	raftkv --id 2 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
//	raftkv --id 3 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
//
// --peers is only used to bootstrap an empty data directory; afterwards the
// membership is read from the replicated log. Use --join to start a server
// that waits to be added with "raftkvctl member add".
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Josh2106/raftlog/kv"
	"github.com/Josh2106/raftlog/raft"
	"github.com/Josh2106/raftlog/transport"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "raftkv:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		id        = flag.Uint64("id", 0, "server ID (required, non-zero)")
		peers     = flag.String("peers", "", "founding members as id=host:port,... (used to bootstrap an empty data dir)")
		addr      = flag.String("addr", "", "listen and advertise address host:port (default: this server's entry in --peers)")
		dataDir   = flag.String("data-dir", "", "directory for the WAL and snapshots (default: data/node-<id>)")
		join      = flag.Bool("join", false, "start with no membership and wait to be added to an existing cluster")
		tick      = flag.Duration("tick", 50*time.Millisecond, "Raft tick interval (election timeout is 10-20 ticks)")
		snapEvery = flag.Uint64("snapshot-threshold", 1000, "take a snapshot every N applied entries (0 disables)")
		logLevel  = flag.String("log-level", "info", "debug, info, warn or error")
	)
	flag.Parse()

	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		return fmt.Errorf("bad --log-level: %w", err)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	if *id == 0 {
		return errors.New("--id is required")
	}
	nodeID := raft.NodeID(*id)
	members, err := parsePeers(*peers)
	if err != nil {
		return err
	}
	if *addr == "" {
		*addr = members.Addr(nodeID)
	}
	if *addr == "" {
		return errors.New("--addr is required when --peers does not list this server")
	}
	if *dataDir == "" {
		*dataDir = fmt.Sprintf("data/node-%d", nodeID)
	}

	storage, err := raft.OpenFileStorage(*dataDir)
	if err != nil {
		return err
	}
	defer storage.Close()
	if !*join {
		if len(members) == 0 {
			return errors.New("--peers is required unless --join is set")
		}
		if !members.Contains(nodeID) {
			return fmt.Errorf("--peers does not include --id %d", nodeID)
		}
		if err := raft.Bootstrap(storage, members); err != nil {
			return err
		}
	}

	tr := transport.NewHTTP(nodeID, *addr, logger)
	defer tr.Close()
	store := kv.NewStore()
	node, err := raft.StartNode(raft.NodeConfig{
		Config: raft.Config{
			ID:          nodeID,
			Storage:     storage,
			PreVote:     true,
			CheckQuorum: true,
			Logger:      logger,
		},
		TickInterval:      *tick,
		SnapshotThreshold: *snapEvery,
		StateMachine:      store,
		Transport:         tr,
	})
	if err != nil {
		return err
	}
	defer node.Stop()

	mux := http.NewServeMux()
	mux.Handle(transport.MessagesPath, tr.Handler(node))
	kv.NewServer(node, store, logger, func() map[string]uint64 {
		return map[string]uint64{
			"transport_dropped":     tr.Dropped.Load(),
			"transport_send_errors": tr.SendErrors.Load(),
		}
	}).Register(mux)
	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	logger.Info("raftkv listening", "id", nodeID, "addr", *addr, "data_dir", *dataDir)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	select {
	case <-ctx.Done():
		logger.Info("shutting down")
	case <-node.Done():
		err = fmt.Errorf("raft node stopped: %w", node.Err())
	case err = <-errc:
		err = fmt.Errorf("http server: %w", err)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	return err
}

// parsePeers parses "1=host:port,2=host:port".
func parsePeers(s string) (raft.Membership, error) {
	var out raft.Membership
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	for _, part := range strings.Split(s, ",") {
		idStr, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || addr == "" {
			return nil, fmt.Errorf("bad --peers entry %q (want id=host:port)", part)
		}
		id, err := strconv.ParseUint(idStr, 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("bad server ID in --peers entry %q", part)
		}
		if raft.Membership(out).Contains(raft.NodeID(id)) {
			return nil, fmt.Errorf("duplicate server ID %d in --peers", id)
		}
		out = raft.NewMembership(append(out, raft.Member{ID: raft.NodeID(id), Addr: addr})...)
	}
	return out, nil
}
