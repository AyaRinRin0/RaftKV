// Command raftkv runs one node of the RaftKV cluster.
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
	"syscall"
	"time"

	"raftkv/internal/api"
	"raftkv/internal/config"
	"raftkv/internal/kv"
	"raftkv/internal/raft"
	"raftkv/internal/transport"
)

func main() {
	configPath := flag.String("config", "configs/node1.json", "path to the node config file")
	enableAdmin := flag.Bool("enable-admin", false, "enable /admin endpoints for demos")
	snapshotThreshold := flag.Int("snapshot-threshold", 0, "entries between snapshots; 0 uses config/default, <0 disables")
	flag.Parse()

	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	if err := run(*configPath, *enableAdmin, *snapshotThreshold); err != nil {
		slog.Error("node exited with error", "err", err)
		os.Exit(1)
	}
}

func run(configPath string, enableAdmin bool, snapshotThreshold int) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	if enableAdmin {
		cfg.EnableAdmin = true
	}
	if snapshotThreshold != 0 {
		cfg.SnapshotThreshold = snapshotThreshold
	}

	logger := slog.With("node", cfg.ID)

	storage, err := raft.NewFileStorage(cfg.DataDir)
	if err != nil {
		return err
	}

	peerIDs := make([]string, 0, len(cfg.Peers))
	rpcAddrs := make(map[string]string, len(cfg.Peers)-1)
	for _, p := range cfg.Peers {
		peerIDs = append(peerIDs, p.ID)
		if p.ID != cfg.ID {
			rpcAddrs[p.ID] = p.RPCAddr
		}
	}

	kvServer := kv.NewServer()

	node, err := raft.NewNode(raft.Options{
		ID:                cfg.ID,
		Peers:             peerIDs,
		Transport:         transport.NewRPCTransport(rpcAddrs, 500*time.Millisecond),
		Storage:           storage,
		StateMachine:      kvServer,
		SnapshotThreshold: cfg.SnapshotThreshold,
		RandSeed:          time.Now().UnixNano(),
		HeartbeatInterval: 100 * time.Millisecond,
	})
	if err != nil {
		return fmt.Errorf("create raft node: %w", err)
	}
	kvServer.SetNode(node)

	rpcServer, err := transport.NewRPCServer(cfg.RPCAddr, node)
	if err != nil {
		return fmt.Errorf("start raft rpc server: %w", err)
	}
	defer rpcServer.Close()

	node.Start()
	defer node.Shutdown()
	logger.Info("raft node started", "rpc_addr", cfg.RPCAddr, "peers", len(peerIDs))

	shutdownCh := make(chan struct{}, 1)
	apiServer := api.New(cfg, node, kvServer)
	apiServer.SetKillFunc(func() {
		select {
		case shutdownCh <- struct{}{}:
		default:
		}
	})

	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           apiServer.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("http server listening", "addr", cfg.HTTPAddr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	select {
	case err := <-errCh:
		return fmt.Errorf("http server: %w", err)
	case sig := <-sigCh:
		logger.Info("shutting down", "signal", sig.String())
	case <-shutdownCh:
		logger.Info("shutting down", "reason", "admin kill")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return server.Shutdown(ctx)
}
