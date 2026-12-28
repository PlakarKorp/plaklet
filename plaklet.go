// Package plaklet is a single-shot task executor built on kloset. It reads one
// ExecPayload as JSON from stdin, runs the requested operation (backup, check,
// ...) against kloset connectors linked in-process, and streams ExecReply
// messages as JSON to stdout — a terminal success/failure reply last.
//
// It depends only on kloset and a set of built-in connectors (see
// connectors.go); it has no dependency on plakman. It runs either as the
// standalone `plaklet` binary (see cmd/plaklet) or embedded in a driver such as
// plakar-edge, which invokes Main directly.
package plaklet

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/caching/pebble"
	"github.com/PlakarKorp/kloset/kcontext"
	"github.com/PlakarKorp/kloset/logging"
	"github.com/PlakarKorp/pkg"
)

var doLog func(ReplyType, string, []any)

// signalNotify is signal.Notify, replaced in tests to deliver a signal.
var signalNotify = signal.Notify

// indexedList reads a flattened string list from a task config: the control
// plane flattens []string values as "key.0", "key.1", ... (see plakman's
// flatten.PutStringList). Stops at the first missing index.
func indexedList(cfg map[string]string, key string) []string {
	var out []string
	for i := 0; ; i++ {
		v, ok := cfg[fmt.Sprintf("%s.%d", key, i)]
		if !ok {
			return out
		}
		out = append(out, v)
	}
}

// Specific args that are part of the exec payload
const (
	ArgCertificate = "certificate"
	ArgPrivateKey  = "private_key"
)

var Args map[string]string

// Main runs the plaklet executor with the given argument list (excluding the
// program name) and returns a process exit code. It is the single entry point
// for both the standalone binary and an embedding driver like plakar-edge.
func Main(args []string) int {
	var pkgdir, cachedir string
	var quiet bool
	var cpu, concurrency int

	fs := flag.NewFlagSet("plaklet", flag.ContinueOnError)
	fs.StringVar(&pkgdir, "pkg", "", "package/integrations directory (reserved; connectors are linked in-process)")
	fs.StringVar(&cachedir, "cache", "", "cache directory (required)")
	fs.IntVar(&cpu, "cpu", max(runtime.GOMAXPROCS(0)-1, 1), "number of CPUs to use")
	fs.IntVar(&concurrency, "concurrency", 0, "maximum concurrency (0 = default)")
	fs.BoolVar(&quiet, "quiet", false, "quiet")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	if cachedir == "" {
		fmt.Fprintln(os.Stderr, "plaklet: -cache is required")
		return 2
	}
	if cpu > 0 {
		runtime.GOMAXPROCS(cpu)
	}

	if err := os.MkdirAll(cachedir, 0o700); err != nil {
		fmt.Fprintf(os.Stderr, "plaklet: cache dir: %s\n", err)
		return 1
	}

	ctx := kcontext.NewKContext()
	ctx.CacheDir = cachedir
	// MaxConcurrency drives the number of scan/backup worker goroutines. It
	// defaults to 0 in kloset, which starts *no* workers and deadlocks the
	// importer, so always give it a sane value.
	if concurrency <= 0 {
		concurrency = max(runtime.NumCPU(), 1)
	}
	ctx.MaxConcurrency = concurrency
	ctx.SetLogger(logging.NewLogger(os.Stderr, os.Stderr))
	ctx.SetCache(caching.NewManager(pebble.Constructor(cachedir)))
	defer ctx.GetCache().Close()

	// Load any connector packages (.ptar plugins) present in pkgdir. Compiled-in
	// connectors (fs, stdio, tar, ...) work without this; plugins (s3, sftp, ...)
	// the edge fetched through the control-plane proxy are registered here.
	if pkgdir != "" {
		backend, err := pkg.NewFlatBackend(ctx, pkgdir, cachedir, &pkg.FlatBackendOptions{
			LoadHook:   pkgLoadHook,
			UnloadHook: pkgUnloadHook,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "plaklet: package backend: %s\n", err)
			return 1
		}
		if err := backend.LoadAll(); err != nil {
			fmt.Fprintf(os.Stderr, "plaklet: load packages: %s\n", err)
			return 1
		}
	}

	enc := json.NewEncoder(os.Stdout)
	var sendMu sync.Mutex
	send := func(r *ExecReply) {
		sendMu.Lock()
		_ = enc.Encode(r)
		sendMu.Unlock()
	}

	doLog = func(level ReplyType, format string, args []any) {
		msg := format
		if len(args) > 0 {
			msg = fmt.Sprintf(format, args...)
		}
		send(&ExecReply{Type: level, Message: msg})
	}

	var input ExecPayload
	if err := json.NewDecoder(os.Stdin).Decode(&input); err != nil {
		if errors.Is(err, io.EOF) {
			return 0
		}
		fmt.Fprintf(os.Stderr, "plaklet: decode payload: %s\n", err)
		return 1
	}

	Args = input.Args

	if input.Op == "mount" {
		// Special case
		if err := mount(ctx, &input, send); err != nil {
			fmt.Fprintf(os.Stderr, "plaklet: failed to run mount: %v\n", err)
			return 1
		}
		return 0
	}

	// The event listener drains kloset's event bus (also required to keep the
	// importer from blocking on a full channel) and folds events into a live
	// State.
	listener := NewEventListener(quiet)
	listener.Run(ctx.Events())

	// Sample CPU/memory, read/write throughput and write latency on a ticker and stream them as
	// ReplyState, so the control plane gets a live resource/throughput graph.
	stateStop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(StateSampler(input.Op, listener, stateStop, send))
	wg.Go(CancelOnSignal(ctx.Cancel, stateStop))

	report, err := dispatch(ctx, &input, send)

	// Stop sampling, then close and drain the event bus.
	close(stateStop)
	wg.Wait()
	ctx.Events().Close()
	listener.Wait()

	// listener.Wait() has drained every event, so the final State is complete
	// and race-free here — safe to fold event-only errors into the verdict.
	warning := ""
	if err == nil {
		warning, err = terminalVerdict(input.Op, report, listener.State())
	}

	if err != nil {
		send(&ExecReply{Type: ReplyFailure, Message: fmt.Sprintf("%s failed: %s", input.Op, err)})
		return 0
	}

	if report != nil {
		if raw, merrr := json.Marshal(report); merrr == nil {
			send(&ExecReply{Type: ReplyReport, Report: raw})
		}
	}
	if warning != "" {
		LogWarn("%s succeeded with a warning: %s", input.Op, warning)
	}
	send(&ExecReply{Type: ReplySuccess, Message: warning})
	return 0
}

func StateSampler(op string, listener *EventListener, stateStop <-chan struct{}, send func(*ExecReply)) func() {
	return func() {
		resources := newResourceSampler()
		network := newNetworkSampler(op)
		latency := newLatencySampler(op)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()

		emit := func() {
			resources.sample()
			st := listener.State()
			network.sample(st.IO)
			latency.sample(st.IO)
			st.Resources = resources.snapshot()
			st.NumCPU = resources.numCPU()
			st.Network = network.snapshot()
			st.Latency = latency.snapshot()
			if raw, err := json.Marshal(&st); err == nil {
				send(&ExecReply{Type: ReplyState, State: raw})
			}
		}

		for {
			select {
			case <-stateStop:
				emit() // final sample
				return
			case <-ticker.C:
				emit()
			}
		}
	}
}

// terminalVerdict decides whether a completed operation should fail the job,
// or succeed with a warning, for the operations whose failures surface only
// after the fact rather than as a returned error.
func terminalVerdict(op string, report *Report, state State) (string, error) {
	if report == nil {
		return "", nil
	}
	switch op {
	case "backup":
		// A backup that couldn't read some files commits the snapshot but returns a
		// nil error; the count lives in the report and nothing downstream inspects
		// it. The snapshot is real, so the job succeeds, with a warning so a
		// partial backup isn't reported as a clean success.
		if report.Backup != nil && report.Backup.Errors > 0 {
			return fmt.Sprintf("%d file(s) could not be read", report.Backup.Errors), nil
		}
	case "restore":
		// listener.Wait() has drained every event, so the final state is complete
		// and race-free here. Restore reports per-entry failures only as events and
		// snapshot.Export returns a nil error even when some entries failed to
		// export; fold those into the report and fail the job so a partial restore
		// isn't reported as a success.
		entryErrors := state.Paths.Error + state.Files.Error + state.Dirs.Error +
			state.Symlinks.Error + state.Xattrs.Error
		if entryErrors != 0 {
			report.Restore.Errors = entryErrors
			return "", fmt.Errorf("%d entries could not be restored", entryErrors)
		}

	case "sync":
		// Fail the job if at least one snapshot synchronization failed.
		if report.Sync != nil && report.Sync.Errors > 0 {
			return "", fmt.Errorf("%d snapshot(s) could not be synchronized", report.Sync.Errors)
		}
	}
	return "", nil
}

// dispatch routes an operation to its handler. Only the operations a remote edge
// realistically runs are implemented; others return an explicit error. send is
// for the operations whose result is a stream rather than a report.
func dispatch(ctx *kcontext.KContext, input *ExecPayload, send func(*ExecReply)) (*Report, error) {
	switch input.Op {
	case "backup":
		return backup(ctx, input)
	case "check":
		return check(ctx, input)
	case "create":
		return create(ctx, input)
	case "maintenance":
		return maintenance(ctx, input)
	case "prune":
		return prune(ctx, input)
	case "restore":
		return restore(ctx, input)
	case "rm":
		return rm(ctx, input)
	case "sync":
		return synchronize(ctx, input)
	case "test":
		return test(ctx, input)
	case "inventory":
		return nil, listInventory(ctx, input, send)
	default:
		return nil, fmt.Errorf("unsupported operation %q", input.Op)
	}
}

func CancelOnSignal(cancel context.CancelCauseFunc, stateStop <-chan struct{}) func() {
	return func() {
		c := make(chan os.Signal, 1)
		signalNotify(c, syscall.SIGINT, syscall.SIGTERM)
		select {
		case <-stateStop:
			// normal termination
			return
		case sig := <-c:
			LogInfo("plaklet: got signal %q, shutting down...", sig)
			cancel(fmt.Errorf("got signal %s", sig))
		}
	}
}

func LogInfo(format string, args ...any) {
	doLog(ReplyInfo, format, args)
}

func LogWarn(format string, args ...any) {
	doLog(ReplyWarning, format, args)
}

func LogError(format string, args ...any) {
	doLog(ReplyError, format, args)
}
