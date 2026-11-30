package foldersync

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/schollz/croc/v11/src/codephrase"
	"github.com/schollz/croc/v11/src/croc"
	"github.com/schollz/croc/v11/src/receivefs"
)

// bidirWakePayload là payload của TypeSyncPing mà máy Join gửi cho Host khi thư mục
// bên Join có thay đổi trong chế độ --bidirectional --watch.
const bidirWakePayload = "wake"

// defaultBidirRelayPorts dùng cho pha 2 khi Join đổi vai thành Sender nếu RelayPorts chưa được đặt.
var defaultBidirRelayPorts = []string{"9009", "9010", "9011", "9012", "9013"}

// mergeResults gộp số liệu của pha 1 (Host->Join) và pha 2 (Join->Host).
func mergeResults(r1, r2 *Result) *Result {
	if r1 == nil && r2 == nil {
		return nil
	}
	if r1 == nil {
		cp := *r2
		cp.ReverseNeeded = false
		return &cp
	}
	if r2 == nil {
		cp := *r1
		cp.ReverseNeeded = false
		return &cp
	}
	out := &Result{
		DryRun:        r1.DryRun && r2.DryRun,
		Added:         r1.Added + r2.Added,
		Updated:       r1.Updated + r2.Updated,
		Touched:       r1.Touched + r2.Touched,
		Deleted:       r1.Deleted + r2.Deleted,
		Unchanged:     r1.Unchanged,
		Conflicts:     r1.Conflicts + r2.Conflicts,
		Bytes:         r1.Bytes + r2.Bytes,
		DeleteBlocked: r1.DeleteBlocked,
		DeletesHeld:   r1.DeletesHeld + r2.DeletesHeld,
	}
	if out.DeleteBlocked == "" {
		out.DeleteBlocked = r2.DeleteBlocked
	}
	if len(r1.Failures) > 0 || len(r2.Failures) > 0 {
		out.Failures = append(out.Failures, r1.Failures...)
		out.Failures = append(out.Failures, r2.Failures...)
	}
	return out
}

// saveDirState quét lại thư mục dir với filter và lưu SyncState nguyên tử.
func saveDirState(ctx context.Context, dir string, filter FilterSpec) (*SyncState, error) {
	m, err := ScanDir(ctx, dir, ScanOptions{Filter: NewFilter(filter)})
	if err != nil {
		return nil, err
	}
	st := StateFromManifest(m)
	if err := SaveState(dir, st); err != nil {
		return nil, err
	}
	return st, nil
}

// drainWatcher xả các sự kiện thay đổi đang chờ trong watcher (sau khi tự ghi file commit).
func drainWatcher(w *Watcher) {
	if w == nil {
		return
	}
	for {
		select {
		case <-w.Changes():
		default:
			return
		}
	}
}

// runBidirHost chạy đồng bộ 2 chiều phía Host (lượt đơn hoặc --watch).
func runBidirHost(ctx context.Context, o HostOptions) (*Result, error) {
	if o.Watch {
		return runSyncHostWatch(ctx, o)
	}
	dir, err := filepath.Abs(o.Dir)
	if err != nil {
		return nil, err
	}
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return nil, fmt.Errorf("%w: %s", ErrNotDirectory, dir)
	}
	lock, err := AcquireLock(dir)
	if err != nil {
		return nil, err
	}
	defer lock.Release()
	if removed, err := CleanOrphanStaging(dir); err != nil {
		report(o.Reporter, Event{Kind: EventWarning, Message: "could not remove old staging: " + err.Error()})
	} else if len(removed) > 0 {
		report(o.Reporter, Event{Kind: EventWarning, Message: fmt.Sprintf("removed %d interrupted staging folder(s)", len(removed))})
	}
	staging, err := NewStaging(dir)
	if err != nil {
		return nil, err
	}
	defer staging.Remove()
	root, err := receivefs.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	baseState, err := LoadState(dir)
	if err != nil {
		return nil, err
	}

	m, err := scanHostDir(ctx, dir, o.Filter, o.Reporter)
	if err != nil {
		return nil, err
	}
	reverseCode, err := codephrase.Generate()
	if err != nil {
		return nil, err
	}

	// Pha 1: Host (Sender) -> Join (Receiver).
	env := &hostEnv{ctx: ctx, dir: dir, m: m}
	session := NewSourceSession(m, env, Hello{
		Bidirectional: true,
		ReverseCode:   reverseCode,
	})
	ops := o.Croc
	ops.RelayPorts = slices.Clone(o.Croc.RelayPorts)
	ops.IsSender = true
	var hook croc.SyncHook = &crocHook{s: session}
	if hostTest.hook != nil {
		hook = hostTest.hook(&crocHook{s: session})
	}
	ops.SyncHook = hook
	client, err := newClient(ctx, ops)
	if err != nil {
		return nil, err
	}
	files, folders := sourceFileInfos(dir, m)
	if sendErr := client.Send(files, nil, folders); sendErr != nil {
		return session.Result(), sendErr
	}
	r1 := session.Result()
	if r1 == nil {
		return nil, errors.New("foldersync: destination finished without reporting a result")
	}

	// Pha 2 (nếu cần): Join (Sender) -> Host (Receiver) bằng reverseCode.
	var r2 *Result
	if r1.ReverseNeeded && !r1.DryRun {
		r2, err = runBidirReverseReceive(ctx, dir, root, staging, baseState, o, reverseCode)
		if err != nil {
			return mergeResults(r1, r2), err
		}
	}

	if !r1.DryRun {
		if _, err := saveDirState(ctx, dir, o.Filter); err != nil {
			report(o.Reporter, Event{Kind: EventWarning, Message: "could not save sync state: " + err.Error()})
		}
	}

	merged := mergeResults(r1, r2)
	report(o.Reporter, Event{Kind: EventResult, Result: merged})
	return merged, nil
}

// runBidirReverseReceive chạy pha 2 trên Host: đóng vai croc Receiver nhận các thay đổi
// từ Join về Host bằng reverseCode và commit nguyên tử vào dir.
func runBidirReverseReceive(
	ctx context.Context,
	dir string,
	root *receivefs.Root,
	staging *Staging,
	baseState *SyncState,
	o HostOptions,
	reverseCode string,
) (*Result, error) {
	joinOpts := JoinOptions{
		Dir: dir,
		Diff: DiffOptions{
			Bidirectional: true,
			BaseState:     baseState,
			SrcIsHost:     false,
			Delete:        true,
		},
		Decide: func(*Plan) (Decision, error) {
			return Decision{Proceed: true, ConfirmDeletes: true}, nil
		},
		Reporter: o.Reporter,
	}

	// Join có thể cần vài chục đến vài trăm ms để hoàn tất pha 1 và mở phòng pha 2 trên relay.
	// Thử kết nối lại ngắn hạn khi phòng chưa sẵn sàng thay vì thất bại ngay lập tức.
	deadline := time.Now().Add(15 * time.Second)
	for {
		if err := clearStagingContents(staging); err != nil {
			return nil, err
		}
		env := &joinEnv{ctx: ctx, dir: dir, root: root, staging: staging, o: joinOpts}
		session := NewDestSession(env, joinOpts.Diff, Hello{Bidirectional: true})
		hook := &crocHook{s: session}

		ops := o.Croc
		ops.RelayPorts = slices.Clone(o.Croc.RelayPorts)
		ops.IsSender = false
		ops.Transport = croc.TransportAuto
		ops.SharedSecret = reverseCode
		ops.RoomName = ""
		ops.ReceiveRoot = staging.Dir()
		ops.NoPrompt = true
		ops.Overwrite = true
		ops.Stdout = false
		ops.ShowQrCode = false
		ops.DisableClipboard = true
		ops.SendInstructions = nil
		ops.SyncHook = hook

		client, err := newClient(ctx, ops)
		if err != nil {
			return nil, err
		}
		err = client.Receive()
		if err == nil {
			r := session.Result()
			if r == nil {
				return nil, errors.New("foldersync: reverse transfer ended before the sync round finished")
			}
			return r, nil
		}
		if ctx.Err() != nil || isFatalWatchError(err) || time.Now().After(deadline) || !isRoomNotReadyErr(err) {
			return session.Result(), err
		}
		if !waitWatchBackoff(ctx, 150*time.Millisecond) {
			return nil, ctx.Err()
		}
	}
}

func isRoomNotReadyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "room not ready") ||
		strings.Contains(msg, "not ready") ||
		strings.Contains(msg, "could not get room")
}

// runBidirReverseSend chạy pha 2 trên Join: đóng vai croc Sender gửi các thay đổi
// từ Join về Host bằng reverseCode.
func runBidirReverseSend(
	ctx context.Context,
	dir string,
	filter FilterSpec,
	o JoinOptions,
	reverseCode string,
) (*Result, error) {
	m, err := ScanDir(ctx, dir, ScanOptions{Filter: NewFilter(filter)})
	if err != nil {
		return nil, err
	}
	env := &hostEnv{ctx: ctx, dir: dir, m: m}
	session := NewSourceSession(m, env, Hello{Bidirectional: true})
	hook := &crocHook{s: session}

	ops := o.Croc
	if len(ops.RelayPorts) == 0 {
		ops.RelayPorts = slices.Clone(defaultBidirRelayPorts)
	} else {
		ops.RelayPorts = slices.Clone(o.Croc.RelayPorts)
	}
	ops.IsSender = true
	ops.SharedSecret = reverseCode
	ops.RoomName = ""
	ops.ReceiveRoot = ""
	ops.ShowQrCode = false
	ops.DisableClipboard = true
	ops.SendInstructions = func(string, string) string { return "" }
	ops.SyncHook = hook

	client, err := newClient(ctx, ops)
	if err != nil {
		return nil, err
	}
	files, folders := sourceFileInfos(dir, m)
	if err := client.Send(files, nil, folders); err != nil {
		return session.Result(), err
	}
	r := session.Result()
	if r == nil {
		return nil, errors.New("foldersync: host finished reverse sync without reporting a result")
	}
	return r, nil
}
