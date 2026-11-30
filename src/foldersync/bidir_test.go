package foldersync

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/receivefs"
)

func TestSaveLoadState(t *testing.T) {
	dir := t.TempDir()

	// Chưa có tệp state -> trả SyncState rỗng không lỗi.
	st, err := LoadState(dir)
	if err != nil {
		t.Fatalf("LoadState empty: %v", err)
	}
	if len(st.Entries) != 0 {
		t.Fatalf("expected 0 entries, got %d", len(st.Entries))
	}

	writeTestFile(t, filepath.Join(dir, "a.txt"), "hello")
	m, err := ScanDir(context.Background(), dir, ScanOptions{})
	if err != nil {
		t.Fatalf("ScanDir: %v", err)
	}
	want := StateFromManifest(m)
	if err := SaveState(dir, want); err != nil {
		t.Fatalf("SaveState: %v", err)
	}

	got, err := LoadState(dir)
	if err != nil {
		t.Fatalf("LoadState saved: %v", err)
	}
	item, ok := got.Lookup("a.txt")
	if !ok || item.Size != 5 {
		t.Fatalf("Lookup a.txt = (%v, %v), want size 5", item, ok)
	}

	// Scanner phải bỏ qua tệp StateFileName (.croc-sync-tmp-state.json).
	m2, err := ScanDir(context.Background(), dir, ScanOptions{})
	if err != nil {
		t.Fatalf("ScanDir after SaveState: %v", err)
	}
	if len(m2.Entries) != 1 || m2.Entries[0].Path != "a.txt" {
		t.Fatalf("unexpected entries after SaveState: %+v", m2.Entries)
	}
}

func TestCompareBidirectional(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Second)
	t2 := t0.Add(20 * time.Second)

	file := func(p string, size int64, mt time.Time) Entry {
		return Entry{Path: p, DiskPath: p, Size: size, ModTime: mt, Mode: 0o644, Kind: receivefs.KindFile}
	}

	t.Run("first sync without base uses newest-wins and keeps dst-only", func(t *testing.T) {
		src := &Manifest{
			Complete: true,
			Entries: []Entry{
				file("host-only.txt", 10, t0),
				file("host-newer.txt", 12, t2),
				file("join-newer.txt", 10, t1),
				file("tie.txt", 11, t1),
			},
		}
		dst := &Manifest{
			Complete: true,
			Entries: []Entry{
				file("join-only.txt", 20, t0),
				file("host-newer.txt", 10, t1),
				file("join-newer.txt", 15, t2),
				file("tie.txt", 13, t1),
			},
		}
		src.Sort()
		dst.Sort()

		plan, needHash, rev, err := CompareBidirectional(src, dst, NewSyncState(), DiffOptions{Bidirectional: true, SrcIsHost: true}, true)
		if err != nil || len(needHash) != 0 {
			t.Fatalf("CompareBidirectional: err=%v needHash=%v", err, needHash)
		}
		if !rev {
			t.Fatalf("expected reverseNeeded=true")
		}
		if len(plan.Delete) != 0 {
			t.Fatalf("expected no deletes on first sync, got %+v", plan.Delete)
		}
		if len(plan.Add) != 1 || plan.Add[0].Path != "host-only.txt" {
			t.Fatalf("unexpected Add: %+v", plan.Add)
		}
		// host-newer.txt and tie.txt (Host wins tie) should update dst; join-newer.txt should be skipped.
		var updated []string
		for _, c := range plan.Update {
			updated = append(updated, c.Path)
		}
		if len(updated) != 2 || updated[0] != "host-newer.txt" || updated[1] != "tie.txt" {
			t.Fatalf("unexpected Update: %v", updated)
		}
	})

	t.Run("subsequent sync propagates deletes and resolves modify-vs-delete", func(t *testing.T) {
		base := NewSyncState()
		for _, p := range []string{"del-by-host.txt", "del-by-join.txt", "mod-host-del-join.txt", "del-host-mod-join.txt"} {
			base.Entries[p] = StateItem{Path: p, Size: 10, ModTime: t0, Mode: 0o644, Kind: receivefs.KindFile}
		}

		src := &Manifest{
			Complete: true,
			Entries: []Entry{
				file("del-by-join.txt", 10, t0),       // unchanged on host, deleted on join -> reverseNeeded
				file("mod-host-del-join.txt", 25, t1), // modified on host, deleted on join -> Add to join
			},
		}
		dst := &Manifest{
			Complete: true,
			Entries: []Entry{
				file("del-by-host.txt", 10, t0),       // unchanged on join, deleted on host -> Delete on join
				file("del-host-mod-join.txt", 30, t1), // modified on join, deleted on host -> keep + reverseNeeded
			},
		}
		src.Sort()
		dst.Sort()

		plan, needHash, rev, err := CompareBidirectional(src, dst, base, DiffOptions{Bidirectional: true, SrcIsHost: true}, true)
		if err != nil || len(needHash) != 0 {
			t.Fatalf("CompareBidirectional: err=%v needHash=%v", err, needHash)
		}
		if !rev {
			t.Fatalf("expected reverseNeeded=true")
		}
		if len(plan.Add) != 1 || plan.Add[0].Path != "mod-host-del-join.txt" {
			t.Fatalf("unexpected Add: %+v", plan.Add)
		}
		if len(plan.Delete) != 1 || plan.Delete[0].Path != "del-by-host.txt" {
			t.Fatalf("unexpected Delete: %+v", plan.Delete)
		}
	})
}

func runBidirRound(t *testing.T, r testRelay, hostDir, joinDir string) roundResult {
	t.Helper()
	secret := fmt.Sprintf("%d-folder-sync-bidir", 8000+roomCounter.Add(1))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	var out roundResult
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		out.host, out.hostErr = RunSyncHost(ctx, HostOptions{
			Dir:           hostDir,
			Croc:          crocOptions(r, secret, true),
			Bidirectional: true,
		})
	}()
	go func() {
		defer wg.Done()
		time.Sleep(100 * time.Millisecond)
		jOps := crocOptions(r, secret, false)
		jOps.RelayPorts = append([]string(nil), r.ports...)
		out.join, out.joinErr = RunSyncJoin(ctx, JoinOptions{
			Dir:  joinDir,
			Croc: jOps,
			Decide: func(*Plan) (Decision, error) {
				return Decision{Proceed: true, ConfirmDeletes: true}, nil
			},
		})
		if out.joinErr != nil {
			t.Logf("join returned early with error: %v", out.joinErr)
			cancel()
		}
	}()
	wg.Wait()
	return out
}

func TestBidirectionalOneShot(t *testing.T) {
	r := startRelay(t)
	hostDir := t.TempDir()
	joinDir := t.TempDir()

	tOld := time.Now().Add(-2 * time.Minute).Truncate(time.Second)
	tNew := time.Now().Add(-10 * time.Second).Truncate(time.Second)

	writeTestFile(t, filepath.Join(hostDir, "from-host.txt"), "hello from host")
	writeTestFile(t, filepath.Join(hostDir, "conflict.txt"), "older host version")
	writeTestFile(t, filepath.Join(hostDir, "shared.txt"), "same content")
	if err := os.Chtimes(filepath.Join(hostDir, "conflict.txt"), tOld, tOld); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(filepath.Join(hostDir, "shared.txt"), tOld, tOld); err != nil {
		t.Fatal(err)
	}

	writeTestFile(t, filepath.Join(joinDir, "from-join.txt"), "hello from join")
	writeTestFile(t, filepath.Join(joinDir, "conflict.txt"), "newer join version!!")
	writeTestFile(t, filepath.Join(joinDir, "shared.txt"), "same content")
	if err := os.Chtimes(filepath.Join(joinDir, "conflict.txt"), tNew, tNew); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(filepath.Join(joinDir, "shared.txt"), tOld, tOld); err != nil {
		t.Fatal(err)
	}

	// Lượt 1: hội tụ cả 2 phía + newest-wins trên conflict.txt.
	res1 := runBidirRound(t, r, hostDir, joinDir)
	if res1.hostErr != nil || res1.joinErr != nil {
		t.Fatalf("round 1 failed: hostErr=%v joinErr=%v", res1.hostErr, res1.joinErr)
	}
	assertFileContent(t, filepath.Join(joinDir, "from-host.txt"), "hello from host")
	assertFileContent(t, filepath.Join(hostDir, "from-join.txt"), "hello from join")
	assertFileContent(t, filepath.Join(hostDir, "conflict.txt"), "newer join version!!")
	assertFileContent(t, filepath.Join(joinDir, "conflict.txt"), "newer join version!!")

	// Lượt 2: xóa 2 chiều + sửa file ở máy Join.
	if err := os.Remove(filepath.Join(joinDir, "from-host.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(hostDir, "from-join.txt")); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(joinDir, "shared.txt"), "updated on destination")

	res2 := runBidirRound(t, r, hostDir, joinDir)
	if res2.hostErr != nil || res2.joinErr != nil {
		t.Fatalf("round 2 failed: hostErr=%v joinErr=%v", res2.hostErr, res2.joinErr)
	}
	if _, err := os.Stat(filepath.Join(hostDir, "from-host.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected from-host.txt deleted on host, stat err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(joinDir, "from-join.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected from-join.txt deleted on join, stat err=%v", err)
	}
	assertFileContent(t, filepath.Join(hostDir, "shared.txt"), "updated on destination")
	assertFileContent(t, filepath.Join(joinDir, "shared.txt"), "updated on destination")
}

func TestBidirectionalWatch(t *testing.T) {
	r := startRelay(t)
	hostDir := t.TempDir()
	joinDir := t.TempDir()

	writeTestFile(t, filepath.Join(hostDir, "init.txt"), "v1")

	secret := fmt.Sprintf("%d-folder-sync-bidir-watch", 8500+roomCounter.Add(1))
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	wOpts := WatchOptions{Quiet: 80 * time.Millisecond, MaxWait: 250 * time.Millisecond}
	var hostErr, joinErr error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, hostErr = RunSyncHost(ctx, HostOptions{
			Dir:           hostDir,
			Croc:          crocOptions(r, secret, true),
			Watch:         true,
			WatchOptions:  wOpts,
			Bidirectional: true,
		})
	}()
	go func() {
		defer wg.Done()
		time.Sleep(100 * time.Millisecond)
		jOps := crocOptions(r, secret, false)
		jOps.RelayPorts = append([]string(nil), r.ports...)
		_, joinErr = RunSyncJoin(ctx, JoinOptions{
			Dir:          joinDir,
			Croc:         jOps,
			WatchOptions: wOpts,
			Decide: func(*Plan) (Decision, error) {
				return Decision{Proceed: true, ConfirmDeletes: true}, nil
			},
		})
	}()

	waitForFile := func(path, want string) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			b, err := os.ReadFile(path)
			if err == nil && string(b) == want {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		b, err := os.ReadFile(path)
		t.Fatalf("timed out waiting for %s == %q (got %q, err=%v)", path, want, string(b), err)
	}
	waitForAbsent := func(path string) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(path); os.IsNotExist(err) {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %s to be deleted", path)
	}

	// 1. Lượt đầu: init.txt từ Host -> Join.
	waitForFile(filepath.Join(joinDir, "init.txt"), "v1")

	// 2. Tạo/sửa file trên máy Đích (Join) -> tự đẩy ngược về máy Nguồn (Host).
	writeTestFile(t, filepath.Join(joinDir, "from-dest.txt"), "created on dest")
	waitForFile(filepath.Join(hostDir, "from-dest.txt"), "created on dest")

	// 3. Tạo file mới trên máy Nguồn (Host) -> tự đẩy sang máy Đích (Join).
	writeTestFile(t, filepath.Join(hostDir, "from-host-2.txt"), "created on host")
	waitForFile(filepath.Join(joinDir, "from-host-2.txt"), "created on host")

	// 4. Xóa file trên máy Đích (Join) -> tự xóa trên máy Nguồn (Host).
	if err := os.Remove(filepath.Join(joinDir, "from-host-2.txt")); err != nil {
		t.Fatal(err)
	}
	waitForAbsent(filepath.Join(hostDir, "from-host-2.txt"))

	cancel()
	wg.Wait()
	if hostErr != nil {
		t.Fatalf("host watch error: %v", hostErr)
	}
	if joinErr != nil {
		t.Fatalf("join watch error: %v", joinErr)
	}
}

func TestBidirectionalModifyBothSides(t *testing.T) {
	r := startRelay(t)
	hostDir := t.TempDir()
	joinDir := t.TempDir()

	writeTestFile(t, filepath.Join(hostDir, "doc.txt"), "aaaa")

	secret := fmt.Sprintf("%d-folder-sync-bidir-mod", 8700+roomCounter.Add(1))
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	wOpts := WatchOptions{Quiet: 80 * time.Millisecond, MaxWait: 250 * time.Millisecond}
	var hostErr, joinErr error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, hostErr = RunSyncHost(ctx, HostOptions{
			Dir:           hostDir,
			Croc:          crocOptions(r, secret, true),
			Watch:         true,
			WatchOptions:  wOpts,
			Bidirectional: true,
		})
	}()
	go func() {
		defer wg.Done()
		time.Sleep(100 * time.Millisecond)
		jOps := crocOptions(r, secret, false)
		jOps.RelayPorts = append([]string(nil), r.ports...)
		_, joinErr = RunSyncJoin(ctx, JoinOptions{
			Dir:          joinDir,
			Croc:         jOps,
			WatchOptions: wOpts,
			Decide: func(*Plan) (Decision, error) {
				return Decision{Proceed: true, ConfirmDeletes: true}, nil
			},
		})
	}()

	waitForFile := func(path, want string) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			b, err := os.ReadFile(path)
			if err == nil && string(b) == want {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		b, err := os.ReadFile(path)
		t.Fatalf("timed out waiting for %s == %q (got %q, err=%v)", path, want, string(b), err)
	}

	// 1. Khởi tạo: "aaaa" từ Host -> Join.
	waitForFile(filepath.Join(joinDir, "doc.txt"), "aaaa")

	// 2. Sửa file cùng kích thước trên Join ("aaaa" -> "bbbb") -> phải đồng bộ về Host.
	time.Sleep(20 * time.Millisecond)
	writeTestFile(t, filepath.Join(joinDir, "doc.txt"), "bbbb")
	waitForFile(filepath.Join(hostDir, "doc.txt"), "bbbb")

	// 3. Sửa file cùng kích thước trên Host ("bbbb" -> "cccc") -> phải đồng bộ sang Join.
	time.Sleep(20 * time.Millisecond)
	writeTestFile(t, filepath.Join(hostDir, "doc.txt"), "cccc")
	waitForFile(filepath.Join(joinDir, "doc.txt"), "cccc")

	// 4. Sửa file khác kích thước trên Join ("cccc" -> "edited-longer-on-join") -> đồng bộ về Host.
	time.Sleep(20 * time.Millisecond)
	writeTestFile(t, filepath.Join(joinDir, "doc.txt"), "edited-longer-on-join")
	waitForFile(filepath.Join(hostDir, "doc.txt"), "edited-longer-on-join")

	// 5. Sửa file khác kích thước trên Host ("edited-longer-on-join" -> "short-host") -> đồng bộ sang Join.
	time.Sleep(20 * time.Millisecond)
	writeTestFile(t, filepath.Join(hostDir, "doc.txt"), "short-host")
	waitForFile(filepath.Join(joinDir, "doc.txt"), "short-host")

	cancel()
	wg.Wait()
	if hostErr != nil {
		t.Fatalf("host watch error: %v", hostErr)
	}
	if joinErr != nil {
		t.Fatalf("join watch error: %v", joinErr)
	}
}

func writeTestFile(t *testing.T, p, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", p, err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
}

func assertFileContent(t *testing.T, p, want string) {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	if string(b) != want {
		t.Fatalf("%s = %q, want %q", p, string(b), want)
	}
}
