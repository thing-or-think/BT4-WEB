package foldersync

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func waitForFileContent(t *testing.T, path, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		data, err := os.ReadFile(path)
		if err == nil && string(data) == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s == %q (last: %q, err=%v)", path, want, string(data), err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func waitForFileMissing(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		_, err := os.Stat(path)
		if os.IsNotExist(err) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s to be deleted (err=%v)", path, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestMasterMultipleSlavesSyncAndMirror(t *testing.T) {
	relay := startRelay(t)

	masterDir := t.TempDir()
	slave1Dir := t.TempDir()
	slave2Dir := t.TempDir()
	// slave3Dir does not exist yet: RunSyncSlave should create it automatically.
	slave3Dir := filepath.Join(t.TempDir(), "auto-created-slave3")

	if err := os.WriteFile(filepath.Join(masterDir, "a.txt"), []byte("hello-v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(masterDir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(masterDir, "sub", "b.txt"), []byte("nested-v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Pre-populate stale extra file on slave2 to verify mirror deletion.
	if err := os.WriteFile(filepath.Join(slave2Dir, "extra.txt"), []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	groupSecret := "master-group-secret-test"
	readyCh := make(chan struct{}, 1)

	var wg sync.WaitGroup
	masterErrCh := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		masterErrCh <- RunSyncMaster(ctx, MasterOptions{
			Dir:  masterDir,
			Croc: crocOptions(relay, groupSecret, true),
			WatchOptions: WatchOptions{
				Quiet:        100 * time.Millisecond,
				MaxWait:      300 * time.Millisecond,
				PollInterval: 300 * time.Millisecond,
			},
			Reporter: ReporterFunc(func(e Event) {
				if e.Kind == EventMasterReady {
					select {
					case readyCh <- struct{}{}:
					default:
					}
				}
			}),
		})
	}()

	select {
	case <-readyCh:
	case err := <-masterErrCh:
		t.Fatalf("master exited early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for master ready")
	}

	slaveDirs := []string{slave1Dir, slave2Dir, slave3Dir}
	for i, sdir := range slaveDirs {
		wg.Add(1)
		go func(idx int, dir string) {
			defer wg.Done()
			_, err := RunSyncSlave(ctx, SlaveOptions{
				Dir:  dir,
				Croc: crocOptions(relay, groupSecret, false),
			})
			if err != nil && ctx.Err() == nil {
				t.Errorf("slave %d failed: %v", idx+1, err)
			}
		}(i, sdir)
	}

	// Verify all 3 slaves initially mirror masterDir.
	for _, sdir := range slaveDirs {
		waitForFileContent(t, filepath.Join(sdir, "a.txt"), "hello-v1", 15*time.Second)
		waitForFileContent(t, filepath.Join(sdir, "sub", "b.txt"), "nested-v1", 15*time.Second)
	}
	waitForFileMissing(t, filepath.Join(slave2Dir, "extra.txt"), 15*time.Second)

	// Mutate masterDir: modify a.txt, add c.txt, delete sub/b.txt.
	if err := os.WriteFile(filepath.Join(masterDir, "a.txt"), []byte("hello-v2-updated"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(masterDir, "c.txt"), []byte("brand-new"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(masterDir, "sub", "b.txt")); err != nil {
		t.Fatal(err)
	}

	// Verify all 3 slaves automatically mirror every mutation.
	for _, sdir := range slaveDirs {
		waitForFileContent(t, filepath.Join(sdir, "a.txt"), "hello-v2-updated", 15*time.Second)
		waitForFileContent(t, filepath.Join(sdir, "c.txt"), "brand-new", 15*time.Second)
		waitForFileMissing(t, filepath.Join(sdir, "sub", "b.txt"), 15*time.Second)
	}

	cancel()
	wg.Wait()
	if err := <-masterErrCh; err != nil {
		t.Fatalf("master returned error on cancel: %v", err)
	}
}
