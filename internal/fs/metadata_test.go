package fs

import (
	"bytes"
	"context"
	"errors"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	goFs "github.com/hanwen/go-fuse/v2/fs"

	"baidudisklink/internal/baidu"
	"baidudisklink/internal/remote"
	"baidudisklink/internal/store"
)

// slowListClient：List 阻塞到 release 关闭，并统计调用次数。
type slowListClient struct {
	listErrorClient
	calls   atomic.Int64
	release chan struct{}
	entries []baidu.RemoteEntry
}

func (c *slowListClient) List(string) ([]baidu.RemoteEntry, error) {
	c.calls.Add(1)
	<-c.release
	return c.entries, nil
}

func seedLoadedDir(t *testing.T, dbStore *store.Store, expiresAt int64) store.Entry {
	t.Helper()
	if err := dbStore.EnsureRoot(); err != nil {
		t.Fatal(err)
	}
	dir := store.Entry{FSID: "1", Parent: "0", Path: "/movies", Name: "movies", IsDir: true, ExpiresAt: expiresAt}
	if err := dbStore.UpsertEntry(dir); err != nil {
		t.Fatal(err)
	}
	if err := dbStore.UpsertEntry(store.Entry{FSID: "2", Parent: "1", Path: "/movies/a.mkv", Name: "a.mkv", Size: 10}); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestStaleDirectoryFallsBackToCachedChildrenWhenRefreshIsSlow(t *testing.T) {
	dbStore, err := store.Open(testDB(t))
	if err != nil {
		t.Fatal(err)
	}
	dir := seedLoadedDir(t, dbStore, time.Now().Add(-time.Minute).Unix())
	client := &slowListClient{release: make(chan struct{})}
	defer close(client.release)
	fs := NewFilesystem(dbStore, remote.NewReader(client), nil, "/")
	fs.staleWait = 100 * time.Millisecond
	node := &entryNode{Filesystem: fs, entry: dir}

	started := time.Now()
	stream, errno := node.Readdir(context.Background())
	if errno != 0 {
		t.Fatalf("unexpected errno %v", errno)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("stale directory read blocked too long: %s", elapsed)
	}
	var names []string
	for stream.HasNext() {
		entry, errno := stream.Next()
		if errno != 0 {
			t.Fatalf("unexpected next errno %v", errno)
		}
		names = append(names, entry.Name)
	}
	stream.Close()
	if len(names) != 1 || names[0] != "a.mkv" {
		t.Fatalf("expected cached children while refresh is slow, got %v", names)
	}
	deadline := time.Now().Add(time.Second)
	for client.calls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if client.calls.Load() != 1 {
		t.Fatalf("expected one background refresh, got %d", client.calls.Load())
	}
}

// 过期目录首次访问会短暂等待刷新，刷新完成后即可拿到新增条目（Emby 一次扫描就能看到新文件）。
func TestStaleDirectoryWaitsForRefreshBeforeReturning(t *testing.T) {
	dbStore, err := store.Open(testDB(t))
	if err != nil {
		t.Fatal(err)
	}
	dir := seedLoadedDir(t, dbStore, time.Now().Add(-time.Minute).Unix())
	client := &slowListClient{
		release: make(chan struct{}),
		entries: []baidu.RemoteEntry{{FSID: "3", ServerName: "new.mkv", Path: "/movies/new.mkv", Size: 5}},
	}
	fs := NewFilesystem(dbStore, remote.NewReader(client), nil, "/")
	fs.staleWait = time.Second
	node := &entryNode{Filesystem: fs, entry: dir}
	go func() {
		time.Sleep(50 * time.Millisecond)
		close(client.release)
	}()

	stream, errno := node.Readdir(context.Background())
	if errno != 0 {
		t.Fatalf("unexpected errno %v", errno)
	}
	var names []string
	for stream.HasNext() {
		entry, errno := stream.Next()
		if errno != 0 {
			t.Fatalf("unexpected next errno %v", errno)
		}
		names = append(names, entry.Name)
	}
	stream.Close()
	if len(names) != 1 || names[0] != "new.mkv" {
		t.Fatalf("expected refreshed children, got %v", names)
	}
}

func TestConcurrentLoadsOfSameDirectoryAreCoalesced(t *testing.T) {
	dbStore, err := store.Open(testDB(t))
	if err != nil {
		t.Fatal(err)
	}
	dir := seedLoadedDir(t, dbStore, 0)
	client := &slowListClient{release: make(chan struct{})}
	fs := NewFilesystem(dbStore, remote.NewReader(client), nil, "/")
	node := &entryNode{Filesystem: fs, entry: dir}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = node.Readdir(context.Background())
		}()
	}
	deadline := time.Now().Add(time.Second)
	for client.calls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	close(client.release)
	wg.Wait()
	if client.calls.Load() != 1 {
		t.Fatalf("expected a single List call, got %d", client.calls.Load())
	}
}

func TestParentRefreshPreservesLoadedChildDirectoryExpiry(t *testing.T) {
	dbStore, err := store.Open(testDB(t))
	if err != nil {
		t.Fatal(err)
	}
	expiresAt := time.Now().Add(time.Hour).Unix()
	seedLoadedDir(t, dbStore, expiresAt)
	fs := NewFilesystem(dbStore, remote.NewReader(&baidu.StaticClient{Entries: map[string][]baidu.RemoteEntry{
		"/": {{FSID: "1", ServerName: "movies", Path: "/movies", IsDir: true}},
	}}), nil, "/")
	if err := fs.refreshRoot(context.Background()); err != nil {
		t.Fatal(err)
	}
	got, err := dbStore.GetByPath("/movies")
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || got.ExpiresAt != expiresAt {
		t.Fatalf("child directory freshness lost after parent refresh: %#v", got)
	}
}

func TestLookupFindsChildByIndexedQuery(t *testing.T) {
	dbStore, err := store.Open(testDB(t))
	if err != nil {
		t.Fatal(err)
	}
	dir := seedLoadedDir(t, dbStore, time.Now().Add(time.Hour).Unix())
	fs := NewFilesystem(dbStore, remote.NewReader(&baidu.StaticClient{}), nil, "/")
	node := &entryNode{Filesystem: fs, entry: dir}
	if _, errno := node.Lookup(context.Background(), "missing.mkv", nil); errno != syscall.ENOENT {
		t.Fatalf("expected ENOENT, got %v", errno)
	}
	child, err := dbStore.GetChild("1", "a.mkv")
	if err != nil || child == nil || child.Path != "/movies/a.mkv" {
		t.Fatalf("unexpected child: %#v err=%v", child, err)
	}
}

func TestStableAttrIsDerivedFromMetadata(t *testing.T) {
	file := store.Entry{FSID: "12345", Path: "/a/b.mkv", Size: 100, MTM: 7}
	first := stableAttrFor(file)
	if first != stableAttrFor(file) {
		t.Fatal("same metadata must yield the same inode identity")
	}
	if first.Ino <= 1 || first.Reserved() {
		t.Fatalf("inode must not be reserved: %#v", first)
	}
	changed := file
	changed.Size = 200
	if stableAttrFor(changed) == first {
		t.Fatal("changed content must yield a new inode generation")
	}
	var _ goFs.StableAttr = first
}

// 网盘改名不会改变 fsid，但路径变了：必须得到不同的 inode，
// 否则 go-fuse 会复用记录着旧路径的旧节点。
func TestStableAttrChangesWhenPathChangesWithSameFSID(t *testing.T) {
	oldDir := store.Entry{FSID: "50", Path: "/Videos/洛奇1（1976）内嵌简英双语字幕 1080P", IsDir: true}
	newDir := store.Entry{FSID: "50", Path: "/Videos/洛奇1", IsDir: true}
	if stableAttrFor(oldDir).Ino == stableAttrFor(newDir).Ino {
		t.Fatal("renamed directory must not share an inode with its old name")
	}
}

func TestNegativeCacheIsInitializedForConcurrentUse(t *testing.T) {
	dbStore, err := store.Open(testDB(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := dbStore.EnsureRoot(); err != nil {
		t.Fatal(err)
	}
	fs := NewFilesystem(dbStore, remote.NewReader(&baidu.StaticClient{}), nil, "/")
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fs.markMissing("/x")
		}()
	}
	wg.Wait()
	if !fs.negative.IsMissing("/x") {
		t.Fatal("expected path to be marked missing")
	}
}

func TestDirModeGrantsWriteOnlyWhenDeleteEnabled(t *testing.T) {
	grouped := NewFilesystem(nil, nil, []uint32{101}, "/")
	if got := grouped.dirMode(); got != 0750 {
		t.Fatalf("grouped read-only dir mode = %o", got)
	}
	grouped.SetDeleteEnabled(true)
	if got := grouped.dirMode(); got != 0770 {
		t.Fatalf("grouped delete-enabled dir mode = %o", got)
	}
	open := NewFilesystem(nil, nil, nil, "/")
	if got := open.dirMode(); got != 0755 {
		t.Fatalf("default dir mode = %o", got)
	}
}

// EIO 不能静默：日志里必须能看到操作、路径、fsid 和原因，方便排查。
func TestEIOFailuresAreLoggedWithPathAndCause(t *testing.T) {
	var output bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&output)
	defer log.SetOutput(previous)

	dbStore, err := store.Open(testDB(t))
	if err != nil {
		t.Fatal(err)
	}
	dir := seedLoadedDir(t, dbStore, 0)
	client := &listErrorClient{err: errors.New("baidu list failed: code=-9")}
	fs := NewFilesystem(dbStore, remote.NewReader(client), nil, "/")
	node := &entryNode{Filesystem: fs, entry: dir}

	if _, errno := node.Readdir(context.Background()); errno != syscall.EIO {
		t.Fatalf("expected EIO, got %v", errno)
	}
	if _, errno := node.Lookup(context.Background(), "a.mkv", nil); errno != syscall.EIO {
		t.Fatalf("expected EIO, got %v", errno)
	}
	logged := output.String()
	for _, want := range []string{"fuse readdir failed", "fuse lookup a.mkv failed", `path="/movies"`, `fsid="1"`, "code=-9"} {
		if !strings.Contains(logged, want) {
			t.Fatalf("log missing %q:\n%s", want, logged)
		}
	}
}
