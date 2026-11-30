/*
Copyright 2012 Google Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Tests for groupcache.

package groupcache

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand"
	"reflect"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/golang/protobuf/proto"

	pb "github.com/golang/groupcache/groupcachepb"
	testpb "github.com/golang/groupcache/testpb"
)

var (
	once                    sync.Once
	stringGroup, protoGroup Getter

	stringc = make(chan string)

	dummyCtx = context.TODO()

	// cacheFills is the number of times stringGroup or
	// protoGroup's Getter have been called. Read using the
	// cacheFills function.
	cacheFills AtomicInt
)

const (
	stringGroupName = "string-group"
	protoGroupName  = "proto-group"
	testMessageType = "google3/net/groupcache/go/test_proto.TestMessage"
	fromChan        = "from-chan"
	cacheSize       = 1 << 20
)

func testSetup() {
	stringGroup = NewGroup(stringGroupName, cacheSize, GetterFunc(func(_ context.Context, key string, dest Sink) error {
		if key == fromChan {
			key = <-stringc
		}
		cacheFills.Add(1)
		return dest.SetString("ECHO:" + key)
	}))

	protoGroup = NewGroup(protoGroupName, cacheSize, GetterFunc(func(_ context.Context, key string, dest Sink) error {
		if key == fromChan {
			key = <-stringc
		}
		cacheFills.Add(1)
		return dest.SetProto(&testpb.TestMessage{
			Name: proto.String("ECHO:" + key),
			City: proto.String("SOME-CITY"),
		})
	}))
}

// TestGetDupSuppressString tests that a Getter's Get method is only called once with two
// outstanding callers.  This is the string variant.
func TestGetDupSuppressString(t *testing.T) {
	once.Do(testSetup)
	// Start two getters. The first should block (waiting reading
	// from stringc) and the second should latch on to the first
	// one.
	resc := make(chan string, 2)
	for i := 0; i < 2; i++ {
		go func() {
			var s string
			if err := stringGroup.Get(dummyCtx, fromChan, StringSink(&s)); err != nil {
				resc <- "ERROR:" + err.Error()
				return
			}
			resc <- s
		}()
	}

	// Wait a bit so both goroutines get merged together via
	// singleflight.
	// TODO(bradfitz): decide whether there are any non-offensive
	// debug/test hooks that could be added to singleflight to
	// make a sleep here unnecessary.
	time.Sleep(250 * time.Millisecond)

	// Unblock the first getter, which should unblock the second
	// as well.
	stringc <- "foo"

	for i := 0; i < 2; i++ {
		select {
		case v := <-resc:
			if v != "ECHO:foo" {
				t.Errorf("got %q; want %q", v, "ECHO:foo")
			}
		case <-time.After(5 * time.Second):
			t.Errorf("timeout waiting on getter #%d of 2", i+1)
		}
	}
}

// TestGetDupSuppressProto tests that a Getter's Get method is only called once with two
// outstanding callers.  This is the proto variant.
func TestGetDupSuppressProto(t *testing.T) {
	once.Do(testSetup)
	// Start two getters. The first should block (waiting reading
	// from stringc) and the second should latch on to the first
	// one.
	resc := make(chan *testpb.TestMessage, 2)
	for i := 0; i < 2; i++ {
		go func() {
			tm := new(testpb.TestMessage)
			if err := protoGroup.Get(dummyCtx, fromChan, ProtoSink(tm)); err != nil {
				tm.Name = proto.String("ERROR:" + err.Error())
			}
			resc <- tm
		}()
	}

	// Wait a bit so both goroutines get merged together via
	// singleflight.
	// TODO(bradfitz): decide whether there are any non-offensive
	// debug/test hooks that could be added to singleflight to
	// make a sleep here unnecessary.
	time.Sleep(250 * time.Millisecond)

	// Unblock the first getter, which should unblock the second
	// as well.
	stringc <- "Fluffy"
	want := &testpb.TestMessage{
		Name: proto.String("ECHO:Fluffy"),
		City: proto.String("SOME-CITY"),
	}
	for i := 0; i < 2; i++ {
		select {
		case v := <-resc:
			if !reflect.DeepEqual(v, want) {
				t.Errorf(" Got: %v\nWant: %v", proto.CompactTextString(v), proto.CompactTextString(want))
			}
		case <-time.After(5 * time.Second):
			t.Errorf("timeout waiting on getter #%d of 2", i+1)
		}
	}
}

func countFills(f func()) int64 {
	fills0 := cacheFills.Get()
	f()
	return cacheFills.Get() - fills0
}

func TestCaching(t *testing.T) {
	once.Do(testSetup)
	fills := countFills(func() {
		for i := 0; i < 10; i++ {
			var s string
			if err := stringGroup.Get(dummyCtx, "TestCaching-key", StringSink(&s)); err != nil {
				t.Fatal(err)
			}
		}
	})
	if fills != 1 {
		t.Errorf("expected 1 cache fill; got %d", fills)
	}
}

func TestCacheEviction(t *testing.T) {
	once.Do(testSetup)
	testKey := "TestCacheEviction-key"
	getTestKey := func() {
		var res string
		for i := 0; i < 10; i++ {
			if err := stringGroup.Get(dummyCtx, testKey, StringSink(&res)); err != nil {
				t.Fatal(err)
			}
		}
	}
	fills := countFills(getTestKey)
	if fills != 1 {
		t.Fatalf("expected 1 cache fill; got %d", fills)
	}

	g := stringGroup.(*Group)
	evict0 := g.mainCache.nevict

	// Trash the cache with other keys.
	var bytesFlooded int64
	// cacheSize/len(testKey) is approximate
	for bytesFlooded < cacheSize+1024 {
		var res string
		key := fmt.Sprintf("dummy-key-%d", bytesFlooded)
		stringGroup.Get(dummyCtx, key, StringSink(&res))
		bytesFlooded += int64(len(key) + len(res))
	}
	evicts := g.mainCache.nevict - evict0
	if evicts <= 0 {
		t.Errorf("evicts = %v; want more than 0", evicts)
	}

	// Test that the key is gone.
	fills = countFills(getTestKey)
	if fills != 1 {
		t.Fatalf("expected 1 cache fill after cache trashing; got %d", fills)
	}
}

type fakePeer struct {
	hits int
	fail bool
}

func (p *fakePeer) Get(_ context.Context, in *pb.GetRequest, out *pb.GetResponse) error {
	p.hits++
	if p.fail {
		return errors.New("simulated error from peer")
	}
	out.Value = []byte("got:" + in.GetKey())
	return nil
}

type fakePeers []ProtoGetter

func (p fakePeers) PickPeer(key string) (peer ProtoGetter, ok bool) {
	if len(p) == 0 {
		return
	}
	n := crc32.Checksum([]byte(key), crc32.IEEETable) % uint32(len(p))
	return p[n], p[n] != nil
}

// swappablePeers is a PeerPicker whose ring can be replaced under a
// lock, mirroring how HTTPPool.Set swaps the ring in production.
type swappablePeers struct {
	mu sync.RWMutex
	p  fakePeers
}

func (s *swappablePeers) PickPeer(key string) (ProtoGetter, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.p.PickPeer(key)
}

func (s *swappablePeers) Set(p fakePeers) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.p = p
}

// TestOwnershipFlip grows the cluster from 5 nodes to 6 and verifies
// that cached entries are re-validated against the new ring: keys that
// moved away are purged from mainCache and re-fetched from their new
// owner, keys that became ours are purged from hotCache and loaded
// locally, keys that stayed ours are kept, and the two caches never
// exceed cacheBytes.
func TestOwnershipFlip(t *testing.T) {
	peer0 := &fakePeer{}
	peer1 := &fakePeer{}
	peer2 := &fakePeer{}
	peer3 := &fakePeer{}
	oldRing := fakePeers([]ProtoGetter{peer0, peer1, peer2, peer3, nil})
	picker := &swappablePeers{p: oldRing}

	localHits := 0
	getter := func(_ context.Context, key string, dest Sink) error {
		localHits++
		return dest.SetString("got:" + key)
	}
	const testCacheSize = 1 << 20
	g := newGroup("TestOwnershipFlip-group", testCacheSize, GetterFunc(getter), picker)
	g.rand = rand.New(rand.NewSource(789))

	const n = 300
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%d", i)
	}
	getAll := func() {
		t.Helper()
		for _, key := range keys {
			var s string
			if err := g.Get(dummyCtx, key, StringSink(&s)); err != nil {
				t.Fatalf("Get(%q): %v", key, err)
			}
			if want := "got:" + key; s != want {
				t.Fatalf("Get(%q) = %q; want %q", key, s, want)
			}
		}
	}
	owns := func(p PeerPicker, key string) bool {
		_, remote := p.PickPeer(key)
		return !remote
	}
	checkQuota := func() {
		t.Helper()
		mainBytes := g.CacheStats(MainCache).Bytes
		hotBytes := g.CacheStats(HotCache).Bytes
		if mainBytes+hotBytes > testCacheSize {
			t.Errorf("mainCache+hotCache = %d+%d bytes; exceeds cacheBytes %d", mainBytes, hotBytes, testCacheSize)
		}
	}

	getAll()
	checkQuota()

	// Record where each key lives under the 5-node ring.
	wasHot := make(map[string]bool)
	for _, key := range keys {
		_, inMain := g.mainCache.get(key)
		_, wasHot[key] = g.hotCache.get(key)
		if owns(oldRing, key) != inMain {
			t.Fatalf("key %q: owned=%v but inMain=%v before flip", key, owns(oldRing, key), inMain)
		}
	}

	// Grow the cluster from 5 nodes to 6 and re-validate the caches
	// against the new ring.
	peer4 := &fakePeer{}
	newRing := fakePeers([]ProtoGetter{peer0, peer1, peer2, peer3, peer4, nil})
	picker.Set(newRing)
	g.revalidateOwnership()
	checkQuota()

	flipped := 0
	for _, key := range keys {
		if owns(oldRing, key) != owns(newRing, key) {
			flipped++
		}
	}
	if flipped == 0 {
		t.Fatal("ring change did not flip ownership of any key")
	}

	// Every surviving entry must sit on the side matching the new ring.
	var wantMainItems, wantHotItems int64
	for _, key := range keys {
		_, inMain := g.mainCache.get(key)
		_, inHot := g.hotCache.get(key)
		if owns(newRing, key) {
			if inHot {
				t.Errorf("owned key %q left in hotCache after purge", key)
			}
			if owns(oldRing, key) {
				if !inMain {
					t.Errorf("still-owned key %q purged from mainCache", key)
				}
				wantMainItems++
			}
		} else {
			if inMain {
				t.Errorf("key %q owned by a peer left in mainCache after purge", key)
			}
			if wasHot[key] {
				if !inHot {
					t.Errorf("still-foreign key %q purged from hotCache", key)
				}
				wantHotItems++
			}
		}
	}
	if got := g.mainCache.items(); got != wantMainItems {
		t.Errorf("mainCache has %d items; want %d", got, wantMainItems)
	}
	if got := g.hotCache.items(); got != wantHotItems {
		t.Errorf("hotCache has %d items; want %d", got, wantHotItems)
	}

	// Re-fetch everything: keys that moved away must go back over the
	// network to their new owner, keys that became ours must be loaded
	// locally exactly once, and keys that stayed put must be cache hits.
	localHits = 0
	allPeers := []*fakePeer{peer0, peer1, peer2, peer3, peer4}
	for _, p := range allPeers {
		p.hits = 0
	}
	getAll()
	checkQuota()

	wantPeerHits := make(map[*fakePeer]int)
	wantLocal := 0
	for _, key := range keys {
		old, now := owns(oldRing, key), owns(newRing, key)
		switch {
		case !old && now:
			wantLocal++ // newly owned: purged from hotCache, loaded locally
		case old && !now, !old && !now && !wasHot[key]:
			// Moved away, or still foreign and not replicated:
			// fetched from the (new) owner.
			pg, _ := newRing.PickPeer(key)
			wantPeerHits[pg.(*fakePeer)]++
		}
	}
	if localHits != wantLocal {
		t.Errorf("localHits = %d; want %d (newly owned keys)", localHits, wantLocal)
	}
	for _, p := range allPeers {
		if p.hits != wantPeerHits[p] {
			t.Errorf("peer hits = %d; want %d", p.hits, wantPeerHits[p])
		}
	}

	// After the reload, every key we own must be in mainCache.
	var wantMain int64
	for _, key := range keys {
		if !owns(newRing, key) {
			continue
		}
		wantMain++
		if _, inMain := g.mainCache.get(key); !inMain {
			t.Errorf("owned key %q not in mainCache after reload", key)
		}
	}
	if got := g.mainCache.items(); got != wantMain {
		t.Errorf("mainCache has %d items; want %d (all owned keys)", got, wantMain)
	}
}

// blockingPeer blocks in Get until released, to hold a peer load
// in flight while the ring changes.
type blockingPeer struct {
	fakePeer
	started chan struct{}
	release chan struct{}
}

func (p *blockingPeer) Get(ctx context.Context, in *pb.GetRequest, out *pb.GetResponse) error {
	close(p.started)
	<-p.release
	return p.fakePeer.Get(ctx, in, out)
}

// TestOwnershipFlipDuringLoad verifies that a load started before a
// ring change cannot write its result into the wrong cache when it
// completes after the change.
func TestOwnershipFlipDuringLoad(t *testing.T) {
	oldRing := fakePeers([]ProtoGetter{&fakePeer{}, &fakePeer{}, &fakePeer{}, &fakePeer{}, nil})
	newRing := fakePeers([]ProtoGetter{&fakePeer{}, &fakePeer{}, &fakePeer{}, &fakePeer{}, &fakePeer{}, nil})
	owns := func(p PeerPicker, key string) bool {
		_, remote := p.PickPeer(key)
		return !remote
	}

	// keyA is ours under the old ring and a peer's under the new one;
	// keyB is the reverse.
	var keyA, keyB string
	for i := 0; keyA == "" || keyB == ""; i++ {
		k := fmt.Sprintf("flip-key-%d", i)
		switch old, now := owns(oldRing, k), owns(newRing, k); {
		case old && !now && keyA == "":
			keyA = k
		case !old && now && keyB == "":
			keyB = k
		}
	}

	t.Run("local_load_loses_ownership", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		getter := func(_ context.Context, key string, dest Sink) error {
			close(entered)
			<-release
			return dest.SetString("got:" + key)
		}
		picker := &swappablePeers{p: oldRing}
		g := newGroup("TestOwnershipFlipDuringLoad-local", 1<<20, GetterFunc(getter), picker)

		resc := make(chan error, 1)
		go func() {
			var s string
			resc <- g.Get(dummyCtx, keyA, StringSink(&s))
		}()
		<-entered // the local load is in flight

		// The ring flips underneath the in-flight load.
		picker.Set(newRing)
		g.revalidateOwnership()
		close(release)
		if err := <-resc; err != nil {
			t.Fatal(err)
		}

		// The late-arriving load must not land in mainCache: keyA is
		// no longer ours.
		if _, ok := g.mainCache.get(keyA); ok {
			t.Errorf("late load of %q landed in mainCache after ownership moved away", keyA)
		}
		if _, ok := g.hotCache.get(keyA); !ok {
			t.Errorf("late load of %q not in hotCache, the side matching the new ring", keyA)
		}
	})

	t.Run("peer_load_gains_ownership", func(t *testing.T) {
		bp := &blockingPeer{started: make(chan struct{}), release: make(chan struct{})}
		// Same ring shape as oldRing, but every remote slot blocks.
		blockingRing := fakePeers([]ProtoGetter{bp, bp, bp, bp, nil})
		picker := &swappablePeers{p: blockingRing}
		getter := func(_ context.Context, key string, dest Sink) error {
			return dest.SetString("got:" + key)
		}
		g := newGroup("TestOwnershipFlipDuringLoad-peer", 1<<20, GetterFunc(getter), picker)
		// Force the hotCache populate branch in getFromPeer.
		seed := int64(0)
		for rand.New(rand.NewSource(seed)).Intn(10) != 0 {
			seed++
		}
		g.rand = rand.New(rand.NewSource(seed))

		resc := make(chan error, 1)
		go func() {
			var s string
			resc <- g.Get(dummyCtx, keyB, StringSink(&s))
		}()
		<-bp.started // the peer load is in flight

		// The ring flips underneath the in-flight load; keyB is ours now.
		picker.Set(newRing)
		g.revalidateOwnership()
		close(bp.release)
		if err := <-resc; err != nil {
			t.Fatal(err)
		}

		// The late-arriving load must not land in hotCache: keyB is
		// ours now and belongs in mainCache.
		if _, ok := g.hotCache.get(keyB); ok {
			t.Errorf("late load of %q landed in hotCache after ownership moved here", keyB)
		}
		if _, ok := g.mainCache.get(keyB); !ok {
			t.Errorf("late load of %q not in mainCache, the side matching the new ring", keyB)
		}
	})
}

// TestPeers tests that peers (virtual, in-process) are hit, and how much.
func TestPeers(t *testing.T) {
	once.Do(testSetup)
	peer0 := &fakePeer{}
	peer1 := &fakePeer{}
	peer2 := &fakePeer{}
	peerList := fakePeers([]ProtoGetter{peer0, peer1, peer2, nil})
	const cacheSize = 0 // disabled
	localHits := 0
	getter := func(_ context.Context, key string, dest Sink) error {
		localHits++
		return dest.SetString("got:" + key)
	}
	testGroup := newGroup("TestPeers-group", cacheSize, GetterFunc(getter), peerList)
	testGroup.rand = rand.New(rand.NewSource(123))
	run := func(name string, n int, wantSummary string) {
		// Reset counters
		localHits = 0
		for _, p := range []*fakePeer{peer0, peer1, peer2} {
			p.hits = 0
		}

		for i := 0; i < n; i++ {
			key := fmt.Sprintf("key-%d", i)
			want := "got:" + key
			var got string
			err := testGroup.Get(dummyCtx, key, StringSink(&got))
			if err != nil {
				t.Errorf("%s: error on key %q: %v", name, key, err)
				continue
			}
			if got != want {
				t.Errorf("%s: for key %q, got %q; want %q", name, key, got, want)
			}
		}
		summary := func() string {
			return fmt.Sprintf("localHits = %d, peers = %d %d %d", localHits, peer0.hits, peer1.hits, peer2.hits)
		}
		if got := summary(); got != wantSummary {
			t.Errorf("%s: got %q; want %q", name, got, wantSummary)
		}
	}
	resetCacheSize := func(maxBytes int64) {
		g := testGroup
		g.cacheBytes = maxBytes
		g.mainCache = cache{}
		g.hotCache = cache{}
	}

	// Base case; peers all up, with no problems.
	resetCacheSize(1 << 20)
	run("base", 200, "localHits = 49, peers = 51 49 51")

	// Verify cache was hit.  All localHits are gone, and some of
	// the peer hits (the ones randomly selected to be maybe hot)
	run("cached_base", 200, "localHits = 0, peers = 49 47 48")
	resetCacheSize(0)

	// With one of the peers being down.
	// TODO(bradfitz): on a peer number being unavailable, the
	// consistent hashing should maybe keep trying others to
	// spread the load out. Currently it fails back to local
	// execution if the first consistent-hash slot is unavailable.
	peerList[0] = nil
	run("one_peer_down", 200, "localHits = 100, peers = 0 49 51")

	// Failing peer
	peerList[0] = peer0
	peer0.fail = true
	run("peer0_failing", 200, "localHits = 100, peers = 51 49 51")
}

func TestTruncatingByteSliceTarget(t *testing.T) {
	var buf [100]byte
	s := buf[:]
	if err := stringGroup.Get(dummyCtx, "short", TruncatingByteSliceSink(&s)); err != nil {
		t.Fatal(err)
	}
	if want := "ECHO:short"; string(s) != want {
		t.Errorf("short key got %q; want %q", s, want)
	}

	s = buf[:6]
	if err := stringGroup.Get(dummyCtx, "truncated", TruncatingByteSliceSink(&s)); err != nil {
		t.Fatal(err)
	}
	if want := "ECHO:t"; string(s) != want {
		t.Errorf("truncated key got %q; want %q", s, want)
	}
}

func TestAllocatingByteSliceTarget(t *testing.T) {
	var dst []byte
	sink := AllocatingByteSliceSink(&dst)

	inBytes := []byte("some bytes")
	sink.SetBytes(inBytes)
	if want := "some bytes"; string(dst) != want {
		t.Errorf("SetBytes resulted in %q; want %q", dst, want)
	}
	v, err := sink.view()
	if err != nil {
		t.Fatalf("view after SetBytes failed: %v", err)
	}
	if &inBytes[0] == &dst[0] {
		t.Error("inBytes and dst share memory")
	}
	if &inBytes[0] == &v.b[0] {
		t.Error("inBytes and view share memory")
	}
	if &dst[0] == &v.b[0] {
		t.Error("dst and view share memory")
	}
}

// orderedFlightGroup allows the caller to force the schedule of when
// orig.Do will be called.  This is useful to serialize calls such
// that singleflight cannot dedup them.
type orderedFlightGroup struct {
	mu     sync.Mutex
	stage1 chan bool
	stage2 chan bool
	orig   flightGroup
}

func (g *orderedFlightGroup) Do(key string, fn func() (interface{}, error)) (interface{}, error) {
	<-g.stage1
	<-g.stage2
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.orig.Do(key, fn)
}

// TestNoDedup tests invariants on the cache size when singleflight is
// unable to dedup calls.
func TestNoDedup(t *testing.T) {
	const testkey = "testkey"
	const testval = "testval"
	g := newGroup("testgroup", 1024, GetterFunc(func(_ context.Context, key string, dest Sink) error {
		return dest.SetString(testval)
	}), nil)

	orderedGroup := &orderedFlightGroup{
		stage1: make(chan bool),
		stage2: make(chan bool),
		orig:   g.loadGroup,
	}
	// Replace loadGroup with our wrapper so we can control when
	// loadGroup.Do is entered for each concurrent request.
	g.loadGroup = orderedGroup

	// Issue two idential requests concurrently.  Since the cache is
	// empty, it will miss.  Both will enter load(), but we will only
	// allow one at a time to enter singleflight.Do, so the callback
	// function will be called twice.
	resc := make(chan string, 2)
	for i := 0; i < 2; i++ {
		go func() {
			var s string
			if err := g.Get(dummyCtx, testkey, StringSink(&s)); err != nil {
				resc <- "ERROR:" + err.Error()
				return
			}
			resc <- s
		}()
	}

	// Ensure both goroutines have entered the Do routine.  This implies
	// both concurrent requests have checked the cache, found it empty,
	// and called load().
	orderedGroup.stage1 <- true
	orderedGroup.stage1 <- true
	orderedGroup.stage2 <- true
	orderedGroup.stage2 <- true

	for i := 0; i < 2; i++ {
		if s := <-resc; s != testval {
			t.Errorf("result is %s want %s", s, testval)
		}
	}

	const wantItems = 1
	if g.mainCache.items() != wantItems {
		t.Errorf("mainCache has %d items, want %d", g.mainCache.items(), wantItems)
	}

	// If the singleflight callback doesn't double-check the cache again
	// upon entry, we would increment nbytes twice but the entry would
	// only be in the cache once.
	const wantBytes = int64(len(testkey) + len(testval))
	if g.mainCache.nbytes != wantBytes {
		t.Errorf("cache has %d bytes, want %d", g.mainCache.nbytes, wantBytes)
	}
}

func TestGroupStatsAlignment(t *testing.T) {
	var g Group
	off := unsafe.Offsetof(g.Stats)
	if off%8 != 0 {
		t.Fatal("Stats structure is not 8-byte aligned.")
	}
}

// TODO(bradfitz): port the Google-internal full integration test into here,
// using HTTP requests instead of our RPC system.
