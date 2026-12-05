package netstack

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"io"
	"net"
	"net/url"
	"runtime"
	"testing"
	"time"

	"github.com/junkerderprovinz/yggdrasil-go/src/config"
	"github.com/junkerderprovinz/yggdrasil-go/src/core"

	"gvisor.dev/gvisor/pkg/buffer"
)

func newNode(tb testing.TB) *core.Core {
	tb.Helper()
	cfg := config.GenerateConfig()
	if err := cfg.GenerateSelfSignedCertificate(); err != nil {
		tb.Fatal(err)
	}
	c, err := core.New(cfg.Certificate, nil, core.PeerQueueSize(4<<20))
	if err != nil {
		tb.Fatal(err)
	}
	return c
}

func connectedStacks(tb testing.TB) (a, b *YggdrasilNetstack, coreA *core.Core) {
	tb.Helper()
	coreA, coreB := newNode(tb), newNode(tb)
	listenURL, _ := url.Parse("tcp://localhost:0")
	l, err := coreA.Listen(listenURL, "")
	if err != nil {
		tb.Fatal(err)
	}
	peerURL, _ := url.Parse("tcp://" + l.Addr().String())
	if err := coreB.CallPeer(peerURL, ""); err != nil {
		tb.Fatal(err)
	}
	if a, err = CreateYggdrasilNetstack(coreA); err != nil {
		tb.Fatal(err)
	}
	if b, err = CreateYggdrasilNetstack(coreB); err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		a.Close()
		b.Close()
		coreA.Stop()
		coreB.Stop()
	})
	return a, b, coreA
}

// send dials addr on b and writes data, retrying while the path is found.
// dial connects to addr, trying again while the path between the nodes
// forms.
func dial(b *YggdrasilNetstack, addr *net.TCPAddr) (net.Conn, error) {
	deadline := time.Now().Add(20 * time.Second)
	for {
		conn, err := b.DialTCP(addr)
		if err == nil || time.Now().After(deadline) {
			return conn, err
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func send(tb testing.TB, b *YggdrasilNetstack, addr *net.TCPAddr, data []byte) {
	tb.Helper()
	conn, err := dial(b, addr)
	if err != nil {
		tb.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write(data); err != nil {
		tb.Fatal(err)
	}
}

func TestTCPStreamArrivesWhole(t *testing.T) {
	a, b, coreA := connectedStacks(t)
	addr := &net.TCPAddr{IP: coreA.Address(), Port: 80}
	l, err := a.ListenTCP(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	data := make([]byte, 16<<20)
	_, _ = rand.Read(data)
	want := sha256.Sum256(data)
	got := make(chan [32]byte, 1)
	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		h := sha256.New()
		if _, err := io.CopyN(h, conn, int64(len(data))); err != nil {
			return
		}
		var sum [32]byte
		copy(sum[:], h.Sum(nil))
		got <- sum
	}()
	send(t, b, addr, data)
	select {
	case sum := <-got:
		if !bytes.Equal(sum[:], want[:]) {
			t.Fatal("stream arrived damaged")
		}
	case <-time.After(60 * time.Second):
		t.Fatal("stream did not arrive")
	}
}

// Run with -race: every TCP connection writes its packets from a goroutine of
// its own.
func TestConcurrentStreamsArriveWhole(t *testing.T) {
	a, b, coreA := connectedStacks(t)
	addr := &net.TCPAddr{IP: coreA.Address(), Port: 80}
	l, err := a.ListenTCP(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	const streams, size = 4, 4 << 20
	got := make(chan bool, streams)
	go func() {
		for range streams {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				buf := make([]byte, size)
				_, err := io.ReadFull(conn, buf)
				got <- err == nil && bytes.Equal(buf, bytes.Repeat([]byte{buf[0]}, size))
			}()
		}
	}()
	for i := range streams {
		go func() {
			conn, err := dial(b, addr)
			if err != nil {
				got <- false
				return
			}
			defer conn.Close()
			_, _ = conn.Write(bytes.Repeat([]byte{byte(i + 1)}, size))
		}()
	}
	for range streams {
		select {
		case ok := <-got:
			if !ok {
				t.Fatal("a stream arrived damaged")
			}
		case <-time.After(60 * time.Second):
			t.Fatal("the streams did not arrive")
		}
	}
}

func TestCloseStopsTheStackGoroutines(t *testing.T) {
	coreA := newNode(t)
	before := runtime.NumGoroutine()
	s, err := CreateYggdrasilNetstack(coreA)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	coreA.Stop()
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<16)
			t.Fatalf("%d goroutines left over:\n%s", runtime.NumGoroutine()-before, buf[:runtime.Stack(buf, true)])
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func BenchmarkTCPStream(b *testing.B) {
	sa, sb, coreA := connectedStacks(b)
	addr := &net.TCPAddr{IP: coreA.Address(), Port: 80}
	l, err := sa.ListenTCP(addr)
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	const chunk = 1 << 20
	data := make([]byte, chunk)
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := l.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = io.Copy(io.Discard, conn)
	}()
	var conn net.Conn
	deadline := time.Now().Add(20 * time.Second)
	for {
		if conn, err = sb.DialTCP(addr); err == nil {
			break
		}
		if time.Now().After(deadline) {
			b.Fatal(err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	b.SetBytes(chunk)
	b.ResetTimer()
	for range b.N {
		if _, err := conn.Write(data); err != nil {
			b.Fatal(err)
		}
	}
	conn.Close()
	<-done
}

// Packets arrive at line rate, so handing one to the delivery loop should
// reuse pooled buffers rather than allocate.
func TestQueuePacketDoesNotAllocate(t *testing.T) {
	nic := &YggdrasilNIC{packetQueue: make(chan *buffer.View, 1), done: make(chan struct{})}
	packet := make([]byte, 1400)
	allocs := testing.AllocsPerRun(100, func() {
		nic.queuePacket(packet)
		(<-nic.packetQueue).Release()
	})
	if allocs != 0 {
		t.Fatalf("queuePacket allocated %v times per packet, want 0", allocs)
	}
}
