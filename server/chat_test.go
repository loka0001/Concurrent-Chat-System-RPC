package main

import (
	"net"
	"net/rpc"
	"sync"
	"testing"
	"time"

	"concurrentchatrpc/shared"
)

// inbox is a test double for the client's callback receiver.
type inbox struct {
	mu     sync.Mutex
	events []shared.Event
	block  chan struct{}
}

func (i *inbox) Deliver(event shared.Event, _ *struct{}) error {
	if i.block != nil && event.Kind == "message" {
		<-i.block
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if event.Kind != "ping" {
		i.events = append(i.events, event)
	}
	return nil
}

func (i *inbox) texts() []string {
	i.mu.Lock()
	defer i.mu.Unlock()
	var out []string
	for _, e := range i.events {
		out = append(out, e.Kind+":"+e.From+":"+e.Text)
	}
	return out
}

// listen serves an inbox over TCP. kill closes it like a crashed process.
func listen(t *testing.T, receiver *inbox) (addr string, kill func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := rpc.NewServer()
	if err := server.RegisterName("ClientReceiver", receiver); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
			go server.ServeConn(conn)
		}
	}()
	kill = func() {
		_ = listener.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	}
	t.Cleanup(kill)
	return listener.Addr().String(), kill
}

func join(t *testing.T, chat *ChatService, name string, receiver *inbox) func() {
	t.Helper()
	addr, kill := listen(t, receiver)
	var reply string
	if err := chat.Join(shared.JoinArgs{Username: name, CallbackAddr: addr}, &reply); err != nil {
		t.Fatal(err)
	}
	return kill
}

func users(t *testing.T, chat *ChatService) []string {
	t.Helper()
	var reply shared.UsersReply
	if err := chat.Users(shared.UsersArgs{}, &reply); err != nil {
		t.Fatal(err)
	}
	return reply.Users
}

func TestJoinValidatesAndRejectsDuplicates(t *testing.T) {
	chat := NewChatService()
	defer chat.CloseAll()
	join(t, chat, "alice", &inbox{})
	addr, _ := listen(t, &inbox{})
	var reply string
	for _, name := range []string{"", "two words", "alice"} {
		if chat.Join(shared.JoinArgs{Username: name, CallbackAddr: addr}, &reply) == nil {
			t.Errorf("join %q was accepted", name)
		}
	}
}

func TestSendReachesOthersOnly(t *testing.T) {
	chat := NewChatService()
	defer chat.CloseAll()
	alice, bob := &inbox{}, &inbox{}
	join(t, chat, "alice", alice)
	join(t, chat, "bob", bob)
	var reply string
	if err := chat.Send(shared.SendArgs{From: "alice", Text: "hi"}, &reply); err != nil {
		t.Fatal(err)
	}
	if got := bob.texts(); len(got) != 1 || got[0] != "message:alice:hi" {
		t.Fatalf("bob got %v", got)
	}
	for _, text := range alice.texts() {
		if text == "message:alice:hi" {
			t.Fatal("alice received her own message")
		}
	}
	if chat.Send(shared.SendArgs{From: "ghost", Text: "boo"}, &reply) == nil {
		t.Fatal("unknown sender accepted")
	}
}

func TestCrashedClientIsRemovedAndItsNameFreed(t *testing.T) {
	chat := NewChatService()
	defer chat.CloseAll()
	join(t, chat, "alice", &inbox{})
	kill := join(t, chat, "bob", &inbox{})
	kill()
	join(t, chat, "bob", &inbox{}) // must not report "already connected"
	if got := users(t, chat); len(got) != 2 {
		t.Fatalf("users = %v", got)
	}
}

func TestStuckClientDoesNotStallTheRoom(t *testing.T) {
	chat := NewChatService()
	chat.timeout = 200 * time.Millisecond
	defer chat.CloseAll()
	stuck := &inbox{block: make(chan struct{})}
	defer close(stuck.block)
	alice := &inbox{}
	join(t, chat, "alice", alice)
	join(t, chat, "stuck", stuck)

	start := time.Now()
	var reply string
	if err := chat.Send(shared.SendArgs{From: "alice", Text: "hi"}, &reply); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("send was stalled by the stuck client")
	}
	if got := users(t, chat); len(got) != 1 || got[0] != "alice" {
		t.Fatalf("stuck client was not removed: %v", got)
	}
}
