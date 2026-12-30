package main

import (
	"errors"
	"fmt"
	"log"
	"net"
	"net/rpc"
	"sort"
	"strings"
	"sync"
	"time"

	"concurrentchatrpc/shared"
)

type clientSession struct {
	username string
	callback *rpc.Client
}

// deliveryTimeout bounds how long the server waits on one client. A client
// that fails or exceeds it is disconnected.
const deliveryTimeout = 2 * time.Second

// ChatService is the chat room exposed over RPC.
type ChatService struct {
	mu      sync.RWMutex
	clients map[string]*clientSession
	timeout time.Duration
}

func NewChatService() *ChatService {
	return &ChatService{clients: make(map[string]*clientSession), timeout: deliveryTimeout}
}

func (s *ChatService) Join(args shared.JoinArgs, reply *string) error {
	username := strings.TrimSpace(args.Username)
	if username == "" || strings.ContainsAny(username, " \t\r\n") {
		return fmt.Errorf("username must be one non-empty word")
	}
	if strings.TrimSpace(args.CallbackAddr) == "" {
		return fmt.Errorf("callback address cannot be empty")
	}

	// A client that died without leaving still holds its name. Check it and
	// free the name if it no longer answers.
	s.mu.RLock()
	holder := s.clients[username]
	s.mu.RUnlock()
	if holder != nil {
		s.broadcast([]*clientSession{holder}, shared.Event{Kind: "ping"})
	}

	conn, err := net.DialTimeout("tcp", args.CallbackAddr, s.timeout)
	if err != nil {
		return fmt.Errorf("cannot connect to client callback: %w", err)
	}
	callback := rpc.NewClient(conn)

	s.mu.Lock()
	if _, exists := s.clients[username]; exists {
		s.mu.Unlock()
		_ = callback.Close()
		return fmt.Errorf("username %q is already connected", username)
	}

	recipients := make([]*clientSession, 0, len(s.clients))
	for _, client := range s.clients {
		recipients = append(recipients, client)
	}

	s.clients[username] = &clientSession{
		username: username,
		callback: callback,
	}
	s.mu.Unlock()

	s.broadcast(recipients, shared.Event{
		Kind: "join",
		Text: fmt.Sprintf("User %s joined the chat.", username),
	})

	*reply = fmt.Sprintf("%s has joined the chat.", username)
	log.Printf("%s joined", username)
	return nil
}

func (s *ChatService) Send(args shared.SendArgs, reply *string) error {
	text := strings.TrimSpace(args.Text)
	if text == "" {
		return fmt.Errorf("message cannot be empty")
	}

	s.mu.RLock()
	if _, exists := s.clients[args.From]; !exists {
		s.mu.RUnlock()
		return fmt.Errorf("user %q is not connected", args.From)
	}

	recipients := make([]*clientSession, 0, len(s.clients)-1)
	for username, client := range s.clients {
		if username != args.From {
			recipients = append(recipients, client)
		}
	}
	s.mu.RUnlock()

	s.broadcast(recipients, shared.Event{
		Kind: "message",
		From: args.From,
		Text: text,
	})

	*reply = fmt.Sprintf("%s: %s", args.From, text)
	return nil
}

func (s *ChatService) Leave(args shared.LeaveArgs, reply *string) error {
	s.mu.Lock()
	client, exists := s.clients[args.Username]
	if !exists {
		s.mu.Unlock()
		return fmt.Errorf("user %q is not connected", args.Username)
	}

	delete(s.clients, args.Username)
	recipients := make([]*clientSession, 0, len(s.clients))
	for _, remaining := range s.clients {
		recipients = append(recipients, remaining)
	}
	s.mu.Unlock()

	_ = client.callback.Close()

	s.broadcast(recipients, shared.Event{
		Kind: "leave",
		Text: fmt.Sprintf("User %s left the chat.", args.Username),
	})

	*reply = fmt.Sprintf("%s has left the chat.", args.Username)
	log.Printf("%s left", args.Username)
	return nil
}

func (s *ChatService) Users(_ shared.UsersArgs, reply *shared.UsersReply) error {
	s.mu.RLock()
	names := make([]string, 0, len(s.clients))
	for username := range s.clients {
		names = append(names, username)
	}
	s.mu.RUnlock()

	sort.Strings(names)
	reply.Users = names
	return nil
}

// broadcast pushes an event to every recipient concurrently and disconnects
// the ones that cannot be reached in time.
func (s *ChatService) broadcast(recipients []*clientSession, event shared.Event) {
	var wg sync.WaitGroup
	for _, recipient := range recipients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			call := recipient.callback.Go("ClientReceiver.Deliver", event, new(struct{}), make(chan *rpc.Call, 1))
			var err error
			select {
			case <-call.Done:
				err = call.Error
			case <-time.After(s.timeout):
				err = errors.New("delivery timed out")
			}
			if err != nil {
				log.Printf("push to %s failed: %v", recipient.username, err)
				s.evict(recipient)
			}
		}()
	}
	wg.Wait()
}

// evict removes an unreachable client and tells the others.
func (s *ChatService) evict(session *clientSession) {
	s.mu.Lock()
	if s.clients[session.username] != session {
		s.mu.Unlock()
		return // already gone
	}
	delete(s.clients, session.username)
	remaining := make([]*clientSession, 0, len(s.clients))
	for _, client := range s.clients {
		remaining = append(remaining, client)
	}
	s.mu.Unlock()

	_ = session.callback.Close()
	s.broadcast(remaining, shared.Event{
		Kind: "leave",
		Text: fmt.Sprintf("User %s disconnected.", session.username),
	})
}

// CloseAll disconnects every client. Each client sees its callback connection
// close and exits.
func (s *ChatService) CloseAll() {
	s.mu.Lock()
	clients := s.clients
	s.clients = make(map[string]*clientSession)
	s.mu.Unlock()

	for _, client := range clients {
		_ = client.callback.Close()
	}
}
