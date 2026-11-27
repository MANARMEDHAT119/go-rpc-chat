package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/rpc"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"time"

	"chatrpc/common"
)

const inactivityTimeout = 10 * time.Second // client considered dead if it stops polling

type user struct {
	queue    []common.Message // pending messages (polling model)
	lastSeen time.Time
}

// ChatService is the RPC receiver. All state is protected by mu.
type ChatService struct {
	mu    sync.Mutex
	users map[string]*user
}

func NewChatService() *ChatService {
	return &ChatService{users: make(map[string]*user)}
}

// broadcast queues msg for every user except `exclude`. Caller must hold mu.
func (s *ChatService) broadcast(msg common.Message, exclude string) {
	for name, u := range s.users {
		if name != exclude {
			u.queue = append(u.queue, msg)
		}
	}
}

func systemMsg(text string) common.Message {
	return common.Message{Text: text, System: true, Timestamp: time.Now()}
}

// usersLocked returns the sorted list of usernames. Caller must hold mu.
func (s *ChatService) usersLocked() []string {
	names := make([]string, 0, len(s.users))
	for name := range s.users {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (s *ChatService) Join(args common.JoinArgs, reply *common.JoinReply) error {
	if args.Username == "" {
		return errors.New("username cannot be empty")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.users[args.Username]; exists {
		return fmt.Errorf("username %q is already taken", args.Username)
	}
	reply.Users = s.usersLocked()
	s.users[args.Username] = &user{lastSeen: time.Now()}
	s.broadcast(systemMsg(args.Username+" joined the chat"), args.Username)
	log.Printf("JOIN  %s (%d online)", args.Username, len(s.users))
	return nil
}

// removeLocked removes a user and notifies others. Caller must hold mu.
func (s *ChatService) removeLocked(name, reason string) {
	if _, ok := s.users[name]; !ok {
		return
	}
	delete(s.users, name)
	s.broadcast(systemMsg(name+" "+reason), name)
	log.Printf("LEAVE %s (%s) (%d online)", name, reason, len(s.users))
}

func (s *ChatService) Leave(args common.LeaveArgs, _ *common.LeaveReply) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeLocked(args.Username, "left the chat")
	return nil
}

func (s *ChatService) Send(args common.SendArgs, _ *common.SendReply) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.users[args.Username]
	if !ok {
		return errors.New("you are not connected; please join first")
	}
	u.lastSeen = time.Now()
	s.broadcast(common.Message{From: args.Username, Text: args.Text, Timestamp: time.Now()}, args.Username)
	return nil
}

func (s *ChatService) ListUsers(args common.ListArgs, reply *common.ListReply) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.users[args.Username]
	if !ok {
		return errors.New("you are not connected")
	}
	u.lastSeen = time.Now()
	reply.Users = s.usersLocked()
	return nil
}

// Poll returns and clears the user's pending messages. It doubles as a heartbeat.
func (s *ChatService) Poll(args common.PollArgs, reply *common.PollReply) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.users[args.Username]
	if !ok {
		return errors.New("you are not connected")
	}
	u.lastSeen = time.Now()
	reply.Messages = u.queue
	u.queue = nil
	return nil
}

// reaper removes clients that vanished without calling Leave (crash, network drop...).
func (s *ChatService) reaper(ctx context.Context) {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.mu.Lock()
			for name, u := range s.users {
				if time.Since(u.lastSeen) > inactivityTimeout {
					s.removeLocked(name, "disconnected unexpectedly")
				}
			}
			s.mu.Unlock()
		}
	}
}

func main() {
	addr := flag.String("addr", ":1234", "address to listen on")
	flag.Parse()

	svc := NewChatService()
	srv := rpc.NewServer()
	if err := srv.RegisterName("Chat", svc); err != nil {
		log.Fatal(err)
	}

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("chat server listening on %s (Ctrl+C to stop)", ln.Addr())

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); svc.reaper(ctx) }()

	// Clean shutdown on Ctrl+C / SIGTERM.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sig
		log.Println("shutting down...")
		cancel()
		ln.Close() // makes Accept return an error
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break // shutdown requested
			}
			log.Printf("accept error: %v", err)
			continue
		}
		go srv.ServeConn(conn) // one goroutine per client connection
	}
	wg.Wait()
	log.Println("server stopped")
}
