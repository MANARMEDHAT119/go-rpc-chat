package main

import (
	"bufio"
	"flag"
	"fmt"
	"net/rpc"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"chatrpc/common"
)

const pollInterval = 500 * time.Millisecond

func main() {
	addr := flag.String("server", "localhost:1234", "server address")
	name := flag.String("name", "", "username (asked interactively if empty)")
	flag.Parse()

	in := bufio.NewReader(os.Stdin)
	username := strings.TrimSpace(*name)
	if username == "" {
		fmt.Print("Enter username: ")
		line, _ := in.ReadString('\n')
		username = strings.TrimSpace(line)
	}

	client, err := rpc.Dial("tcp", *addr)
	if err != nil {
		fmt.Println("Cannot connect to server:", err)
		os.Exit(1)
	}

	var jr common.JoinReply
	if err := client.Call("Chat.Join", common.JoinArgs{Username: username}, &jr); err != nil {
		fmt.Println("Join failed:", err) // e.g. duplicate username
		client.Close()
		os.Exit(1)
	}
	fmt.Printf("Connected as %q. Online: %s\n", username, strings.Join(jr.Users, ", "))
	fmt.Println("Commands: /users  /quit   (anything else is sent as a message)")

	done := make(chan struct{})
	var once sync.Once
	var wg sync.WaitGroup
	quit := func() { once.Do(func() { close(done) }) }

	// Background goroutine: poll the server and print incoming messages automatically.
	wg.Add(1)
	go func() {
		defer wg.Done()
		t := time.NewTicker(pollInterval)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				var pr common.PollReply
				if err := client.Call("Chat.Poll", common.PollArgs{Username: username}, &pr); err != nil {
					fmt.Println("\r[connection lost]", err)
					quit()
					return
				}
				for _, m := range pr.Messages {
					ts := m.Timestamp.Format("15:04:05")
					if m.System {
						fmt.Printf("\r* [%s] %s\n> ", ts, m.Text)
					} else {
						fmt.Printf("\r[%s] %s: %s\n> ", ts, m.From, m.Text)
					}
				}
			}
		}
	}()

	// Ctrl+C -> clean exit.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() { <-sig; quit() }()

	// Stdin reader goroutine so the main goroutine can also react to `done`.
	lines := make(chan string)
	go func() {
		for {
			fmt.Print("> ")
			l, err := in.ReadString('\n')
			if err != nil {
				quit() // EOF
				return
			}
			select {
			case lines <- strings.TrimSpace(l):
			case <-done:
				return
			}
		}
	}()

loop:
	for {
		select {
		case <-done:
			break loop
		case l := <-lines:
			switch {
			case l == "":
			case l == "/quit":
				quit()
			case l == "/users":
				var lr common.ListReply
				if err := client.Call("Chat.ListUsers", common.ListArgs{Username: username}, &lr); err != nil {
					fmt.Println("error:", err)
				} else {
					fmt.Println("Online:", strings.Join(lr.Users, ", "))
				}
			default:
				var sr common.SendReply
				if err := client.Call("Chat.Send", common.SendArgs{Username: username, Text: l}, &sr); err != nil {
					fmt.Println("error:", err)
				}
			}
		}
	}

	wg.Wait()
	var lr common.LeaveReply
	client.Call("Chat.Leave", common.LeaveArgs{Username: username}, &lr)
	client.Close()
	fmt.Println("\nGoodbye!")
}
