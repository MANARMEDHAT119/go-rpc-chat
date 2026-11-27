// Package common holds the RPC argument/reply types shared by server and client.
package common

import "time"

// Message is a chat message or a system notification.
type Message struct {
	From      string // sender username ("" for system notifications)
	Text      string
	System    bool // true for join/leave notifications
	Timestamp time.Time
}

type JoinArgs struct{ Username string }
type JoinReply struct{ Users []string } // users already connected

type LeaveArgs struct{ Username string }
type LeaveReply struct{}

type SendArgs struct {
	Username string
	Text     string
}
type SendReply struct{}

type ListArgs struct{ Username string }
type ListReply struct{ Users []string }

type PollArgs struct{ Username string }
type PollReply struct{ Messages []Message }
