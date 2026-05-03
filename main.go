package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type Ping struct {
	ID int `json:"id"`
}

type Pong struct {
	ID int `json:"id"`
}

const (
	natsURL       = nats.DefaultURL
	streamName    = "PINGS"
	pingSubject   = "ping"
	pongSubject   = "pong"
	streamMaxMsgs = 1024
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: main <orchestrator|agent>")
		os.Exit(1)
	}
	switch os.Args[1] {
	case "orchestrator":
		runOrch()
	case "agent":
		runAgent()
	default:
		fmt.Fprintf(os.Stderr, "unknown role: %s\n", os.Args[1])
		os.Exit(1)
	}
}

func runOrch() {
	log.Println("[orch] starting")

	nc, err := nats.Connect(natsURL)
	if err != nil {
		log.Fatalf("[orch] connect: %v", err)
	}
	defer nc.Drain()

	js, err := jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(streamMaxMsgs))
	if err != nil {
		log.Fatalf("[orch] jetstream: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      streamName,
		Subjects:  []string{pingSubject},
		MaxMsgs:   streamMaxMsgs,
		Discard:   jetstream.DiscardNew,
		Storage:   jetstream.MemoryStorage,
		Retention: jetstream.WorkQueuePolicy,
	})
	if err != nil {
		log.Fatalf("[orch] create stream: %v", err)
	}

	// Credits — one per stream slot, shared across all publisher workers.
	credits := make(chan struct{}, streamMaxMsgs)
	for range streamMaxMsgs {
		credits <- struct{}{}
	}

	// Pong receiver — restores one credit per pong.
	var received atomic.Int64
	pongCh := make(chan *nats.Msg, streamMaxMsgs)
	nc.ChanSubscribe(pongSubject, pongCh)
	go func() {
		for range pongCh {
			received.Add(1)
			credits <- struct{}{}
		}
	}()

	// Metrics — print throughput every second.
	go func() {
		prev := int64(0)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for range ticker.C {
			cur := received.Load()
			fmt.Printf("[orch] throughput=%d msg/s\n", cur-prev)
			prev = cur
		}
	}()

	// Publisher workers — each grabs a credit, fires PublishAsync, moves on.
	// PublishAsync does not wait for server ack, so workers never block on RTT.
	// Credits are the only throttle — when they run out all workers block.
	var sent atomic.Int64
	numWorkers := runtime.NumCPU()
	for range numWorkers {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-credits:
				}

				id := int(sent.Add(1))
				ping := Ping{ID: id}
				payload, _ := json.Marshal(ping)

				_, err := js.PublishAsync(pingSubject, payload)
				if err != nil {
					credits <- struct{}{} // put credit back on error
				}
			}
		}()
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	select {
	case <-js.PublishAsyncComplete():
	case <-time.After(5 * time.Second):
	}
	log.Println("[orch] done")
}

func runAgent() {
	log.Println("[agent] starting")

	nc, err := nats.Connect(natsURL)
	if err != nil {
		log.Fatalf("[agent] connect: %v", err)
	}
	defer nc.Drain()

	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatalf("[agent] jetstream: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	consumer, err := js.CreateOrUpdateConsumer(ctx, streamName, jetstream.ConsumerConfig{
		Durable:       "agent-consumer",
		AckPolicy:     jetstream.AckExplicitPolicy,
		MaxAckPending: streamMaxMsgs,
		AckWait:       10 * time.Second,
	})
	if err != nil {
		log.Fatalf("[agent] create consumer: %v", err)
	}

	// Consumer callback runs concurrently — one goroutine per message
	// up to MaxAckPending. No explicit worker pool needed.
	cc, err := consumer.Consume(func(msg jetstream.Msg) {
		var ping Ping
		json.Unmarshal(msg.Data(), &ping)

		pong := Pong{ID: ping.ID}
		payload, _ := json.Marshal(pong)
		nc.Publish(pongSubject, payload)

		msg.Ack()
	})
	if err != nil {
		log.Fatalf("[agent] consume: %v", err)
	}
	defer cc.Stop()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("[agent] done")
}
