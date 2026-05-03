package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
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

	js, err := jetstream.New(nc)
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
		Retention: jetstream.WorkQueuePolicy, // messages deleted on ack
	})
	if err != nil {
		log.Fatalf("[orch] create stream: %v", err)
	}

	// Pre-fill credits — one per stream slot.
	credits := make(chan struct{}, streamMaxMsgs)
	for range streamMaxMsgs {
		credits <- struct{}{}
	}

	// Each pong = agent finished one ping = one slot freed = one credit back.
	pongCh := make(chan *nats.Msg, streamMaxMsgs)
	nc.ChanSubscribe(pongSubject, pongCh)
	go func() {
		for msg := range pongCh {
			var pong Pong
			json.Unmarshal(msg.Data, &pong)
			log.Printf("[orch] pong id=%d", pong.ID)
			credits <- struct{}{}
		}
	}()

	// Publisher blocks on credits — zero credits = stream full = wait.
	go func() {
		for id := 0; ; id++ {
			select {
			case <-ctx.Done():
				return
			case <-credits:
			}

			ping := Ping{ID: id}
			payload, _ := json.Marshal(ping)

			_, err := js.Publish(ctx, pingSubject, payload)
			if err != nil {
				log.Printf("[orch] publish error: %v", err)
				credits <- struct{}{} // put credit back
				continue
			}
			log.Printf("[orch] ping id=%d", id)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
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

	cc, err := consumer.Consume(func(msg jetstream.Msg) {
		var ping Ping
		json.Unmarshal(msg.Data(), &ping)
		log.Printf("[agent] ping id=%d — working...", ping.ID)

		pong := Pong{ID: ping.ID}
		payload, _ := json.Marshal(pong)
		nc.Publish(pongSubject, payload)

		msg.Ack() // deletes message from stream (WorkQueuePolicy)
		log.Printf("[agent] pong id=%d — done", ping.ID)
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
