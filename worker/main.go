package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/trace"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

var client = &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func delay(n int) time.Duration { return time.Duration((1<<min(n, 8))+rand.Intn(3)) * time.Second }
func sign(secret, body, stamp string) string {
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(stamp + "." + body))
	return hex.EncodeToString(h.Sum(nil))
}
func process(ctx context.Context, db *pgxpool.Pool, r *redis.Client) {
	processDelivery(ctx, db, r, "")
}
func processDelivery(ctx context.Context, db *pgxpool.Pool, r *redis.Client, deliveryID string) bool {
	var id, event, sub, url, secret, typ string
	var payload []byte
	var attempts int
	var lease time.Time
	var created pgtype.Timestamptz
	claimStart := time.Now()
	err := db.QueryRow(ctx, `WITH picked AS (SELECT id FROM deliveries WHERE ($1='' OR id::text=$1) AND ((status IN ('pending','retrying') AND next_at<=now()) OR (status='processing' AND lease_until<=now())) ORDER BY next_at LIMIT 1 FOR UPDATE SKIP LOCKED), claimed AS (UPDATE deliveries d SET status='processing',lease_until=now()+interval '60 seconds' FROM picked WHERE d.id=picked.id RETURNING d.*) SELECT c.id,c.event_id,c.subscription_id,s.url,s.secret,e.event_type,e.payload,c.attempts,c.lease_until,e.created_at FROM claimed c JOIN subscriptions s ON s.id=c.subscription_id JOIN events e ON e.id=c.event_id`, deliveryID).Scan(&id, &event, &sub, &url, &secret, &typ, &payload, &attempts, &lease, &created)
	if errors.Is(err, pgx.ErrNoRows) {
		return true
	}
	// Start at the actual query time once we know this was not an empty poll.
	claimEnd := time.Now()
	ctx, processing := tracer.Start(ctx, "delivery.process", trace.WithTimestamp(claimStart))
	defer processing.End()
	claimCtx, claim := tracer.Start(ctx, "delivery.claim", trace.WithTimestamp(claimStart))
	recordDB(claimCtx, "UPDATE", claimStart, claimEnd, err != nil)
	if err != nil {
		markFailed(claim)
		markFailed(processing)
	}
	claim.End(trace.WithTimestamp(claimEnd))
	if err != nil {
		log.Print(err)
		return false
	}
	status, reason := "retrying", ""
	wait := delay(attempts + 1)
	count, err := r.Eval(ctx, `local n=redis.call('INCR',KEYS[1]); if n==1 then redis.call('EXPIRE',KEYS[1],1) end; return n`, []string{"rate:" + sub}).Int()
	sent := false
	rateResult := "allowed"
	if err != nil || count > 20 {
		rateResult = "limited"
		if err != nil {
			rateResult = "error"
		}
		reason = "rate limited or Redis unavailable"
		wait = time.Second
	} else {
		attempts++
		body, _ := json.Marshal(map[string]any{"eventId": event, "eventType": typ, "data": json.RawMessage(payload)})
		stamp := fmt.Sprint(time.Now().Unix())
		req, err := http.NewRequestWithContext(ctx, "POST", url, strings.NewReader(string(body)))
		if err == nil {
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", id)
			req.Header.Set("X-Event-Timestamp", stamp)
			req.Header.Set("X-Event-Signature", sign(secret, string(body), stamp))
			httpCtx, finish := startWebhook(ctx)
			sent = true
			resp, e := client.Do(req.WithContext(httpCtx))
			if e != nil {
				finish(0)
				reason = e.Error()
			} else {
				resp.Body.Close()
				code := resp.StatusCode
				finish(code)
				reason = fmt.Sprintf("HTTP %d", code)
				if code >= 200 && code < 300 {
					status = "delivered"
					reason = ""
				} else if code != 429 && code != 408 && code < 500 {
					status = "failed"
				}
			}
		} else {
			reason = err.Error()
		}
		if attempts >= 6 && status != "delivered" {
			status = "failed"
		}
	}
	if status != "delivered" {
		markFailed(processing)
	}
	updateCtx, update := tracer.Start(ctx, "delivery.update_status")
	updateStart := time.Now()
	result, err := db.Exec(updateCtx, `UPDATE deliveries SET status=$2,attempts=$3,last_error=$4,next_at=now()+($5 * interval '1 second'),lease_until=NULL WHERE id=$1 AND lease_until=$6`, id, status, attempts, reason, int(wait.Seconds()), lease)
	finished := time.Now()
	recordDB(updateCtx, "UPDATE", updateStart, finished, err != nil)
	if err != nil {
		markFailed(update)
		markFailed(processing)
	}
	update.End()
	if err != nil {
		log.Print(err)
		return false
	}
	deliveries.record(ctx, result.RowsAffected(), sent, status, rateResult, claimStart, created.Time, finished)
	return true
}
func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	db, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	r := redis.NewClient(&redis.Options{Addr: os.Getenv("REDIS_ADDR")})
	defer r.Close()
	pollInterval := 500 * time.Millisecond
	if value := os.Getenv("POLL_INTERVAL"); value != "" {
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed < 0 {
			log.Fatal("POLL_INTERVAL must be a non-negative duration")
		}
		pollInterval = parsed
	}
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{os.Getenv("KAFKA_BROKER")}, Topic: "deliveries", GroupID: "relay-workers", SessionTimeout: 10 * time.Second, CommitInterval: 0})
	defer reader.Close()
	shutdown := startTelemetry(ctx)
	defer shutdown()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			message, err := reader.FetchMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("fetch Kafka message: %v", err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Second):
				}
				continue
			}
			messageCtx := kafkaContext(ctx, message.Headers)
			for ctx.Err() == nil {
				if !processDelivery(messageCtx, db, r, string(message.Value)) {
					select {
					case <-ctx.Done():
						return
					case <-time.After(time.Second):
					}
					continue
				}
				if err := reader.CommitMessages(ctx, message); err != nil {
					log.Printf("commit Kafka message: %v", err)
					select {
					case <-ctx.Done():
						return
					case <-time.After(time.Second):
					}
					continue
				}
				break
			}
		}
	}()
	if pollInterval > 0 {
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ticker := time.NewTicker(pollInterval)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						process(ctx, db, r)
					}
				}
			}()
		}
	}
	wg.Wait()
}
