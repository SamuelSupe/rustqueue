package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nsqio/go-nsq"
)

// ledger tracks published and consumed message sequences with O(in-flight)
// steady-state memory by compacting contiguous acknowledged+consumed prefixes
// into verifiedFloor. This enables multi-day high-rate soak runs without
// unbounded heap growth.
type ledger struct {
	sync.Mutex
	verifiedFloor       uint64
	compactedUnique     uint64
	acknowledgedTotal   uint64
	duplicate           uint64
	unconfirmedConsumed uint64
	unexpected          uint64
	publishErrs         uint64
	peakPending         uint64
	maxSequence         uint64
	failedGraceWindow   uint64

	// Sequences > verifiedFloor awaiting compaction.
	pendingAck    map[uint64]struct{}
	pendingSeen   map[uint64]uint64
	failedPublish map[uint64]struct{}
}

func newLedger(failedGraceWindow uint64) *ledger {
	return &ledger{
		failedGraceWindow: failedGraceWindow,
		pendingAck:        make(map[uint64]struct{}),
		pendingSeen:       make(map[uint64]uint64),
		failedPublish:     make(map[uint64]struct{}),
	}
}

func (l *ledger) recordAck(seq uint64) {
	l.Lock()
	defer l.Unlock()
	if seq > l.maxSequence {
		l.maxSequence = seq
	}
	l.acknowledgedTotal++
	if seq <= l.verifiedFloor {
		return
	}
	l.pendingAck[seq] = struct{}{}
	l.compactLocked()
	l.updatePeakLocked()
}

func (l *ledger) recordPublishError(seq uint64) {
	l.Lock()
	defer l.Unlock()
	if seq > l.maxSequence {
		l.maxSequence = seq
	}
	l.publishErrs++
	if seq <= l.verifiedFloor {
		return
	}
	l.failedPublish[seq] = struct{}{}
	l.compactLocked()
	l.updatePeakLocked()
}

func (l *ledger) recordConsume(seq uint64) {
	l.Lock()
	defer l.Unlock()
	if seq == 0 {
		l.unexpected++
		return
	}
	if seq <= l.verifiedFloor {
		// Already compacted as acknowledged + consumed at least once.
		l.duplicate++
		return
	}
	l.pendingSeen[seq]++
	l.compactLocked()
	l.updatePeakLocked()
}

func (l *ledger) recordUnexpected() {
	l.Lock()
	l.unexpected++
	l.Unlock()
}

func (l *ledger) compactLocked() {
	for {
		next := l.verifiedFloor + 1
		if _, acked := l.pendingAck[next]; acked {
			seen := l.pendingSeen[next]
			if seen == 0 {
				return
			}
			l.compactedUnique++
			if seen > 1 {
				l.duplicate += seen - 1
			}
			delete(l.pendingAck, next)
			delete(l.pendingSeen, next)
			l.verifiedFloor = next
			continue
		}
		if _, failed := l.failedPublish[next]; failed {
			// Hold failed publishes until the grace window passes so late
			// ambiguous deliveries are counted as unconfirmed rather than duplicates.
			if l.failedGraceWindow > 0 && l.maxSequence < next+l.failedGraceWindow {
				return
			}
			if seen := l.pendingSeen[next]; seen > 0 {
				l.unconfirmedConsumed += seen
				delete(l.pendingSeen, next)
			}
			delete(l.failedPublish, next)
			l.verifiedFloor = next
			continue
		}
		return
	}
}

func (l *ledger) updatePeakLocked() {
	size := uint64(len(l.pendingAck) + len(l.pendingSeen) + len(l.failedPublish))
	if size > l.peakPending {
		l.peakPending = size
	}
}

func (l *ledger) missingCount() uint64 {
	l.Lock()
	defer l.Unlock()
	return l.missingLocked()
}

func (l *ledger) missingLocked() uint64 {
	var missing uint64
	for seq := range l.pendingAck {
		if l.pendingSeen[seq] == 0 {
			missing++
		}
	}
	return missing
}

type report struct {
	Topic               string `json:"topic"`
	Acknowledged        uint64 `json:"acknowledged"`
	ConsumedUnique      uint64 `json:"consumed_unique"`
	Duplicate           uint64 `json:"duplicate"`
	Missing             uint64 `json:"missing"`
	UnconfirmedConsumed uint64 `json:"unconfirmed_consumed"`
	PublishErrors       uint64 `json:"publish_errors"`
	Unexpected          uint64 `json:"unexpected"`
	VerifiedFloor       uint64 `json:"verified_floor"`
	PeakPending         uint64 `json:"peak_pending"`
	DurationSeconds     int64  `json:"duration_seconds"`
}

func buildReport(state *ledger, topic string, duration time.Duration) report {
	state.Lock()
	defer state.Unlock()
	result := report{
		Topic:               topic,
		Acknowledged:        state.acknowledgedTotal,
		ConsumedUnique:      state.compactedUnique,
		Duplicate:           state.duplicate,
		Missing:             state.missingLocked(),
		UnconfirmedConsumed: state.unconfirmedConsumed,
		PublishErrors:       state.publishErrs,
		Unexpected:          state.unexpected,
		VerifiedFloor:       state.verifiedFloor,
		PeakPending:         state.peakPending,
		DurationSeconds:     int64(duration.Seconds()),
	}
	for seq, count := range state.pendingSeen {
		if _, acknowledged := state.pendingAck[seq]; acknowledged {
			result.ConsumedUnique++
			if count > 1 {
				result.Duplicate += count - 1
			}
		} else {
			result.UnconfirmedConsumed += count
		}
	}
	return result
}

func main() {
	lookup := flag.String("lookup", "host.docker.internal:4151", "lookupd-compatible HTTP address")
	tcp := flag.String("tcp", "host.docker.internal:4150,host.docker.internal:5150,host.docker.internal:6150", "comma-separated direct Broker TCP addresses")
	duration := flag.Duration("duration", 24*time.Hour, "publish duration")
	grace := flag.Duration("grace", 2*time.Minute, "final drain timeout")
	rate := flag.Int("rate", 1000, "target messages per second; zero means saturated")
	failedWindow := flag.Uint64("failed-window", 100000, "sequences to hold failed publishes before compacting watermark")
	readyFile := flag.String("ready-file", "", "create this file after the channel is active")
	flag.Parse()
	if *duration <= 0 || *grace <= 0 || *rate < 0 {
		log.Fatal("duration and grace must be positive; rate must not be negative")
	}

	runID := strconv.FormatInt(time.Now().UnixNano(), 36)
	topic := "soak_" + runID
	channel := "ledger"
	prefix := topic + ":"
	state := newLedger(*failedWindow)
	config := nsq.NewConfig()
	config.UserAgent = "rustqueue-soak/1.0"
	config.MsgTimeout = 30 * time.Second
	config.MaxInFlight = 2500

	consumer, err := nsq.NewConsumer(topic, channel, config)
	check(err)
	consumer.SetLogger(log.New(io.Discard, "", 0), nsq.LogLevelError)
	consumer.AddHandler(nsq.HandlerFunc(func(message *nsq.Message) error {
		body := string(message.Body)
		if !strings.HasPrefix(body, prefix) {
			state.recordUnexpected()
			return nil
		}
		sequence, err := strconv.ParseUint(strings.TrimPrefix(body, prefix), 10, 64)
		if err != nil {
			state.recordUnexpected()
		} else {
			state.recordConsume(sequence)
		}
		return nil
	}))
	check(consumer.ConnectToNSQLookupd(*lookup))
	for _, address := range strings.Split(*tcp, ",") {
		check(consumer.ConnectToNSQD(strings.TrimSpace(address)))
	}
	waitConsumer(consumer, *lookup, topic, channel)
	if *readyFile != "" {
		check(os.WriteFile(*readyFile, []byte(topic), 0o600))
	}

	producers := make([]*nsq.Producer, 0)
	for _, address := range strings.Split(*tcp, ",") {
		producer, err := nsq.NewProducer(strings.TrimSpace(address), config)
		check(err)
		producer.SetLogger(log.New(io.Discard, "", 0), nsq.LogLevelError)
		producers = append(producers, producer)
	}
	if len(producers) == 0 {
		log.Fatal("at least one TCP address is required")
	}

	started := time.Now()
	deadline := started.Add(*duration)
	var sequence uint64
	var ticker *time.Ticker
	if *rate > 0 {
		interval := time.Second / time.Duration(*rate)
		if interval <= 0 {
			interval = time.Nanosecond
		}
		ticker = time.NewTicker(interval)
		defer ticker.Stop()
	}
	for time.Now().Before(deadline) {
		if ticker != nil {
			<-ticker.C
		}
		sequence++
		body := []byte(prefix + strconv.FormatUint(sequence, 10))
		published := false
		for offset := range producers {
			producer := producers[(int(sequence)+offset)%len(producers)]
			if producer.Publish(topic, body) == nil {
				published = true
				break
			}
		}
		if published {
			state.recordAck(sequence)
		} else {
			state.recordPublishError(sequence)
		}
	}

	drainDeadline := time.Now().Add(*grace)
	for time.Now().Before(drainDeadline) {
		if state.missingCount() == 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, producer := range producers {
		producer.Stop()
	}
	consumer.Stop()
	<-consumer.StopChan

	result := buildReport(state, topic, time.Since(started))
	check(json.NewEncoder(os.Stdout).Encode(result))
	if result.Acknowledged == 0 || result.Missing != 0 || result.Unexpected != 0 {
		os.Exit(1)
	}
}

func waitConsumer(consumer *nsq.Consumer, lookup, topic, channel string) {
	deadline := time.Now().Add(30 * time.Second)
	endpoint := fmt.Sprintf("http://%s/channels?topic=%s", lookup, url.QueryEscape(topic))
	for time.Now().Before(deadline) {
		if consumer.Stats().Connections > 0 {
			response, err := http.Get(endpoint)
			if err == nil {
				var body struct {
					Channels []string `json:"channels"`
				}
				err = json.NewDecoder(response.Body).Decode(&body)
				response.Body.Close()
				if err == nil {
					for _, current := range body.Channels {
						if current == channel {
							return
						}
					}
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	log.Fatal("consumer did not cross the channel creation barrier")
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
