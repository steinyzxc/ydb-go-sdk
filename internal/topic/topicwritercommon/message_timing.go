package topicwritercommon

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
)

// MessageTiming is shared by queue entries, transport attempts and partition writers
// for the same logical message.
type MessageTiming struct {
	metrics            *config.TopicWriterMetrics
	clock              interface{ Now() time.Time }
	processingStart    time.Time
	processAtAdmission bool
	processed          atomic.Bool

	mu        sync.Mutex
	firstSend time.Time
	sent      bool
	acked     bool
}

func NewMessageTiming(
	metrics *config.TopicWriterMetrics, clock interface{ Now() time.Time }, processAtAdmission bool,
) *MessageTiming {
	timings := NewMessageTimings(metrics, clock, processAtAdmission, 1)
	if len(timings) == 0 {
		return nil
	}

	return &timings[0]
}

// NewMessageTimings starts a batch at the shared queue-capacity acquisition time.
func NewMessageTimings(
	metrics *config.TopicWriterMetrics, clock interface{ Now() time.Time }, processAtAdmission bool, count int,
) []MessageTiming {
	if metrics.Processing == nil && metrics.Compression == nil && metrics.AckDuration == nil {
		return nil
	}
	var start time.Time
	if metrics.Processing != nil {
		start = clock.Now()
	}
	timings := make([]MessageTiming, count)
	for i := range timings {
		timings[i] = MessageTiming{
			metrics: metrics, clock: clock, processingStart: start, processAtAdmission: processAtAdmission,
		}
	}

	return timings
}

func (t *MessageTiming) FinishProcessing(codec rawtopiccommon.Codec, err error) {
	if t != nil && t.metrics.Processing != nil {
		t.finishProcessingAt(codec, err, t.clock.Now())
	}
}

func (t *MessageTiming) finishProcessingAt(codec rawtopiccommon.Codec, err error, at time.Time) {
	if t.processed.CompareAndSwap(false, true) {
		t.metrics.Processing(codec, max(at.Sub(t.processingStart), 0), err)
	}
}

func FinishBatchAdmission(timings []MessageTiming, codec rawtopiccommon.Codec, err error) {
	if len(timings) == 0 || timings[0].metrics.Processing == nil {
		return
	}
	at := timings[0].clock.Now()
	for i := range timings {
		timings[i].finishProcessingAt(codec, err, at)
	}
}

func FinishRequestPreparation(messages []MessageWithDataContent, codec rawtopiccommon.Codec) {
	var at time.Time
	for i := range messages {
		t := messages[i].Timing
		if t == nil || t.metrics.Processing == nil || t.processAtAdmission || t.processed.Load() {
			continue
		}
		if at.IsZero() {
			at = t.clock.Now()
		}
		t.finishProcessingAt(codec, nil, at)
	}
}

// MarkFirstSend is called immediately before the transport call for the chunk containing this message.
func (t *MessageTiming) MarkFirstSend(now time.Time) {
	if t == nil || t.metrics.AckDuration == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.sent {
		t.sent = true
		t.firstSend = now
	}
}

func (t *MessageTiming) AckDuration(now time.Time) (time.Duration, bool) {
	if t == nil || t.metrics.AckDuration == nil {
		return 0, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.sent || t.acked {
		return 0, false
	}
	t.acked = true

	return max(now.Sub(t.firstSend), 0), true
}

// MarkFirstSend records one transport timestamp for all messages in the same chunk.
func MarkFirstSend(messages []MessageWithDataContent) {
	var now time.Time
	for i := range messages {
		timing := messages[i].Timing
		if timing == nil || timing.metrics.AckDuration == nil {
			continue
		}
		if now.IsZero() {
			now = timing.clock.Now()
		}
		timing.MarkFirstSend(now)
	}
}
