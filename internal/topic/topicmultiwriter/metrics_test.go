package topicmultiwriter

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/background"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmultiwriter/partitionchooser"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmultiwriter/stubs"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwritercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwriterinternal"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topictypes"
)

func TestMultiWriterMetricsCountAcceptedPrefix(t *testing.T) {
	ctx := xtest.Context(t)
	client := stubs.NewStubTopicClient(t, stubs.DefaultStubTopicDescription(t))
	var (
		messages, bytes, written atomic.Int64
		childMetrics             config.TopicWriterMetrics
		sessionErr               error
	)
	w := newTestMultiWriterWithCustomWritersFactory(t, client.Describe, metricsWriterFactory(
		func(cfg topicwriterinternal.WriterReconnectorConfig) (writer, error) {
			childMetrics = cfg.Metrics

			return &orderedSeqWriter{writes: make(chan int64, 2), onAckReceivedCallback: cfg.OnAckReceivedCallback}, nil
		},
	), func(cfg *topicwriterinternal.WriterReconnectorConfig) {
		cfg.Metrics.Sending = func(n, size int64) {
			messages.Add(n)
			bytes.Add(size)
		}
		cfg.Metrics.Written = func(n int64) { written.Add(n) }
		cfg.Metrics.SessionError = func(_ bool, err error) { sessionErr = err }
	})
	err := w.Write(ctx, []topicwriterinternal.PublicMessage{
		{SeqNo: 1, Data: strings.NewReader("hello"), Metadata: map[string][]byte{"key": []byte("value")}},
		{SeqNo: 2},
		{SeqNo: 2, Data: strings.NewReader("rejected")},
	})
	require.ErrorIs(t, err, ErrUnorderedSeqNo)
	require.NoError(t, w.Close(ctx))
	require.EqualValues(t, 2, messages.Load())
	require.EqualValues(t, 5, bytes.Load())
	require.EqualValues(t, 2, written.Load())

	require.Nil(t, childMetrics.Sending)
	require.Nil(t, childMetrics.Written)
	require.NotNil(t, childMetrics.SessionError)
	childMetrics.SessionError(true, errTest)
	require.ErrorIs(t, sessionErr, errTest)
}

func TestMultiWriterMetricsCountSplitConfirmations(t *testing.T) {
	for _, tc := range []struct {
		name     string
		routeErr error
	}{
		{name: "remaining message is resent"},
		{name: "remaining message cannot be routed", routeErr: errors.New("cannot route message")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(xtest.Context(t))
			bg := background.NewWorker(ctx, "split metrics test")
			t.Cleanup(func() {
				cancel()
				require.NoError(t, bg.Close(context.Background(), nil))
			})
			var o *orchestrator
			var messages, written int64
			var ackDurations []time.Duration
			clock := clockwork.NewFakeClock()
			unexpectedProcessing := func(rawtopiccommon.Codec, time.Duration, error) {
				t.Fatal("automatic codec preparation belongs to the child")
			}
			cfg := &topicwriterinternal.WriterReconnectorConfig{Metrics: config.TopicWriterMetrics{
				Sending: func(n, _ int64) {
					require.True(t, o.mu.TryLock())
					o.mu.Unlock()
					messages += n
				},
				Written: func(n int64) {
					require.True(t, o.mu.TryLock())
					o.mu.Unlock()
					written += n
				},
				AckDuration: func(duration time.Duration) {
					require.True(t, o.mu.TryLock())
					o.mu.Unlock()
					ackDurations = append(ackDurations, duration)
				},
				SessionError: func(bool, error) {},
				BufferWait:   func(time.Duration) { t.Fatal("the queue had room") },
				Processing:   unexpectedProcessing,
				Compression:  unexpectedProcessing,
			}}
			topicwriterinternal.WithClock(clock)(cfg)
			chooser := partitionchooser.NewBoundPartitionChooser()
			writes := make(chan int64, 1)
			factory := metricsWriterFactory(func(child topicwriterinternal.WriterReconnectorConfig) (writer, error) {
				require.Nil(t, child.Metrics.Sending)
				require.Nil(t, child.Metrics.Written)
				require.Nil(t, child.Metrics.BufferWait)
				require.Nil(t, child.Metrics.AckDuration)
				require.NotNil(t, child.Metrics.Processing)
				require.NotNil(t, child.Metrics.Compression)
				require.NotNil(t, child.Metrics.SessionError)

				return &timedSplitWriter{orderedSeqWriter{lastSeqNo: 2, writes: writes}}, nil
			})
			desc := splitTopicDescription()
			o = newOrchestrator(ctx, cancel, func(context.Context, string) (topictypes.TopicDescription, error) {
				return desc, nil
			}, bg, cfg, &MultiWriterConfig{PartitionChooser: chooser, writersFactory: factory})
			parent := topictypes.PartitionInfo{PartitionID: 0, Active: true}
			o.partitions[0] = &PartitionInfo{PartitionInfo: parent}
			require.NoError(t, chooser.AddNewPartitions(parent))
			for seqNo := int64(1); seqNo <= 3; seqNo++ {
				require.NoError(t, o.pushMessage(ctx, message{MessageWithDataContent: topicwritercommon.MessageWithDataContent{
					PublicMessage: topicwritercommon.PublicMessage{SeqNo: seqNo},
				}}))
				// The probe can confirm a SeqNo committed by an earlier writer. Only
				// messages sent by this writer have a local transport timestamp.
				if seqNo > 1 {
					o.buf.inFlightMessages.Back().Value.Timing.MarkFirstSend(clock.Now())
					clock.Advance(time.Second)
				}
			}

			if tc.routeErr != nil {
				o.partitionChooser = &errorPartitionChooser{err: tc.routeErr}
			}
			err := o.onPartitionSplit(0)
			require.EqualValues(t, 2, written)
			require.Equal(t, []time.Duration{2 * time.Second}, ackDurations)
			if tc.routeErr != nil {
				require.ErrorIs(t, err, tc.routeErr)
				o.stopWithError(err)
				o.onAckReceived(0, 3)
				_, err = o.scheduleResendMessages(0, 3)
				require.ErrorIs(t, err, tc.routeErr)
				require.EqualValues(t, 2, written)
				require.Len(t, ackDurations, 1)
			} else {
				require.NoError(t, err)
				childID := o.buf.inFlightMessages.Front().Value.PartitionID
				child, err := o.writerPool.get(childID)
				require.NoError(t, err)
				require.NoError(t, child.waitInit(ctx, bg.Done()))
				clock.Advance(3 * time.Second)
				require.NoError(t, o.sender.step())
				require.Len(t, writes, 1)
				clock.Advance(time.Second)
				o.onAckReceived(childID, <-writes)
				o.onAckReceived(0, 2)
				require.EqualValues(t, 3, written)
				require.Equal(t, []time.Duration{2 * time.Second, 5 * time.Second}, ackDurations)
			}
			require.EqualValues(t, 3, messages)
		})
	}
}

func TestMultiWriterRecordsCapacityWaitOnlyAfterAdmission(t *testing.T) {
	ctx, cancel := context.WithCancel(xtest.Context(t))
	bg := background.NewWorker(ctx, "queue metrics test")
	t.Cleanup(func() {
		cancel()
		require.NoError(t, bg.Close(context.Background(), nil))
	})
	clock := clockwork.NewFakeClock()
	var waits, processing []time.Duration
	var codecs []rawtopiccommon.Codec
	var prepErrors []error
	cfg := &topicwriterinternal.WriterReconnectorConfig{MaxQueueLen: 1}
	topicwriterinternal.WithClock(clock)(cfg)
	topicwriterinternal.WithCodec(rawtopiccommon.CodecRaw)(cfg)
	cfg.Metrics.BufferWait = func(d time.Duration) { waits = append(waits, d) }
	cfg.Metrics.Processing = func(codec rawtopiccommon.Codec, d time.Duration, err error) {
		codecs = append(codecs, codec)
		if err != nil {
			prepErrors = append(prepErrors, err)

			return
		}
		processing = append(processing, d)
	}
	o := newOrchestrator(ctx, cancel, nil, bg, cfg, &MultiWriterConfig{
		PartitionChooser: partitionchooser.NewByPartitionIDPartitionChooser(),
	})
	o.partitions[0] = &PartitionInfo{}
	var first, second message
	first.SeqNo, second.SeqNo = 1, 2
	reader := &blockingReader{started: make(chan struct{}), release: make(chan struct{})}
	second.Data = reader
	require.NoError(t, o.pushMessage(ctx, first))
	require.Empty(t, waits)

	startBlockedWrite := func(ctx context.Context, msg message) <-chan error {
		blocked := &notifyingDoneContext{Context: ctx, observed: make(chan struct{}, 1)}
		done := make(chan error, 1)
		go func() { done <- o.pushMessage(blocked, msg) }()
		<-blocked.observed // The buffer started timing and is waiting for its slot.

		return done
	}
	cancelCtx, cancelWait := context.WithCancel(ctx)
	cancelled := startBlockedWrite(cancelCtx, second)
	cancelWait()
	require.ErrorIs(t, <-cancelled, context.Canceled)

	accepted := startBlockedWrite(ctx, second)
	clock.Advance(3 * time.Second)
	o.onAckReceived(0, 1)
	<-reader.started
	clock.Advance(5 * time.Second)
	close(reader.release)
	require.NoError(t, <-accepted)
	require.Equal(t, []time.Duration{3 * time.Second}, waits)
	require.Equal(t, []time.Duration{0, 5 * time.Second}, processing)

	rejected := startBlockedWrite(ctx, first)
	clock.Advance(time.Second)
	o.onAckReceived(0, 2)
	require.ErrorIs(t, <-rejected, ErrUnorderedSeqNo)

	readCtx, cancelRead := context.WithCancel(ctx)
	reader = &blockingReader{started: make(chan struct{}), release: make(chan struct{})}
	first.Data = reader
	done := make(chan error, 1)
	go func() { done <- o.pushMessage(readCtx, first) }()
	<-reader.started
	cancelRead()
	close(reader.release)
	require.ErrorIs(t, <-done, context.Canceled)

	require.Len(t, waits, 1)
	require.Len(t, prepErrors, 1)
	require.ErrorIs(t, prepErrors[0], ErrUnorderedSeqNo)
	require.Len(t, codecs, 3)
	for _, codec := range codecs {
		require.Equal(t, rawtopiccommon.CodecRaw, codec)
	}
}

type timedSplitWriter struct{ orderedSeqWriter }

func (w *timedSplitWriter) WriteInternal(
	ctx context.Context,
	messages []topicwritercommon.MessageWithDataContent,
) error {
	topicwritercommon.MarkFirstSend(messages)

	return w.orderedSeqWriter.WriteInternal(ctx, messages)
}

type metricsWriterFactory func(topicwriterinternal.WriterReconnectorConfig) (writer, error)

func (f metricsWriterFactory) Create(cfg topicwriterinternal.WriterReconnectorConfig) (writer, error) {
	return f(cfg)
}
