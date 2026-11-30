package topicmultiwriter

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/background"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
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
				SessionError: func(bool, error) {},
			}}
			chooser := partitionchooser.NewBoundPartitionChooser()
			writes := make(chan int64, 1)
			factory := metricsWriterFactory(func(child topicwriterinternal.WriterReconnectorConfig) (writer, error) {
				require.Nil(t, child.Metrics.Sending)
				require.Nil(t, child.Metrics.Written)
				require.NotNil(t, child.Metrics.SessionError)

				return &orderedSeqWriter{lastSeqNo: 2, writes: writes}, nil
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
			}

			if tc.routeErr != nil {
				o.partitionChooser = &errorPartitionChooser{err: tc.routeErr}
			}
			err := o.onPartitionSplit(0)
			require.EqualValues(t, 2, written)
			if tc.routeErr != nil {
				require.ErrorIs(t, err, tc.routeErr)
				o.stopWithError(err)
				o.onAckReceived(0, 3)
				_, err = o.scheduleResendMessages(0, 3)
				require.ErrorIs(t, err, tc.routeErr)
				require.EqualValues(t, 2, written)
			} else {
				require.NoError(t, err)
				childID := o.buf.inFlightMessages.Front().Value.PartitionID
				child, err := o.writerPool.get(childID)
				require.NoError(t, err)
				require.NoError(t, child.waitInit(ctx, bg.Done()))
				require.NoError(t, o.sender.step())
				require.Len(t, writes, 1)
				o.onAckReceived(childID, <-writes)
				o.onAckReceived(0, 2)
				require.EqualValues(t, 3, written)
			}
			require.EqualValues(t, 3, messages)
		})
	}
}

type metricsWriterFactory func(topicwriterinternal.WriterReconnectorConfig) (writer, error)

func (f metricsWriterFactory) Create(cfg topicwriterinternal.WriterReconnectorConfig) (writer, error) {
	return f(cfg)
}
