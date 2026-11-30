package topicwriterinternal

import (
	"errors"
	"testing"
	"testing/iotest"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
)

func TestWriterDurationsSplitSendAndAck(t *testing.T) {
	var (
		w          *WriterReconnector
		processing []time.Duration
		acks       []time.Duration
	)
	clock := clockwork.NewFakeClock()
	w = newTestWriterStopped(WithAutoCodec(), WithClock(clock), func(cfg *WriterReconnectorConfig) {
		cfg.Metrics.Processing = func(codec rawtopiccommon.Codec, duration time.Duration, err error) {
			require.NoError(t, err)
			require.Equal(t, rawtopiccommon.CodecGzip, codec)
			processing = append(processing, duration)
		}
		cfg.Metrics.AckDuration = func(duration time.Duration) {
			require.True(t, w.queue.m.TryLock())
			w.queue.m.Unlock()
			acks = append(acks, duration)
		}
	})
	w.firstConnectionHandled.Store(true)
	ctx := xtest.Context(t)
	require.NoError(t, w.Write(ctx, newTestMessages(1, 2, 3)))
	require.Empty(t, processing)
	clock.Advance(2 * time.Second)
	messages, err := w.queue.GetMessagesForSend(ctx)
	require.NoError(t, err)
	stream := NewMockRawTopicWriterStream(gomock.NewController(t))
	sendErr := errors.New("second chunk failed")
	stream.EXPECT().Send(gomock.Any()).DoAndReturn(func(msg rawtopicwriter.ClientMessage) error {
		require.EqualValues(t, 1, msg.(*rawtopicwriter.WriteRequest).Messages[0].SeqNo)
		clock.Advance(3 * time.Second)

		return nil
	})
	stream.EXPECT().Send(gomock.Any()).DoAndReturn(func(msg rawtopicwriter.ClientMessage) error {
		require.EqualValues(t, 2, msg.(*rawtopicwriter.WriteRequest).Messages[0].SeqNo)
		clock.Advance(4 * time.Second)

		return sendErr
	})
	_, err = sendMessagesToStream(stream, 1, rawtopiccommon.CodecGzip, messages)
	require.ErrorIs(t, err, sendErr)
	_, sent := messages[2].Timing.AckDuration(clock.Now())
	require.False(t, sent, "the failed chunk never reached the third message")
	require.Equal(t, []time.Duration{2 * time.Second, 2 * time.Second, 2 * time.Second}, processing)

	clock.Advance(time.Second)
	w.queue.ResetSentProgress()
	messages, err = w.queue.GetMessagesForSend(ctx)
	require.NoError(t, err)
	stream.EXPECT().Send(gomock.Any()).Return(nil).Times(3)
	_, err = sendMessagesToStream(stream, 1, rawtopiccommon.CodecGzip, messages)
	require.NoError(t, err)
	clock.Advance(2 * time.Second)
	mixed := []rawtopicwriter.WriteAck{{SeqNo: 1}, {SeqNo: 2}, {SeqNo: 99}}
	require.ErrorIs(t, w.queue.AcksReceived(mixed), errAckUnexpectedMessage)
	require.ErrorIs(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 1}}), errAckUnexpectedMessage)
	require.NoError(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 3}}))
	require.Equal(t, []time.Duration{10 * time.Second, 7 * time.Second, 2 * time.Second}, acks)
	require.Len(t, processing, 3)
}

func TestWriterDurationsSynchronousPreparationError(t *testing.T) {
	var errorsSeen []error
	w := newTestWriterStopped(func(cfg *WriterReconnectorConfig) {
		cfg.Metrics.Processing = func(codec rawtopiccommon.Codec, _ time.Duration, err error) {
			require.Equal(t, rawtopiccommon.CodecRaw, codec)
			errorsSeen = append(errorsSeen, err)
		}
	})
	w.firstConnectionHandled.Store(true)
	readErr := errors.New("read error")
	ctx := xtest.Context(t)
	require.ErrorIs(t, w.Write(ctx, []PublicMessage{{SeqNo: 1, Data: iotest.ErrReader(readErr)}}), readErr)
	require.NoError(t, w.Write(ctx, newTestMessages(2)))
	require.ErrorIs(t, w.Write(ctx, newTestMessages(2)), errAddUnorderedMessages)
	require.Len(t, errorsSeen, 3)
	require.ErrorIs(t, errorsSeen[0], readErr)
	require.NoError(t, errorsSeen[1])
	require.ErrorIs(t, errorsSeen[2], errAddUnorderedMessages)
}
