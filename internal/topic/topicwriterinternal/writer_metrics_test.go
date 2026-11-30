package topicwriterinternal

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestWriterMetricsAdmissionAndAck(t *testing.T) {
	var (
		w       *WriterReconnector
		sending [][2]int64
		written []int64
	)
	w = newTestWriterStopped(
		WithCodec(rawtopiccommon.CodecGzip),
		WithMaxQueueLen(4),
		WithErrOnQueueFull(true),
		func(cfg *WriterReconnectorConfig) {
			cfg.Metrics.Sending = func(messages, bytes int64) {
				require.True(t, w.m.TryLock())
				w.m.Unlock()
				sending = append(sending, [2]int64{messages, bytes})
			}
			cfg.Metrics.Written = func(count int64) {
				require.True(t, w.queue.m.TryLock())
				w.queue.m.Unlock()
				written = append(written, count)
			}
		},
	)
	w.firstConnectionHandled.Store(true)
	ctx := xtest.Context(t)
	const payload = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	require.NoError(t, w.Write(ctx, []PublicMessage{
		{SeqNo: 1, Data: strings.NewReader(payload), Metadata: map[string][]byte{"key": []byte("value")}},
		{SeqNo: 2, Data: strings.NewReader("ab")},
		{SeqNo: 3},
	}))
	require.NoError(t, w.Write(ctx, nil))
	readErr := errors.New("cannot read payload")
	require.ErrorIs(t, w.Write(ctx, []PublicMessage{{SeqNo: 4, Data: iotest.ErrReader(readErr)}}), readErr)
	require.ErrorIs(t, w.Write(ctx, newTestMessages(3)), errAddUnorderedMessages)
	require.NoError(t, w.WriteInternal(ctx, newTestMessagesWithContent(4)))
	require.ErrorIs(t, w.Write(ctx, newTestMessages(5)), ErrPublicQueueIsFull)

	for range 2 {
		messages, err := w.queue.GetMessagesForSend(ctx)
		require.NoError(t, err)
		require.Len(t, messages, 4)
		w.queue.ResetSentProgress()
	}
	require.Equal(t, [][2]int64{{3, int64(len(payload) + 2)}}, sending)
	require.ErrorIs(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{
		{SeqNo: 1, MessageWriteStatus: rawtopicwriter.MessageWriteStatus{Type: rawtopicwriter.WriteStatusTypeWritten}},
		{SeqNo: 2, MessageWriteStatus: rawtopicwriter.MessageWriteStatus{Type: rawtopicwriter.WriteStatusTypeSkipped}},
		{SeqNo: 3, MessageWriteStatus: rawtopicwriter.MessageWriteStatus{Type: rawtopicwriter.WriteStatusTypeWrittenInTx}},
		{SeqNo: 99},
	}), errAckUnexpectedMessage)
	require.ErrorIs(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 1}}), errAckUnexpectedMessage)
	require.NoError(t, w.close(ctx, io.EOF))
	require.Equal(t, []int64{3}, written)
}

func TestWriterMetricsAdmissionBeforeSyncAck(t *testing.T) {
	ctx, cancel := context.WithCancel(xtest.Context(t))
	defer cancel()
	var sent, written int64
	w := newTestWriterStopped(WithWaitAckOnWrite(true), func(cfg *WriterReconnectorConfig) {
		cfg.Metrics.Sending = func(messages, _ int64) {
			sent += messages
			cancel()
		}
		cfg.Metrics.Written = func(count int64) { written += count }
	})
	w.firstConnectionHandled.Store(true)
	err := w.Write(ctx, newTestMessages(1))
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, ErrPublicMessagesPutToInternalQueueBeforeError)
	require.ErrorIs(t, w.Write(ctx, newTestMessages(2)), context.Canceled)
	require.EqualValues(t, 1, sent)
	require.Zero(t, written)
	require.NoError(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 1}}))
	require.EqualValues(t, 1, written)
}

func TestWriterMetricsSessionFailure(t *testing.T) {
	sessionErr := xerrors.Transport(status.Error(codes.Canceled, "canceled by server"))
	for _, tt := range []struct {
		name        string
		options     []PublicWriterOption
		codecs      rawtopiccommon.SupportedCodecs
		fail        func(*testing.T, *testEnv)
		wantErr     error
		wantSession bool
	}{
		{
			name:        "send",
			wantErr:     sessionErr,
			wantSession: true,
			fail: func(t *testing.T, e *testEnv) {
				e.stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicwriter.WriteRequest{})).Return(sessionErr)
				require.NoError(t, e.writer.Write(e.ctx, newTestMessages(1)))
			},
		},
		{
			name:        "receive",
			wantErr:     sessionErr,
			wantSession: true,
			fail: func(_ *testing.T, e *testEnv) {
				e.sendFromServerChannel <- sendFromServerResponse{err: sessionErr}
			},
		},
		{
			name:        "unexpected ack",
			wantErr:     errAckUnexpectedMessage,
			wantSession: true,
			fail: func(_ *testing.T, e *testEnv) {
				e.sendFromServer(&rawtopicwriter.WriteResult{Acks: []rawtopicwriter.WriteAck{{SeqNo: 99}}})
			},
		},
		{
			name:    "local encoder returning transport error",
			wantErr: sessionErr,
			options: []PublicWriterOption{
				WithAutoCodec(),
				WithAddEncoder(rawtopiccommon.CodecGzip, func(io.Writer) (io.WriteCloser, error) {
					return nil, sessionErr
				}),
			},
			codecs: rawtopiccommon.SupportedCodecs{rawtopiccommon.CodecGzip},
			fail: func(t *testing.T, e *testEnv) {
				require.NoError(t, e.writer.Write(e.ctx, newTestMessages(1)))
			},
		},
		{
			name:    "local request preparation",
			wantErr: errDiffetentTransactions,
			fail: func(t *testing.T, e *testEnv) {
				messages := newTestMessages(1, 2)
				messages[1].Tx = &struct{ tx.Transaction }{}
				require.NoError(t, e.writer.Write(e.ctx, messages))
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var events []writerSessionMetric
			var policyErr error
			cfg := func(cfg *WriterReconnectorConfig) {
				cfg.Metrics.SessionError = func(retry bool, err error) {
					events = append(events, writerSessionMetric{retry, err})
				}
				cfg.RetrySettings.CheckError = func(args topic.PublicCheckErrorRetryArgs) topic.PublicCheckRetryResult {
					policyErr = args.Error

					return topic.PublicRetryDecisionStop
				}
			}
			e := newTestEnv(t, &testEnvOptions{writerOptions: append(tt.options, cfg), topicCodecs: tt.codecs})
			tt.fail(t, e)
			xtest.WaitChannelClosed(t, e.writer.background.Done())
			require.ErrorIs(t, policyErr, tt.wantErr)
			if tt.wantSession {
				require.Equal(t, []writerSessionMetric{{retry: false, err: policyErr}}, events)
			} else {
				require.Empty(t, events)
			}
		})
	}
}

func TestWriterMetricsConnectionRetry(t *testing.T) {
	connectErr := xerrors.Retryable(errors.New("connect failed"))
	initErr := errors.New("init failed")
	for _, name := range []string{"retry", "close during backoff"} {
		t.Run(name, func(t *testing.T) {
			clock := clockwork.NewFakeClock()
			stream := NewMockRawTopicWriterStream(gomock.NewController(t))
			if name == "retry" {
				stream.EXPECT().Endpoint().Return(nil)
				stream.EXPECT().Send(gomock.Any()).Return(nil)
				stream.EXPECT().Recv().Return(nil, initErr)
				stream.EXPECT().CloseSend().Return(nil)
			}
			var events []writerSessionMetric
			attempts := 0
			connect := func(context.Context, *trace.Topic) (RawTopicWriterStream, error) {
				attempts++
				if attempts == 1 {
					return nil, connectErr
				}

				return stream, nil
			}
			w := newTestWriterStopped(WithClock(clock), WithConnectFunc(connect), func(cfg *WriterReconnectorConfig) {
				cfg.Metrics.SessionError = func(retry bool, err error) {
					events = append(events, writerSessionMetric{retry, err})
				}
			})
			ctx := xtest.Context(t)
			w.start()
			require.NoError(t, clock.BlockUntilContext(ctx, 1))
			if name == "retry" {
				clock.Advance(time.Minute)
				require.ErrorIs(t, w.WaitInit(ctx), initErr)
				require.Equal(t, []writerSessionMetric{{true, connectErr}, {false, initErr}}, events)
				require.Equal(t, 2, attempts)
			} else {
				require.NoError(t, w.Close(ctx))
				require.Empty(t, events)
				require.Equal(t, 1, attempts)
			}
		})
	}
}

type writerSessionMetric struct {
	retry bool
	err   error
}
