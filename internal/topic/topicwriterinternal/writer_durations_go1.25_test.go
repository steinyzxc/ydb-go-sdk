//go:build go1.25

package topicwriterinternal

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicwriter"
)

func TestWriterDurationsBufferWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var waits []time.Duration
		w := newTestWriterStopped(WithMaxQueueLen(1), func(cfg *WriterReconnectorConfig) {
			cfg.Metrics.BufferWait = func(duration time.Duration) { waits = append(waits, duration) }
		})
		t.Cleanup(func() { _ = w.close(context.Background(), io.EOF) })
		w.firstConnectionHandled.Store(true)
		ctx := t.Context()
		require.NoError(t, w.Write(ctx, newTestMessages(1)))
		require.Empty(t, waits)

		w.cfg.ErrOnQueueFull = true
		require.ErrorIs(t, w.Write(ctx, newTestMessages(2)), ErrPublicQueueIsFull)
		w.cfg.ErrOnQueueFull = false
		waitCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.ErrorIs(t, w.Write(waitCtx, newTestMessages(2)), context.DeadlineExceeded)
		require.Empty(t, waits)

		done := make(chan error, 1)
		readErr := errors.New("unreadable")
		go func() { done <- w.Write(ctx, []PublicMessage{{SeqNo: 2, Data: iotest.ErrReader(readErr)}}) }()
		synctest.Wait()
		time.Sleep(3 * time.Second)
		require.NoError(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 1}}))
		require.ErrorIs(t, <-done, readErr)
		require.Empty(t, waits)

		require.NoError(t, w.Write(ctx, newTestMessages(3)))
		w.cfg.WaitServerAck = true
		go func() { done <- w.Write(ctx, newTestMessages(4)) }()
		synctest.Wait()
		time.Sleep(5 * time.Second)
		require.NoError(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 3}}))
		synctest.Wait()
		require.Equal(t, []time.Duration{5 * time.Second}, waits)
		require.NoError(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 4}}))
		require.NoError(t, <-done)
	})
}

func TestWriterDurationsForcedProcessingStartsAfterCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var processing []time.Duration
		options := func(cfg *WriterReconnectorConfig) {
			cfg.Metrics.Processing = func(codec rawtopiccommon.Codec, duration time.Duration, err error) {
				require.Equal(t, rawtopiccommon.CodecGzip, codec)
				require.NoError(t, err)
				processing = append(processing, duration)
			}
		}
		w := newTestWriterStopped(WithCodec(rawtopiccommon.CodecGzip), WithMaxQueueLen(1), options)
		t.Cleanup(func() { _ = w.close(context.Background(), io.EOF) })
		require.True(t, w.semaphore.TryAcquire(1))
		done := make(chan error, 1)
		go func() { done <- w.Write(t.Context(), newTestMessages(1)) }()
		synctest.Wait()
		time.Sleep(7 * time.Second)
		w.semaphore.Release(1)
		synctest.Wait()
		time.Sleep(2 * time.Second)
		w.onWriterChange(&SingleStreamWriter{})
		require.NoError(t, <-done)
		require.Equal(t, []time.Duration{2 * time.Second}, processing)
	})
}
