package topicwritercommon

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
)

func TestMessageTimingDisabled(t *testing.T) {
	metrics := config.TopicWriterMetrics{BufferWait: func(time.Duration) {}}
	require.Zero(t, testing.AllocsPerRun(30, func() {
		// A nil clock also verifies that disabled timing never reads one.
		if NewMessageTiming(&metrics, nil, false) != nil {
			t.Fatal("allocated timing for a writer with only a buffer wait histogram")
		}
	}))
}

func TestMessageCompressionDuration(t *testing.T) {
	failure := errors.New("encoder failed")
	for _, stage := range []string{"success", "create", "write", "close"} {
		t.Run(stage, func(t *testing.T) {
			clock := clockwork.NewFakeClock()
			encoders := NewMultiEncoder()
			encoders.AddEncoder(rawtopiccommon.CodecGzip, func(io.Writer) (io.WriteCloser, error) {
				clock.Advance(10 * time.Second)
				if stage == "create" {
					return nil, failure
				}

				return &durationTestEncoder{clock: clock, stage: stage, failure: failure}, nil
			})
			var durations []time.Duration
			var observedErr error
			metrics := config.TopicWriterMetrics{
				Compression: func(codec rawtopiccommon.Codec, duration time.Duration, err error) {
					require.Equal(t, rawtopiccommon.CodecGzip, codec)
					durations = append(durations, duration)
					observedErr = err
				},
			}
			for _, source := range []io.Reader{
				&durationTestReader{Reader: strings.NewReader("payload"), clock: clock},
				bytes.NewReader([]byte("payload")),
				bytes.NewBufferString("payload"),
				strings.NewReader("payload"),
			} {
				durations = nil
				msg := NewMessageDataWithContent(PublicMessage{Data: source}, encoders)
				msg.Timing = NewMessageTiming(&metrics, clock, true)
				err := msg.CacheMessageData(rawtopiccommon.CodecGzip)
				if stage == "success" {
					require.NoError(t, err)
					require.NoError(t, msg.CacheMessageData(rawtopiccommon.CodecGzip))
					require.NoError(t, observedErr)
				} else {
					require.ErrorIs(t, err, failure)
				}
				if stage == "create" {
					require.Empty(t, durations)
				} else {
					require.Equal(t, []time.Duration{5 * time.Second}, durations)
					if stage != "success" {
						require.ErrorIs(t, observedErr, failure)
					}
				}
			}
			durations = nil
			raw := NewMessageDataWithContent(PublicMessage{Data: strings.NewReader("raw")}, encoders)
			raw.Timing = NewMessageTiming(&metrics, clock, true)
			require.NoError(t, raw.CacheMessageData(rawtopiccommon.CodecRaw))
			require.Empty(t, durations)
		})
	}
}

type durationTestReader struct {
	io.Reader

	clock *clockwork.FakeClock
}

func (r *durationTestReader) Read(p []byte) (int, error) {
	r.clock.Advance(7 * time.Second)

	return r.Reader.Read(p)
}

type durationTestEncoder struct {
	clock   *clockwork.FakeClock
	stage   string
	failure error
}

func (e *durationTestEncoder) Write(data []byte) (int, error) {
	e.clock.Advance(2 * time.Second)
	if e.stage == "write" {
		return 0, e.failure
	}

	return len(data), nil
}

func (e *durationTestEncoder) Close() error {
	e.clock.Advance(3 * time.Second)
	if e.stage == "close" {
		return e.failure
	}

	return nil
}
