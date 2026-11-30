package config

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
)

func TestTopicWriterDurationComposition(t *testing.T) {
	var c Common
	var recorded [2][]time.Duration
	failure := errors.New("preparation failed")
	for i := range recorded {
		AddTopicWriterMetrics(&c, func(TopicWriterLabels) TopicWriterMetrics {
			add := func(duration time.Duration) { recorded[i] = append(recorded[i], duration) }
			addCodec := func(codec rawtopiccommon.Codec, duration time.Duration, err error) {
				require.Equal(t, rawtopiccommon.CodecGzip, codec)
				require.ErrorIs(t, err, failure)
				add(duration)
			}

			return TopicWriterMetrics{BufferWait: add, AckDuration: add, Processing: addCodec, Compression: addCodec}
		})
	}
	m := NewTopicWriterMetricsConfig(&c, "", "").Bind("orders", "writer")
	m.BufferWait(time.Second)
	m.AckDuration(2 * time.Second)
	m.Processing(rawtopiccommon.CodecGzip, 3*time.Second, failure)
	m.Compression(rawtopiccommon.CodecGzip, 4*time.Second, failure)
	for _, samples := range recorded {
		require.Equal(t, []time.Duration{time.Second, 2 * time.Second, 3 * time.Second, 4 * time.Second}, samples)
	}
}

func TestTopicMessageDurationsComposition(t *testing.T) {
	var c Common
	var recorded [2][]TopicMessageDurations
	for i := range recorded {
		AddTopicReaderMetrics(&c, func(TopicReaderLabels, bool) TopicReaderMetrics {
			return TopicReaderMetrics{MessageDurations: func(topic string, durations TopicMessageDurations) {
				require.Equal(t, "/orders", topic)
				recorded[i] = append(recorded[i], durations)
			}}
		})
	}
	sample := TopicMessageDurations{
		Codec: rawtopiccommon.CodecGzip, Processing: time.Second, Compression: time.Millisecond,
	}
	NewTopicReaderMetricsConfig(&c, "", "").Bind("", "", false).MessageDurations("/orders", sample)
	for _, samples := range recorded {
		require.Equal(t, []TopicMessageDurations{sample}, samples)
	}
}

func TestTopicReaderMetricsComposition(t *testing.T) {
	var c Common
	var received, bytes [2]int
	var queued, acknowledged, buffer, credit [2]int64
	var commitOrder []int
	for i := range received {
		AddTopicReaderMetrics(&c, func(labels TopicReaderLabels, listener bool) TopicReaderMetrics {
			require.True(t, listener)
			require.Equal(t, TopicReaderLabels{
				Endpoint: "host:2135", Database: "/db", Consumer: "consumer", ReaderName: "default",
			}, labels)

			return TopicReaderMetrics{
				Received: func(topic string, n int) {
					require.Equal(t, "orders", topic)
					received[i] += n
				},
				ReceivedBytes: func(n int) { bytes[i] += n },
				BindCommit: func(topic string) TopicCommitMetrics {
					require.Equal(t, "orders", topic)
					commitOrder = append(commitOrder, i)

					return TopicCommitMetrics{
						Queued: func(n int64) {
							commitOrder = append(commitOrder, i)
							queued[i] += n
						},
						Acknowledged: func(n int64) {
							commitOrder = append(commitOrder, i)
							acknowledged[i] += n
						},
					}
				},
				BufferMessages: func(n int64) { buffer[i] += n },
				CreditBalance:  func(n int64) { credit[i] += n },
			}
		})
	}
	m := NewTopicReaderMetricsConfig(&c, "host:2135", "a/../db").Bind("consumer", "", true)
	m.Received("orders", 3)
	m.ReceivedBytes(72)
	commit := m.BindCommit("orders")
	commit.Queued(4)
	commit.Acknowledged(2)
	m.BufferMessages(-3)
	m.CreditBalance(72)
	require.Equal(t, [2]int{3, 3}, received)
	require.Equal(t, [2]int{72, 72}, bytes)
	require.Equal(t, [2]int64{4, 4}, queued)
	require.Equal(t, [2]int64{2, 2}, acknowledged)
	require.Equal(t, []int{0, 1, 0, 1, 0, 1}, commitOrder)
	require.Equal(t, [2]int64{-3, -3}, buffer)
	require.Equal(t, [2]int64{72, 72}, credit)
	require.Nil(t, m.Delivered)
	require.Nil(t, m.SessionError)
}

func TestTopicCommitMetricsCompositionKeepsUnsupportedCounterNil(t *testing.T) {
	var c Common
	var queued int64
	for _, pair := range []TopicCommitMetrics{{}, {Queued: func(n int64) { queued += n }}, {}} {
		AddTopicReaderMetrics(&c, func(TopicReaderLabels, bool) TopicReaderMetrics {
			return TopicReaderMetrics{BindCommit: func(string) TopicCommitMetrics { return pair }}
		})
	}
	m := NewTopicReaderMetricsConfig(&c, "", "").Bind("", "", false)
	commits := m.BindCommit("orders")
	require.Nil(t, commits.Acknowledged)
	commits.Queued(3)
	require.EqualValues(t, 3, queued)
}
