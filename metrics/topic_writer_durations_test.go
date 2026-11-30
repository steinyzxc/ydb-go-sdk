package metrics

import (
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	internalConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicWriterDurationTimers(t *testing.T) {
	details := trace.TopicWriterStreamEvents
	cfg := newTopicTestConfig(&details)
	var common internalConfig.Common
	internalConfig.AddTopicWriterMetrics(&common, topicWriterMetrics(topicTestDescriptors{cfg}))
	binder := internalConfig.NewTopicWriterMetricsConfig(&common, "host:2135", "/db")
	unnamed := binder.Bind("orders", "")
	require.Nil(t, unnamed.BufferWait)
	require.Nil(t, unnamed.AckDuration)
	require.Nil(t, unnamed.Processing)
	require.Nil(t, unnamed.Compression)
	for _, v := range cfg.timers {
		require.Empty(t, v.timers)
	}
	m := binder.Bind("orders", " order writer ")
	names := []string{"endpoint", "database", "topic", "writer_name"}
	base := map[string]string{
		"endpoint": "host:2135", "database": "/db", "topic": "/db/orders", "writer_name": " order writer ",
	}
	require.Len(t, cfg.timers, 4)
	for name, record := range map[string]func(time.Duration){
		"buffer_wait_duration": m.BufferWait, "message_ack_duration": m.AckDuration,
	} {
		v := cfg.timers["custom_ydb_topic_writer_"+name]
		require.NotNil(t, v)
		require.Equal(t, names, v.names)
		record(-time.Second)
		record(0)
		record(3 * time.Millisecond)
		require.Len(t, v.timers, 1)
		require.Equal(t, base, v.timers[0].labels)
		require.Equal(t, []time.Duration{0, 3 * time.Millisecond}, v.timers[0].values)
	}
	for _, metric := range []struct {
		name, failure string
		record        internalConfig.RecordTopicWriterDuration
	}{
		{"message_processing_duration", "preparation_error", m.Processing},
		{"compression_duration", "encode_error", m.Compression},
	} {
		v := cfg.timers["custom_ydb_topic_writer_"+metric.name]
		require.NotNil(t, v)
		require.Equal(t, append(names, "codec", "outcome", "error_type"), v.names)
		metric.record(rawtopiccommon.CodecGzip, -time.Second, nil)
		require.Empty(t, v.timers)
		metric.record(rawtopiccommon.CodecGzip, 0, nil)
		metric.record(rawtopiccommon.CodecGzip, time.Millisecond, nil)
		metric.record(rawtopiccommon.CodecGzip, 2*time.Millisecond, errors.New("unbounded detail"))
		metric.record(-1, time.Second, errors.New("first custom error"))
		metric.record(123456, 2*time.Second, errors.New("second custom error"))
		metric.record(rawtopiccommon.CodecLzop, 3*time.Millisecond, nil)
		metric.record(rawtopiccommon.CodecZstd, 4*time.Millisecond, nil)
		check := func(i int, codec, outcome, errorType string, values ...time.Duration) {
			t.Helper()
			labels := maps.Clone(base)
			labels["codec"], labels["outcome"], labels["error_type"] = codec, outcome, errorType
			require.Equal(t, labels, v.timers[i].labels)
			require.Equal(t, values, v.timers[i].values)
		}
		require.Len(t, v.timers, 5)
		check(0, "gzip", "ok", "", 0, time.Millisecond)
		check(1, "gzip", "error", metric.failure, 2*time.Millisecond)
		check(2, "unknown", "error", metric.failure, time.Second, 2*time.Second)
		check(3, "lzop", "ok", "", 3*time.Millisecond)
		check(4, "zstd", "ok", "", 4*time.Millisecond)
		if metric.name == "message_processing_duration" {
			metric.record(rawtopiccommon.CodecRaw, 5*time.Millisecond, nil)
			check(5, "raw", "ok", "", 5*time.Millisecond)
		}
	}
}

func TestTopicWriterCodecTimerReusesLabels(t *testing.T) {
	record := bindWriterCodecTimer(noopTimerVec{}, map[string]string{"writer_name": "orders"}, "encode_error")
	record(rawtopiccommon.CodecGzip, time.Second, nil)
	require.Zero(t, testing.AllocsPerRun(100, func() { record(rawtopiccommon.CodecGzip, time.Second, nil) }))
}
