package metrics

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	internalConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicReaderDurationTimers(t *testing.T) {
	for _, tc := range []struct {
		name        string
		details     trace.Details
		consumer    string
		listener    bool
		descriptors bool
	}{
		{name: "pull", details: trace.TopicReaderMessageEvents, consumer: "workers"},
		{name: "listener descriptors", details: trace.TopicListenerStreamEvents, listener: true, descriptors: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := newTopicTestConfig(&tc.details)
			var registry Config = cfg
			if tc.descriptors {
				registry = topicTestDescriptors{cfg}
			}
			info := internalConfig.TopicReaderLabels{
				Endpoint: "node:2135", Database: "/db", Consumer: tc.consumer, ReaderName: "billing",
			}
			record := topicReaderMetrics(registry)(info, tc.listener).MessageDurations
			sample := internalConfig.TopicMessageDurations{Processing: 3 * time.Second, Compression: time.Second}
			for _, codec := range []rawtopiccommon.Codec{
				rawtopiccommon.CodecGzip, rawtopiccommon.CodecGzip, rawtopiccommon.CodecZstd, rawtopiccommon.CodecLzop,
			} {
				sample.Codec = codec
				record("/orders", sample)
			}
			sample.Failed = true
			for _, codec := range []rawtopiccommon.Codec{rawtopiccommon.CodecGzip, 12345, 43121} {
				sample.Codec = codec
				record("/orders", sample)
			}
			record("/shipments", sample)
			require.Len(t, cfg.timers, 2)
			for name, value := range map[string]time.Duration{
				"custom_ydb_topic_reader_message_processing_duration": sample.Processing,
				"custom_ydb_topic_reader_compression_duration":        sample.Compression,
			} {
				vec := cfg.timers[name]
				require.NotNil(t, vec, name)
				require.Equal(t, []string{
					"endpoint", "database", "topic", "consumer", "reader_name", "codec", "outcome", "error_type",
				}, vec.names)
				check := func(i int, topic, codec, outcome, errorType string, count int) {
					t.Helper()
					timer := vec.timers[i]
					require.Equal(t, map[string]string{
						"endpoint": info.Endpoint, "database": info.Database,
						"consumer": tc.consumer, "reader_name": info.ReaderName,
						"topic": topic, "codec": codec, "outcome": outcome, "error_type": errorType,
					}, timer.labels)
					require.Len(t, timer.values, count)
					for _, got := range timer.values {
						require.Equal(t, value, got)
					}
				}
				require.Len(t, vec.timers, 6)
				check(0, "/orders", "gzip", "ok", "", 2)
				check(1, "/orders", "zstd", "ok", "", 1)
				check(2, "/orders", "lzop", "ok", "", 1)
				check(3, "/orders", "gzip", "error", "decode_error", 1)
				check(4, "/orders", "unknown", "error", "decode_error", 2)
				check(5, "/shipments", "unknown", "error", "decode_error", 1)
			}
		})
	}
}

func TestTopicReaderDurationsReuseLabels(t *testing.T) {
	vec := topicReaderDurations{processing: noopTimerVec{}, compression: noopTimerVec{}}
	record := vec.bind(internalConfig.TopicReaderLabels{})
	sample := internalConfig.TopicMessageDurations{Codec: rawtopiccommon.CodecGzip}
	record("/orders", sample)
	require.Zero(t, testing.AllocsPerRun(100, func() { record("/orders", sample) }))
}

func (c topicTestConfig) TimerVec(name string, names ...string) TimerVec {
	v := &topicTestTimerVector{names: names}
	c.timers[c.scope+"_"+name] = v

	return v
}

type topicTestTimerVector struct {
	names  []string
	timers []*topicTestTimer
}

func (v *topicTestTimerVector) With(labels map[string]string) Timer {
	timer := &topicTestTimer{labels: labels}
	v.timers = append(v.timers, timer)

	return timer
}

type topicTestTimer struct {
	labels map[string]string
	values []time.Duration
}

func (t *topicTestTimer) Record(value time.Duration) { t.values = append(t.values, value) }
