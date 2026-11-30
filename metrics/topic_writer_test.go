package metrics

import (
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	internalConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicWriterCounters(t *testing.T) {
	for _, format := range []struct {
		name, prefix, separator, writerName, errorType string
	}{
		{"legacy", "custom_ydb_topic_writer_", "_", "writer_name", "error_type"},
		{"descriptor", "ydb.topic.writer.", ".", "writer.name", "error.type"},
	} {
		t.Run(format.name, func(t *testing.T) {
			details := trace.DetailsAll
			cfg := newTopicTestConfig(&details)
			var registry Config = cfg
			if format.name == "descriptor" {
				registry = topicTestDescriptors{cfg}
			}
			m := topicWriterMetrics(registry)(internalConfig.TopicWriterLabels{
				Endpoint: "node:2135", Database: "/db", Topic: "/db/orders", WriterName: "order processor",
			})
			const large int64 = 1<<53 + 1
			m.Sending(large, 100)
			m.Sending(1, 0)
			m.Sending(0, -1)
			m.Written(0)
			m.Written(large)

			labels := map[string]string{
				"endpoint": "node:2135", "database": "/db", "topic": "/db/orders", format.writerName: "order processor",
			}
			names := []string{"endpoint", "database", "topic", format.writerName}
			vector := func(suffix, unit string) *topicTestVector {
				t.Helper()
				name := format.prefix + strings.ReplaceAll(suffix, ".", format.separator)
				v := cfg.vectors[name]
				require.NotNil(t, v, name)
				if format.name == "descriptor" {
					require.Equal(t, unit, v.unit, name)
				}

				return v
			}
			require.Len(t, cfg.vectors, 4)
			for _, metric := range []struct {
				name, unit string
				adds       []int64
			}{
				{"sending.messages", "{message}", []int64{large, 1}},
				{"sending.bytes", "By", []int64{100}},
				{"written.messages", "{message}", []int64{large}},
			} {
				v := vector(metric.name, metric.unit)
				require.Equal(t, names, v.names)
				require.Equal(t, labels, v.labels)
				require.Equal(t, 1, v.bindings)
				require.Equal(t, metric.adds, v.adds)
				require.Zero(t, v.incs)
			}
			session := vector("session.errors", "{error}")
			require.Equal(t, append(names, "retry_decision", "status_code", format.errorType), session.names)
			m.SessionError(false, nil)
			require.Zero(t, session.bindings)
			errorLabels := maps.Clone(labels)
			errorLabels["retry_decision"] = "retry"
			errorLabels["status_code"], errorLabels[format.errorType] = "Unavailable", "transport_error"
			m.SessionError(true, status.Error(codes.Unavailable, "host disconnected"))
			require.Equal(t, errorLabels, session.labels)
			errorLabels["retry_decision"] = "stop"
			errorLabels["status_code"], errorLabels[format.errorType] = "unknown", "unknown"
			m.SessionError(false, errors.New("unclassified failure"))
			require.Equal(t, errorLabels, session.labels)
			require.Equal(t, 2, session.incs)
		})
	}
}

func TestTopicWriterMetricDetails(t *testing.T) {
	for _, tc := range []struct {
		name              string
		mask              trace.Details
		stream, lifecycle bool
		vectors           int
	}{
		{"disabled", trace.TopicWriterStreamGrpcMessageEvents, false, false, 0},
		{"stream", trace.TopicWriterStreamEvents, true, false, 3},
		{"lifecycle", trace.TopicWriterStreamLifeCycleEvents, false, true, 1},
		{"all", trace.DetailsAll, true, true, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			details := tc.mask
			cfg := newTopicTestConfig(&details)
			factory := topicWriterMetrics(cfg)
			details = ^details
			require.Len(t, cfg.vectors, tc.vectors)
			if tc.stream {
				require.Len(t, cfg.timers, 4)
			} else {
				require.Empty(t, cfg.timers)
			}
			if tc.vectors == 0 {
				require.Nil(t, factory)

				return
			}
			m := factory(internalConfig.TopicWriterLabels{WriterName: "orders"})
			require.Equal(t, tc.stream, m.Sending != nil)
			require.Equal(t, tc.stream, m.Written != nil)
			require.Equal(t, tc.stream, m.BufferWait != nil)
			require.Equal(t, tc.stream, m.AckDuration != nil)
			require.Equal(t, tc.stream, m.Processing != nil)
			require.Equal(t, tc.stream, m.Compression != nil)
			require.Equal(t, tc.lifecycle, m.SessionError != nil)
		})
	}
}

func TestTopicWriterBatchedCounterCapabilities(t *testing.T) {
	details := trace.DetailsAll
	cfg := newTopicTestConfig(&details)
	factory := topicWriterMetrics(cfg)
	info := internalConfig.TopicWriterLabels{WriterName: "orders"}
	var inc topicTestIncCounter
	for _, v := range cfg.vectors {
		v.counter = &inc
	}
	m := factory(info)
	require.Nil(t, m.Sending)
	require.Nil(t, m.Written)
	m.SessionError(false, errors.New("stopped"))
	require.Equal(t, 1, inc.incs)

	var bulk topicTestFloatCounter
	cfg.vectors["custom_ydb_topic_writer_sending_bytes"].counter = &bulk
	m = factory(info)
	m.Sending(8, 205)
	require.Equal(t, []float64{205}, bulk.adds)

	cfg.vectors["custom_ydb_topic_writer_sending_messages"].counter = &bulk
	cfg.vectors["custom_ydb_topic_writer_sending_bytes"].counter = &inc
	cfg.vectors["custom_ydb_topic_writer_written_messages"].counter = &bulk
	m = factory(info)
	m.Sending(3, 104)
	m.Written(2)
	require.Equal(t, []float64{205, 3, 2}, bulk.adds)
	require.Equal(t, 1, inc.incs)
}
