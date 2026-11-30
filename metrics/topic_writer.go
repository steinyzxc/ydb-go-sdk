package metrics

import (
	"maps"

	internalConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func topicWriterMetrics(cfg Config) internalConfig.TopicWriterMetricsFactory {
	writer := cfg.WithSystem("topic").WithSystem("writer")
	details := writer.Details() & (trace.TopicWriterStreamEvents | trace.TopicWriterStreamLifeCycleEvents)
	if details == 0 {
		return nil
	}

	counter, format := topicCounters(writer, "ydb.topic.writer.")
	names := format.writerNames()
	var messages, bytes, written, sessionErrors CounterVec
	var durations topicWriterDurations
	if details&trace.TopicWriterStreamEvents != 0 {
		messages = counter("sending", "messages", messageUnit, names...)
		bytes = counter("sending", "bytes", byteUnit, names...)
		written = counter("written", "messages", messageUnit, names...)
		durations = newTopicWriterDurations(writer)
	}
	if details&trace.TopicWriterStreamLifeCycleEvents != 0 {
		sessionErrors = counter("session", "errors", "{error}",
			append(names, "retry_decision", "status_code", format.errorType)...)
	}

	return func(info internalConfig.TopicWriterLabels) (m internalConfig.TopicWriterMetrics) {
		labels := format.writerLabels(info)
		if messages != nil {
			m.Sending = bindTopicSending(messages.With(maps.Clone(labels)), bytes.With(maps.Clone(labels)))
			m.Written = bindTopicCounter(written.With(maps.Clone(labels)))
			durations.bind(info, &m)
		}
		if sessionErrors != nil {
			m.SessionError = bindTopicSessionErrors(sessionErrors, labels, format.errorType)
		}

		return m
	}
}

func (f topicLabelFormat) writerNames() []string {
	return []string{endpointLabel, databaseLabel, topicLabel, f.writerName}
}

func (f topicLabelFormat) writerLabels(info internalConfig.TopicWriterLabels) map[string]string {
	return map[string]string{
		endpointLabel: info.Endpoint, databaseLabel: info.Database,
		topicLabel: info.Topic, f.writerName: info.WriterName,
	}
}

func bindTopicSending(messages, bytes Counter) func(int64, int64) {
	addMessages, addBytes := bindTopicCounter(messages), bindTopicCounter(bytes)
	if addMessages == nil && addBytes == nil {
		return nil
	}

	return func(n, size int64) {
		if addMessages != nil {
			addMessages(n)
		}
		if addBytes != nil {
			addBytes(size)
		}
	}
}
