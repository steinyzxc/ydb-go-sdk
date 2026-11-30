package config

import (
	"path"
	"slices"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
)

type TopicWriterLabels struct {
	Endpoint, Database, Topic, WriterName string
}

type TopicWriterMetrics struct {
	Sending                 func(messages, bytes int64)
	Written                 func(count int64)
	SessionError            func(retry bool, err error)
	BufferWait, AckDuration func(time.Duration)
	Processing, Compression RecordTopicWriterDuration
}

type RecordTopicWriterDuration func(codec rawtopiccommon.Codec, duration time.Duration, err error)

func chainWriterDuration(a, b RecordTopicWriterDuration) RecordTopicWriterDuration {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	default:
		return func(codec rawtopiccommon.Codec, duration time.Duration, err error) {
			a(codec, duration, err)
			b(codec, duration, err)
		}
	}
}

type TopicWriterMetricsFactory func(TopicWriterLabels) TopicWriterMetrics

func AddTopicWriterMetrics(c *Common, factory TopicWriterMetricsFactory) {
	if factory != nil {
		c.topicWriterMetrics = append(slices.Clip(c.topicWriterMetrics), factory)
	}
}

type TopicWriterMetricsConfig struct {
	factories          []TopicWriterMetricsFactory
	endpoint, database string
}

func NewTopicWriterMetricsConfig(c *Common, endpoint, database string) TopicWriterMetricsConfig {
	if len(c.topicWriterMetrics) != 0 && database != "" {
		database = path.Clean("/" + database)
	}

	return TopicWriterMetricsConfig{factories: c.topicWriterMetrics, endpoint: endpoint, database: database}
}

func (c TopicWriterMetricsConfig) Bind(topic, writerName string) TopicWriterMetrics {
	if writerName == "" || len(c.factories) == 0 {
		return TopicWriterMetrics{}
	}
	if path.IsAbs(topic) {
		topic = path.Clean(topic)
	} else if topic != "" {
		topic = path.Join(c.database, topic)
	}
	labels := TopicWriterLabels{Endpoint: c.endpoint, Database: c.database, Topic: topic, WriterName: writerName}
	m := c.factories[0](labels)
	for _, factory := range c.factories[1:] {
		next := factory(labels)
		m.Sending = chainMetric(m.Sending, next.Sending)
		m.Written = chainValue(m.Written, next.Written)
		m.SessionError = chainMetric(m.SessionError, next.SessionError)
		m.BufferWait = chainValue(m.BufferWait, next.BufferWait)
		m.AckDuration = chainValue(m.AckDuration, next.AckDuration)
		m.Processing = chainWriterDuration(m.Processing, next.Processing)
		m.Compression = chainWriterDuration(m.Compression, next.Compression)
	}

	return m
}
