package config

import (
	"path"
	"slices"
)

type TopicWriterLabels struct {
	Endpoint, Database, Topic, WriterName string
}

type TopicWriterMetrics struct {
	Sending      func(messages, bytes int64)
	Written      func(count int64)
	SessionError func(retry bool, err error)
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
	}

	return m
}
