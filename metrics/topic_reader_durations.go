package metrics

import (
	"maps"
	"sync"

	internalConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
)

type topicReaderDurations struct {
	processing, compression TimerVec
}

const (
	codecLabel   = "codec"
	outcomeLabel = "outcome"
	outcomeOK    = "ok"
	outcomeError = "error"
)

func newTopicReaderDurations(reader Config) topicReaderDurations {
	// TimerVec uses fixed label names, including on registries with counter descriptors.
	format := topicLabels(false)
	names := []string{
		endpointLabel, databaseLabel, topicLabel, consumerLabel, format.readerName,
		codecLabel, outcomeLabel, format.errorType,
	}

	return topicReaderDurations{
		processing:  reader.WithSystem("message").WithSystem("processing").TimerVec("duration", names...),
		compression: reader.WithSystem("compression").TimerVec("duration", names...),
	}
}

func (v topicReaderDurations) bind(info internalConfig.TopicReaderLabels) internalConfig.RecordTopicMessageDurations {
	type key struct {
		topic, codec string
		failed       bool
	}
	type timers struct{ processing, compression Timer }
	var byLabels sync.Map
	format := topicLabels(false)

	return func(topic string, sample internalConfig.TopicMessageDurations) {
		k := key{topic: topic, codec: topicDurationCodec(sample.Codec), failed: sample.Failed}
		entry, ok := byLabels.Load(k)
		if !ok {
			labels := format.values(info)
			labels[topicLabel], labels[codecLabel] = topic, k.codec
			labels[outcomeLabel], labels[format.errorType] = outcomeOK, ""
			if k.failed {
				labels[outcomeLabel], labels[format.errorType] = outcomeError, "decode_error"
			}
			entry, _ = byLabels.LoadOrStore(k, timers{
				processing:  v.processing.With(maps.Clone(labels)),
				compression: v.compression.With(labels),
			})
		}
		t := entry.(timers) //nolint:forcetypeassert // Every cache entry is a pair of timers.
		t.processing.Record(sample.Processing)
		t.compression.Record(sample.Compression)
	}
}

func topicDurationCodec(codec rawtopiccommon.Codec) string {
	switch codec {
	case rawtopiccommon.CodecRaw:
		return "raw"
	case rawtopiccommon.CodecGzip:
		return "gzip"
	case rawtopiccommon.CodecLzop:
		return "lzop"
	case rawtopiccommon.CodecZstd:
		return "zstd"
	default:
		return "unknown"
	}
}
