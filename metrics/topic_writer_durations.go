package metrics

import (
	"maps"
	"sync"
	"time"

	internalConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
)

type topicWriterDurations struct {
	bufferWait, ack, processing, compression TimerVec
}

func newTopicWriterDurations(writer Config) topicWriterDurations {
	format := topicLabels(false)
	names := format.writerNames()
	codecNames := append(names, codecLabel, outcomeLabel, format.errorType)
	message := writer.WithSystem("message")

	return topicWriterDurations{
		bufferWait:  writer.WithSystem("buffer").WithSystem("wait").TimerVec("duration", names...),
		ack:         message.WithSystem("ack").TimerVec("duration", names...),
		processing:  message.WithSystem("processing").TimerVec("duration", codecNames...),
		compression: writer.WithSystem("compression").TimerVec("duration", codecNames...),
	}
}

func (v topicWriterDurations) bind(info internalConfig.TopicWriterLabels, m *internalConfig.TopicWriterMetrics) {
	labels := topicLabels(false).writerLabels(info)
	m.BufferWait = bindWriterTimer(v.bufferWait.With(maps.Clone(labels)))
	m.AckDuration = bindWriterTimer(v.ack.With(maps.Clone(labels)))
	m.Processing = bindWriterCodecTimer(v.processing, labels, "preparation_error")
	m.Compression = bindWriterCodecTimer(v.compression, labels, "encode_error")
}

func bindWriterTimer(timer Timer) func(time.Duration) {
	return func(duration time.Duration) {
		if duration >= 0 {
			timer.Record(duration)
		}
	}
}

func bindWriterCodecTimer(
	vec TimerVec, base map[string]string, failureType string,
) internalConfig.RecordTopicWriterDuration {
	type slot struct {
		once  sync.Once
		timer Timer
	}
	// Each writer has two outcomes per wire codec. Custom codec IDs share the unknown slot.
	var byCodec [rawtopiccommon.CodecZstd + 1]struct{ ok, failed slot }

	return func(codec rawtopiccommon.Codec, duration time.Duration, err error) {
		if duration < 0 {
			return
		}
		if codec < rawtopiccommon.CodecRaw || codec > rawtopiccommon.CodecZstd {
			codec = rawtopiccommon.CodecUNSPECIFIED
		}
		entry := &byCodec[codec].ok
		outcome, errorType := outcomeOK, ""
		if err != nil {
			entry = &byCodec[codec].failed
			outcome, errorType = outcomeError, failureType
		}
		entry.once.Do(func() {
			labels := maps.Clone(base)
			labels[codecLabel] = topicDurationCodec(codec)
			labels[outcomeLabel], labels[topicLabels(false).errorType] = outcome, errorType
			entry.timer = vec.With(labels)
		})
		entry.timer.Record(duration)
	}
}
