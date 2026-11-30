package topicreadercommon

import (
	"io"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
)

func (s *oneTimeReader) measureDurations(
	record config.RecordTopicMessageDurations, topic string, codec rawtopiccommon.Codec, preparation time.Duration,
) {
	makeDecoder := s.readerMaker
	s.readerMaker = func() io.Reader {
		start := time.Now()
		decoder := makeDecoder()

		return &timedDecoder{
			decoder: decoder,
			record:  record,
			topic:   topic,
			durations: config.TopicMessageDurations{
				Codec: codec, Processing: preparation, Compression: time.Since(start),
			},
		}
	}
}

type timedDecoder struct {
	decoder   io.Reader
	record    config.RecordTopicMessageDurations
	topic     string
	durations config.TopicMessageDurations
}

func (r *timedDecoder) Read(p []byte) (int, error) {
	start := time.Now()
	n, err := r.decoder.Read(p)
	r.durations.Compression += time.Since(start)

	return n, err
}

func (r *timedDecoder) finish(err error) {
	// A decoder setup error can wrap io.EOF. Only the exact EOF indicates success to io.Reader callers.
	r.durations.Failed = err != io.EOF //nolint:errorlint
	r.durations.Processing += r.durations.Compression
	r.record(r.topic, r.durations)
}
