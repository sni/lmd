package lmd

import (
	"fmt"
	"sync"
	"unique"

	"github.com/klauspost/compress/zstd"
)

const DefaultCompressionMinimumSize = 512

// CompressionMinimumSize sets the minimum number of characters to use compression..
var CompressionMinimumSize = DefaultCompressionMinimumSize

// CompressionLevel sets the minimum number of characters to use compression.
var CompressionLevel = zstd.SpeedDefault

// CompressionThreshold is the minimum ratio threshold to keep compressed data.
var CompressionThreshold = 50.0

// StringContainer wraps large strings.
type StringContainer struct {
	stringData     string
	compressedData []byte
}

// NewStringContainer returns a new StringContainer.
func NewStringContainer(data *string) *StringContainer {
	c := &StringContainer{}
	c.Set(data)

	return c
}

// Set sets the current string.
func (s *StringContainer) Set(data *string) {
	// it only makes sense to compress larger strings
	if len(*data) < CompressionMinimumSize {
		s.stringData = unique.Make(*data).Value()
		s.compressedData = nil

		return
	}
	s.stringData = ""
	compressed, err := compressWithZSTD([]byte(*data))
	if err != nil {
		log.Errorf("%s", err.Error())
		s.stringData = *data
		s.compressedData = nil

		return
	}

	dataLen := len(*data)
	compLen := len(compressed)
	ratio := 100 - (float64(compLen) / float64(dataLen) * 100)

	// only use compressed data if it actually safes space
	if log.IsV(2) {
		log.Tracef("compressed string from %d to %d (%.1f%%) mode:%s min:%d", dataLen, compLen, ratio, CompressionLevel.String(), CompressionMinimumSize)
	}
	if ratio < CompressionThreshold {
		s.stringData = unique.Make(*data).Value()
		s.compressedData = nil
	} else {
		s.compressedData = compressed
	}
}

// String returns the string data.
func (s *StringContainer) String() string {
	if s.compressedData == nil {
		return s.stringData
	}

	return *s.StringRef()
}

// StringRef returns the string data.
// StringLargeChanged reports whether the container's value differs from data.
// It avoids decompression: an empty container always counts as changed, a
// compressed one cannot be compared cheaply, so it is treated as changed.
func (s *StringContainer) StringLargeChanged(data string) bool {
	return s.stringData == "" || s.stringData != data
}

func (s *StringContainer) StringRef() *string {
	if s.compressedData == nil {
		return &s.stringData
	}
	decoder, err := zstdDecoder()
	if err != nil {
		log.Errorf("failed to create compressed reader: %s", err.Error())
		str := ""

		return &str
	}
	buf, err := decoder.DecodeAll(s.compressedData, nil)
	if err != nil {
		log.Errorf("failed to read compressed data: %s", err.Error())
		str := ""

		return &str
	}

	str := string(buf)

	return &str
}

// zstdConcurrency limits the retained encoder memory, compressing takes only microseconds.
const zstdConcurrency = 4

// zstd encoders and decoders are expensive to create (megabytes of buffers), but EncodeAll/DecodeAll are safe to share.
var (
	zstdEncoders sync.Map // zstd.EncoderLevel -> *zstd.Encoder
	zstdDecoder  = sync.OnceValues(func() (*zstd.Decoder, error) { return zstd.NewReader(nil) })
)

func zstdEncoder(level zstd.EncoderLevel) (*zstd.Encoder, error) {
	if enc, ok := zstdEncoders.Load(level); ok {
		return enc.(*zstd.Encoder), nil //nolint:forcetypeassert // only encoders are stored
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(level), zstd.WithEncoderConcurrency(zstdConcurrency))
	if err != nil {
		return nil, fmt.Errorf("compress error: %s", err.Error())
	}
	actual, loaded := zstdEncoders.LoadOrStore(level, enc)
	if loaded {
		_ = enc.Close() // lost the race, drop the duplicate encoder
	}

	return actual.(*zstd.Encoder), nil //nolint:forcetypeassert // only encoders are stored
}

func compressWithZSTD(input []byte) ([]byte, error) {
	encoder, err := zstdEncoder(CompressionLevel)
	if err != nil {
		return nil, err
	}

	return encoder.EncodeAll(input, nil), nil
}
