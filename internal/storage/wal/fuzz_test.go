package wal

import (
	"bufio"
	"bytes"
	"math"
	"slices"
	"testing"
)

// Any payload either fails to decode or decodes to a record that encodes
// back to the same bytes. Followers decode frames read off the network,
// and replay decodes whatever a crash left on disk.
func FuzzDecodePayload(f *testing.F) {
	f.Add(encodePayload(1, OpInsert, 7, []float32{1, 2}, nil))
	f.Add(encodePayload(2, OpDelete, 7, nil, nil))
	f.Add(encodePayload(3, OpMeta, 9, nil, []byte(`{"a":"b"}`)))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, payload []byte) {
		rec, err := decodePayload(payload)
		if err != nil {
			return
		}
		again := encodePayload(rec.Seq, rec.Op, rec.ID, rec.Vector, rec.Extra)
		if !bytes.Equal(again, payload) {
			t.Fatalf("decoded %+v, which encodes to different bytes", rec)
		}
	})
}

// A frame written by EncodeRecord reads back as the same record.
func FuzzRecordRoundTrip(f *testing.F) {
	f.Add(uint64(1), uint8(OpInsert), uint64(7), []byte{0, 0, 128, 63}, []byte("x"))
	f.Fuzz(func(t *testing.T, seq uint64, op uint8, id uint64, raw, extra []byte) {
		o := []Op{OpInsert, OpDelete, OpMeta}[int(op)%3]
		vec := make([]float32, len(raw)/4)
		for i := range vec {
			vec[i] = math.Float32frombits(uint32(raw[4*i]) | uint32(raw[4*i+1])<<8 | uint32(raw[4*i+2])<<16 | uint32(raw[4*i+3])<<24)
		}
		in := Record{Seq: seq, Op: o, ID: id, Vector: vec, Extra: extra}
		out, err := DecodeRecord(bufio.NewReader(bytes.NewReader(EncodeRecord(in))))
		if err != nil {
			t.Fatal(err)
		}
		same := func(a, b []float32) bool {
			return slices.EqualFunc(a, b, func(x, y float32) bool { return math.Float32bits(x) == math.Float32bits(y) })
		}
		if out.Seq != seq || out.Op != o || out.ID != id || !same(out.Vector, vec) || !bytes.Equal(out.Extra, extra) {
			t.Fatalf("wrote %+v, read %+v", in, out)
		}
	})
}
