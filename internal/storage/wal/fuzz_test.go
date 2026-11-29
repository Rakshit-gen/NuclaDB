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

// DecodeRecord reads frames straight off a follower's network connection,
// so any bytes must give records or an error, never a panic, and every
// record it returns must be exactly the frame it consumed.
func FuzzDecodeRecord(f *testing.F) {
	frame := EncodeRecord(Record{Seq: 1, Op: OpInsert, ID: 7, Vector: []float32{1, 2}, Extra: []byte("x")})
	f.Add(frame)
	f.Add(append(slices.Clone(frame), EncodeRecord(Record{Seq: 2, Op: OpDelete, ID: 7})...))
	f.Add(frame[:len(frame)-1])                       // cut short
	f.Add([]byte{3, 0, 0, 0, 0, 0, 0, 0})             // length below the minimum
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0}) // length over the maximum
	f.Fuzz(func(t *testing.T, data []byte) {
		r := bufio.NewReader(bytes.NewReader(data))
		consumed := 0
		for {
			rec, err := DecodeRecord(r)
			if err != nil {
				return
			}
			enc := EncodeRecord(rec)
			if !bytes.Equal(enc, data[consumed:consumed+len(enc)]) {
				t.Fatalf("record %+v doesn't match the frame it was read from", rec)
			}
			consumed += len(enc)
		}
	})
}
