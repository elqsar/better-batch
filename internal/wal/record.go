package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

// headerSize is the size of the per-record header: a uint32 payload length
// followed by a uint32 CRC.
const headerSize = 8

// crcTable is Castagnoli, which has hardware support on amd64 and arm64.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// checksum covers the length field as well as the payload so that a corrupted
// length is caught rather than used to read garbage.
func checksum(lenField uint32, payload []byte) uint32 {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], lenField)
	h := crc32.New(crcTable)
	h.Write(b[:])
	h.Write(payload)
	return h.Sum32()
}

// matchesChecksum verifies a record by streaming its payload out of r, for the
// one case where the payload cannot simply be read into memory: a length field
// above the configured limit, which is either corrupt or a record written when
// the limit was larger.
//
// A payload that ends early is not a record, which is the same answer as a
// checksum that does not match. Any other read failure is the storage talking
// and is returned, because recovery must not mistake it for a torn tail and cut
// the segment there.
func matchesChecksum(r io.Reader, length, crc uint32) (bool, error) {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], length)
	h := crc32.New(crcTable)
	h.Write(b[:])
	if _, err := io.CopyN(h, r, int64(length)); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return false, nil
		}
		return false, err
	}
	return h.Sum32() == crc, nil
}

// appendRecord encodes payload as a framed record and appends it to dst.
func appendRecord(dst, payload []byte) []byte {
	n := uint32(len(payload))
	var hdr [headerSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], n)
	binary.LittleEndian.PutUint32(hdr[4:8], checksum(n, payload))
	dst = append(dst, hdr[:]...)
	return append(dst, payload...)
}

// recordSize is the on-disk size of a record with the given payload length.
// Taking uint32 avoids signed int overflow on 32-bit platforms for corrupt
// headers with lengths above 2 GiB.
func recordSize(payloadLen uint32) int64 { return headerSize + int64(payloadLen) }

// decodeHeader splits a raw header into the payload length and CRC.
func decodeHeader(hdr []byte) (length uint32, crc uint32) {
	return binary.LittleEndian.Uint32(hdr[0:4]), binary.LittleEndian.Uint32(hdr[4:8])
}
