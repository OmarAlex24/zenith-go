package zenith

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const (
	uuidv7MaxRandA = 0x0fff
	uuidv7MaxRandB = 0x3fffffffffffffff
)

var uuidv7State = struct {
	sync.Mutex
	initialized bool
	lastMS      int64
	randA       uint16
	randB       uint64
}{}

// NewUUIDv7 returns an RFC 9562 UUID version 7 in canonical lowercase form.
// IDs are monotonic within this process, including when several IDs are
// generated in the same millisecond.
func NewUUIDv7() string {
	now := time.Now().UnixMilli()

	uuidv7State.Lock()
	if !uuidv7State.initialized || now > uuidv7State.lastMS {
		randomizeUUIDv7Counter()
		uuidv7State.lastMS = now
		uuidv7State.initialized = true
	} else {
		// If the clock moves backwards, keep using the greatest timestamp already
		// emitted so process-local ordering remains monotonic.
		if now < uuidv7State.lastMS {
			now = uuidv7State.lastMS
		}
		incrementUUIDv7Counter()
	}
	ms, randA, randB := uuidv7State.lastMS, uuidv7State.randA, uuidv7State.randB
	uuidv7State.Unlock()

	var u [16]byte
	u[0] = byte(ms >> 40)
	u[1] = byte(ms >> 32)
	u[2] = byte(ms >> 24)
	u[3] = byte(ms >> 16)
	u[4] = byte(ms >> 8)
	u[5] = byte(ms)
	u[6] = 0x70 | byte(randA>>8)
	u[7] = byte(randA)
	binary.BigEndian.PutUint64(u[8:16], randB)
	u[8] = (u[8] & 0x3f) | 0x80

	var out [36]byte
	hex.Encode(out[0:8], u[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], u[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], u[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], u[8:10])
	out[23] = '-'
	hex.Encode(out[24:36], u[10:16])
	return string(out[:])
}

func incrementUUIDv7Counter() {
	uuidv7State.randB++
	if uuidv7State.randB <= uuidv7MaxRandB {
		return
	}

	uuidv7State.randB = 0
	uuidv7State.randA++
	if uuidv7State.randA <= uuidv7MaxRandA {
		return
	}

	// Exhausting 74 bits of counter space in one millisecond is impossible in
	// practice, but RFC 9562 requires a deterministic recovery path.
	for {
		nextMS := time.Now().UnixMilli()
		if nextMS > uuidv7State.lastMS {
			randomizeUUIDv7Counter()
			uuidv7State.lastMS = nextMS
			return
		}
		time.Sleep(time.Millisecond)
	}
}

func randomizeUUIDv7Counter() {
	var random [10]byte
	mustReadRandom(random[:])
	uuidv7State.randA = binary.BigEndian.Uint16(random[0:2]) & uuidv7MaxRandA
	uuidv7State.randB = binary.BigEndian.Uint64(random[2:10]) & uuidv7MaxRandB
}

var (
	randReader        io.Reader = rand.Reader
	randFallbackCount atomic.Uint64
)

func mustReadRandom(dst []byte) {
	if randReader != nil {
		if _, err := io.ReadFull(randReader, dst); err == nil {
			return
		}
	}
	// Fail-safe fallback: telemetry ID generation must never panic or crash
	// the host application if the OS CSPRNG returns an error.
	var seed [32]byte
	binary.BigEndian.PutUint64(seed[0:8], uint64(time.Now().UnixNano()))
	binary.BigEndian.PutUint64(seed[8:16], randFallbackCount.Add(1))
	binary.BigEndian.PutUint64(seed[16:24], uint64(os.Getpid()))
	binary.BigEndian.PutUint64(seed[24:32], uint64(len(dst)))

	for offset := 0; offset < len(dst); {
		sum := sha256.Sum256(seed[:])
		n := copy(dst[offset:], sum[:])
		offset += n
		seed = sum
	}
}
