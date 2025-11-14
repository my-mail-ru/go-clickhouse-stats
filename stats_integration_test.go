//go:build integration

package clickhousestats_test

import (
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gofrsuuid "github.com/gofrs/uuid/v5"
	"github.com/google/go-cmp/cmp"
	googleuuid "github.com/google/uuid"
	"github.com/onlineconf/onlineconf-go/v2"
	"github.com/shopspring/decimal"

	advmetricsset "github.com/my-mail-ru/go-adv-metrics/set"

	clickhousestats "github.com/my-mail-ru/go-clickhouse-stats"
)

const DefaultRecords = 200

func getConf(t *testing.T) clickhousestats.OnlineConf {
	cdbName := os.Getenv("CLICKHOUSEGATE_CLIENT_ONLINECONF")
	if cdbName == "" {
		cdbName = "testdata/clickhouse_stats_integration_test_conf.cdb"
	}

	conf, err := onlineconf.OpenModule(cdbName)
	if err != nil {
		t.Fatal(err)
	}

	return conf
}

// TestRecord - PLEASE DO NOT USE `ch` STRUCT TAGS in your projects unless you use the clickhouse-go library directly.
// `ch` tags are for checking the test results ONLY.
//
// Also please note that DateTime and Decimal coarsening isn't required. It is done for verification purposes only.
type TestRecord struct {
	_         struct{}         `clickhousegate:"clickhouse_stats_test, validate_names" ch:"-"`
	ID        gofrsuuid.UUID   `ch:"id"`
	Name      string           `ch:"name"`
	Type      string           `ch:"type"`
	ExtType   *string          `ch:"ext_type"`
	Job       *string          `ch:"job"`
	Country   string           `ch:"country"`
	D         time.Time        `ch:"d"`
	Dt        time.Time        `ch:"dt"`
	Dt64      time.Time        `ch:"dt64"`
	Dt64p3    time.Time        `ch:"dt64p3"`
	Dt64p6    time.Time        `ch:"dt64p6"`
	Dt64p9    *time.Time       `ch:"dt64p9"`
	I8        int8             `ch:"i8"`
	I16       int16            `ch:"i16"`
	I32       int32            `ch:"i32"`
	I16AsI32  *int16           `ch:"-"`
	IntAsI32  *int             `ch:"-"`
	I64       int64            `ch:"i64"`
	I32AsI64  *int32           `ch:"-"`
	IntAsI64  *int             `ch:"-"`
	U8        uint8            `ch:"u8"`
	U16       uint16           `ch:"u16"`
	U32       uint32           `ch:"u32"`
	U16AsU32  uint16           `ch:"-"`
	UintAsU32 uint             `ch:"-"`
	U64       uint64           `ch:"u64"`
	U32AsU64  uint32           `ch:"-"`
	UintAsU64 uint             `ch:"-"`
	F32       float32          `ch:"f32"`
	F64       float64          `ch:"f64"`
	OptI32    *int32           `ch:"opt_i32"`
	OptU64    *uint64          `ch:"opt_u64"`
	OptF64    *float64         `ch:"opt_f64"`
	OptStr    *string          `ch:"opt_str"`
	Decimal   decimal.Decimal  `ch:"decimal"`
	ExtID     *googleuuid.UUID `ch:"ext_id"`
	Data      TestJSONData     `ch:"data"`
	Optional  *TestJSONData    `ch:"-"`
}

type TestJSONData struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

type TestRecordIn struct {
	TestRecord
	I16AsI32  *int32       `ch:"i16_as_i32"`
	IntAsI32  *int32       `ch:"int_as_i32"`
	I32AsI64  *int64       `ch:"i32_as_i64"`
	IntAsI64  *int64       `ch:"int_as_i64"`
	U16AsU32  uint32       `ch:"u16_as_u32"`
	UintAsU32 uint32       `ch:"uint_as_u32"`
	U32AsU64  uint64       `ch:"u32_as_u64"`
	UintAsU64 uint64       `ch:"uint_as_u64"`
	Optional  TestJSONData `ch:"optional"`
}

func (tr *TestRecordIn) convert() {
	if tr.I16AsI32 != nil {
		i16 := int16(*tr.I16AsI32)
		tr.TestRecord.I16AsI32 = &i16
	}

	if tr.IntAsI32 != nil {
		i := int(*tr.IntAsI32)
		tr.TestRecord.IntAsI32 = &i
	}

	if tr.I32AsI64 != nil {
		i32 := int32(*tr.I32AsI64)
		tr.TestRecord.I32AsI64 = &i32
	}

	if tr.IntAsI64 != nil {
		i := int(*tr.IntAsI64)
		tr.TestRecord.IntAsI64 = &i
	}

	tr.TestRecord.U16AsU32 = uint16(tr.U16AsU32)
	tr.TestRecord.UintAsU32 = uint(tr.UintAsU32)
	tr.TestRecord.U32AsU64 = uint32(tr.U32AsU64)
	tr.TestRecord.UintAsU64 = uint(tr.UintAsU64)

	if (tr.Optional != TestJSONData{}) {
		tr.TestRecord.Optional = &tr.Optional
	}
}

func randElem[T any](sl []T) T {
	return sl[rand.IntN(len(sl))]
}

func ptr[T any](x T) *T {
	return &x
}

func randStr() string {
	return randStrLen(rand.IntN(16) + 10)
}

func randStrLen(l int) string {
	buf := []byte("abcdefghijklmnopqrstuvwxyz")

	rand.Shuffle(len(buf), func(i, j int) {
		buf[i], buf[j] = buf[j], buf[i]
	})

	return string(buf)[:l]
}

func randJSON() TestJSONData {
	return TestJSONData{
		ID:   rand.Int64(),
		Name: randStr(),
	}
}

func newTestRecord() TestRecord {
	now := time.Now()

	ret := TestRecord{
		ID:        gofrsuuid.Must(gofrsuuid.NewV7()),
		Name:      randStr(),
		Type:      randElem([]string{"supported", "unsupported", "other"}),
		Country:   strings.ToUpper(randStrLen(2)),
		D:         now.Round(24 * time.Hour), // please note that DateTime and Decimal coarsening isn't required. It is done for verification purposes only.
		Dt:        now.Round(time.Second),    // your applications should pass "now" directly.
		Dt64:      now.Round(time.Millisecond),
		Dt64p3:    now.Round(time.Millisecond),
		Dt64p6:    now.Round(time.Microsecond),
		I8:        int8(rand.Int32()),
		I16:       int16(rand.Int32()),
		I32:       rand.Int32(),
		I64:       rand.Int64(),
		U8:        uint8(rand.Uint32()),
		U16:       uint16(rand.Uint32()),
		U32:       rand.Uint32(),
		U16AsU32:  uint16(rand.Uint32()),
		UintAsU32: uint(rand.Uint32()),
		U64:       rand.Uint64(),
		U32AsU64:  rand.Uint32(),
		UintAsU64: rand.Uint(),
		F32:       rand.Float32(),
		F64:       rand.Float64(),
		Decimal:   decimal.NewFromFloat(rand.Float64()).Round(3),
		Data:      randJSON(),
	}

	if flip() {
		ret.ExtType = ptr(randElem([]string{"known", "unknown"}))
		ret.Job = ptr(randElem([]string{"cron", "api", "cli", "tp", "bff", "proxy"}))
		ret.Dt64p9 = ptr(now)
		ret.I16AsI32 = ptr(int16(rand.Int32()))
		ret.IntAsI32 = ptr(int(rand.Int32()))
		ret.I32AsI64 = ptr(rand.Int32())
		ret.IntAsI64 = ptr(rand.Int())
		ret.OptI32 = ptr(rand.Int32())
		ret.OptU64 = ptr(rand.Uint64())
		ret.OptF64 = ptr(rand.Float64())
		ret.OptStr = ptr(randStr())
		ret.ExtID = ptr(googleuuid.Must(googleuuid.NewV7()))
		ret.Optional = ptr(randJSON())
	}

	return ret
}

var flipflop atomic.Bool

func flip() bool {
	for {
		b := flipflop.Load()
		if flipflop.CompareAndSwap(b, !b) {
			return b
		}
	}
}

func TestClickhouseStats(t *testing.T) {
	conf := getConf(t)
	recordsNum := conf.GetInt("/test/records", DefaultRecords)
	records := make([]TestRecord, recordsNum)
	ms := advmetricsset.New()

	t.Run("write data", func(t *testing.T) {
		stats, err := clickhousestats.Connect(t.Context(), conf, clickhousestats.WithMetrics(ms))
		if err != nil {
			t.Fatal(err)
		}

		defer stats.Close()

		for i := range recordsNum {
			record := newTestRecord()
			err := stats.Send(t.Context(), record)
			if err != nil {
				t.Fatal(err)
			}

			records[i] = record
		}
	})

	t.Run("check data", func(t *testing.T) {
		stats, err := clickhousestats.Connect(t.Context(), conf)
		if err != nil {
			t.Fatal(err)
		}

		defer stats.Close()

		conn, err := stats.GetConn()
		if err != nil {
			t.Fatal(err)
		}

		for i, want := range records {
			var got []TestRecordIn

			err := conn.Select(t.Context(), &got, "SELECT * FROM clickhouse_stats_test WHERE id=?", want.ID)
			if err != nil {
				t.Fatalf("#%d: want: %#v, err: %v", i, want, err)
			}

			if len(got) == 0 {
				t.Fatalf("#%d: record with id=%v not found", i, want.ID)
			}

			got[0].convert()

			if diff := cmp.Diff(want, got[0].TestRecord); diff != "" {
				t.Fatalf("unexpected difference in record #%d id=%v (-want +got):\n%s", i, want.ID, diff)
			}
		}
	})

	t.Run("check metrics", func(t *testing.T) {
		var buf strings.Builder
		ms.WritePrometheus(&buf)

		got := buf.String()
		want := `clickhousestats_records_total{table="clickhouse_stats_test"} ` + strconv.Itoa(recordsNum)

		if !strings.Contains(got, want) {
			t.Error("metrics doesn't contain the total records number")
		}
	})
}
