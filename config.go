package clickhousestats

import (
	"errors"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

// Configuration defaults.
const (
	DefaultDatabase       = "default"             // default for /clickhouse/base
	DefaultMaxOpenConns   = 10                    // default for /clickhouse/max-open-conns
	DefaultMaxIdleConns   = 3                     // default for /clickhouse/max-idle-conns
	DefaultBusyPercentage = 70                    // default for /busy-percentage
	DefaultSendTimeout    = 50 * time.Millisecond // default for /send-timeout
)

// OnlineConf dependency. You can use Module, Subtree or any other compatible type.
type OnlineConf interface {
	Path(string) string
	GetInt(path string, dfl int) int
	GetBool(path string, dfl bool) bool
	GetString(path, dfl string) string
	GetStringsErr(path string, dfl []string) ([]string, error)
	GetDuration(path string, dfl time.Duration) time.Duration
	GetStruct(path string, dataPtr any) (bool, error)
	SubscribeSubtree(path string) (chan struct{}, error)
	UnsubscribeChanSubtree(path string, ch chan<- struct{})
}

type config struct {
	OnlineConf
}

func (c config) getClickhouseOptions() (*clickhouse.Options, error) {
	addrs, err := c.GetStringsErr("/clickhouse/native-host", nil)
	if err != nil {
		return nil, err
	}

	if addrs == nil {
		return nil, errors.New("/clickhouse/native-host is required")
	}

	var settings map[string]any

	if _, err := c.GetStruct("/clickhouse/settings", &settings); err != nil {
		return nil, err
	}

	return &clickhouse.Options{
		Addr: addrs,
		Auth: clickhouse.Auth{
			Database: c.GetString("/clickhouse/base", DefaultDatabase),
			Username: c.GetString("/clickhouse/user", ""),
			Password: c.GetString("/clickhouse/pass", ""),
		},
		ClientInfo: clickhouse.ClientInfo{
			Products: []struct {
				Name    string
				Version string
			}{
				{
					Name: "go-clickhousestats",
				},
			},
		},
		Debug:        c.GetBool("/clickhouse/debug", false),
		Settings:     settings,
		MaxOpenConns: c.GetInt("/clickhouse/max-open-conns", DefaultMaxOpenConns),
		MaxIdleConns: c.GetInt("/clickhouse/max-idle-conns", DefaultMaxIdleConns),
	}, nil
}

func (c config) subscribe() (chan struct{}, error) {
	return c.SubscribeSubtree("/clickhouse")
}

func (c config) unsubscribe(ch chan<- struct{}) {
	c.UnsubscribeChanSubtree("/clickhouse", ch)
}

func (c config) subscribePath() string {
	return c.Path("/clickhouse")
}

func (c config) getBusyPercentage() int {
	return c.GetInt("/busy-percentage", DefaultBusyPercentage)
}

func (c config) getSendTimeout() time.Duration {
	return c.GetDuration("/send-timeout", DefaultSendTimeout)
}
