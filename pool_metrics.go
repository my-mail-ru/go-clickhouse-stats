package clickhousestats

import (
	"context"
	"net"
	"time"

	"github.com/VictoriaMetrics/metrics"

	advmetricsset "github.com/my-mail-ru/go-adv-metrics/set"
)

type poolMetrics struct {
	ms       advmetricsset.Set
	database string
}

type poolMetricsConn struct {
	net.Conn
	ms    advmetricsset.Set
	total *metrics.Gauge
}

// pm.ms should not be checked for nil because it's always non-nil if the pollMetrics are used
func (pm poolMetrics) dialContext(ctx context.Context, addr string) (net.Conn, error) {
	started := time.Now()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)

	pm.ms.Name("clickhousestats_connection_duration_seconds").Str("addr", addr).Str("database", pm.database).GetOrCreateHistogram().UpdateDuration(started)

	if err != nil {
		pm.ms.Name("clickhousestats_connection_errors").Str("addr", addr).Str("database", pm.database).GetOrCreateCounter().Inc()
		return nil, err
	}

	total := pm.ms.Name("clickhousestats_connections").Str("addr", addr).Str("database", pm.database).GetOrCreateGauge(nil)

	total.Inc()

	return &poolMetricsConn{
		Conn:  conn,
		ms:    pm.ms,
		total: total,
	}, nil
}

func (c *poolMetricsConn) Close() error {
	c.total.Dec()
	return c.Conn.Close()
}
