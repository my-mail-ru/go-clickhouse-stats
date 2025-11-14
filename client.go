package clickhousestats

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
	"sync/atomic"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	advmetricsset "github.com/my-mail-ru/go-adv-metrics/set"
)

// client must not be modified by managerGoro or workerGoro
type client struct {
	options
	conn       driver.Conn
	goroNum    int
	recordChan chan record
	typeCache  sync.Map // reflect.Type -> *typeCacheEntry
}

type record struct {
	data reflect.Value
	desc typeDesc
}

func (c *Client) getclient() *client {
	c.lock.RLock()
	defer c.lock.RUnlock()

	return c.cli
}

func newclient(conf config, opts options) (*client, error) {
	chOpts, err := conf.getClickhouseOptions()
	if err != nil {
		return nil, err
	}

	if (opts.ms != advmetricsset.Set{}) {
		chOpts.DialContext = poolMetrics{ms: opts.ms, database: chOpts.Auth.Database}.dialContext
	}

	conn, err := clickhouse.Open(chOpts)
	if err != nil {
		return nil, fmt.Errorf("clickhouse.Open: %w", err)
	}

	return &client{
		options:    opts,
		conn:       conn,
		goroNum:    chOpts.MaxOpenConns,
		recordChan: make(chan record, chOpts.MaxOpenConns),
	}, nil
}

func (cli *client) logFlush() {
	for {
		select {
		case record := <-cli.recordChan:
			cli.logLostStats(ErrShutdown, record)
		default:
			return
		}
	}
}

func (c *Client) managerGoro(shutdownChan <-chan struct{}, reloadChan chan struct{}, conf config, cli *client) {
	var wg sync.WaitGroup

	defer func() {
		if err := cli.conn.Close(); err != nil {
			slog.Error("clickhousestats.managerGoro: clickhouse.Close()", "err", err)
		}
	}()

	panicChan := make(chan struct{}, cli.goroNum) // worker goroutine panicked, restart is required
	workerExitChan := make(chan struct{})         // workers should exit on shutdown or config reload
	workersBusy := atomic.Int32{}                 // workers awaiting for a query completion

	wg.Add(cli.goroNum)

	for range cli.goroNum {
		go cli.workerGoro(workerExitChan, panicChan, conf, &wg, &workersBusy)
	}

	for {
		select {
		case <-shutdownChan:
			conf.unsubscribe(reloadChan)
			slog.Info("clickhousestats: shutting down")
			close(workerExitChan)
			wg.Wait()
			cli.logFlush()
			close(panicChan)
			close(c.doneChan)

			c.lock.Lock()
			c.cli = nil
			c.lock.Unlock()

			close(cli.recordChan)

			slog.Info("clickhousestats: shutdown complete")

			return

		case <-reloadChan:
			newCli, err := newclient(conf, c.options)
			if err != nil {
				slog.Error("clickhousestats: config reload failure", "err", err)
				break
			}

			// spawn new manager and new workers, then change c.cli and wait for our workers to complete
			go c.managerGoro(shutdownChan, reloadChan, conf, newCli)

			c.lock.Lock()
			c.cli = newCli
			c.lock.Unlock()

			slog.Info("clickhousestats: config reload, reconnect OK")

			close(workerExitChan)
			wg.Wait()

			// no new records should arrive since c.cli is changed

			close(panicChan)

			return

		case <-panicChan:
			wg.Add(1)

			go cli.workerGoro(workerExitChan, panicChan, conf, &wg, &workersBusy)
		}
	}
}

func (cli *client) workerGoro(workerExitChan <-chan struct{}, panicChan chan<- struct{}, conf config, wg *sync.WaitGroup, workersBusy *atomic.Int32) {
	isBusy := false // ensure correct workersBusy in case of cli.insert panic

	defer wg.Done() // ensure it's called even if the panic handler panics. though the whole app will crash then.
	defer func() {
		if reason := recover(); reason != nil {
			slog.Error("clickhousestats: workerGoro panic", "reason", reason) // TODO traceback

			if isBusy {
				workersBusy.Add(-1)
			}

			panicChan <- struct{}{}
		}
	}()

	for {
		var record record

		select {
		case record = <-cli.recordChan:
		default: // check workerExitChan only when there's no records pending
			select {
			case record = <-cli.recordChan:
			case <-workerExitChan:
				return
			}
		}

		maxPercentage := conf.getBusyPercentage()
		currentPercentage := 100 * int(workersBusy.Load()) / cli.goroNum

		workersBusy.Add(1)

		isBusy = true
		err := cli.insert(record, currentPercentage <= maxPercentage)
		isBusy = false

		workersBusy.Add(-1)

		if err != nil {
			cli.logLostStats(err, record)
		}
	}
}

func (cli *client) insert(record record, wait bool) error {
	args := make([]any, len(record.desc.fields))

	for i, field := range record.desc.fields {
		arg, err := field.transformer.transform(record.data.Field(field.idx))
		if err != nil {
			return fmt.Errorf("error encoding field %s: %w", field.name, err)
		}

		args[i] = arg
	}

	slog.Debug("AsyncInsert", "query", record.desc.query, "args", args, "wait", wait)

	if (!wait && cli.ms != advmetricsset.Set{}) {
		cli.ms.Name("clickhousestats_records_nowait").Str("table", record.desc.table).GetOrCreateCounter().Inc()
	}

	return cli.conn.AsyncInsert(context.Background(), record.desc.query, wait, args...)
}

func (cli *client) logLostStats(err error, record record) {
	slog.Warn("clickhousestats: lost record", "err", err, "record", record.data)

	if (cli.ms != advmetricsset.Set{}) {
		cli.ms.Name("clickhousestats_records_lost").Str("table", record.desc.table).GetOrCreateCounter().Inc()
	}
}
