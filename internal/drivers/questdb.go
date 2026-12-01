//go:build wip

package drivers

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	qdb "github.com/questdb/go-questdb-client/v4"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/gen"
)

// questdbDriver writes to QuestDB, the time-series database many trading firms keep ticks in.
//
// QuestDB is not a broker: there is no subscription, so subscribers poll with SQL, as a
// trading system reading from it does. Open-source QuestDB is a single node (replication is
// QuestDB Enterprise), so every message has one copy: it runs with the 3 cores and 9 GB the
// other systems' three nodes share, and its results say so.
//
// Topology: one WAL table per channel (md_trades, md_quotes, md_l2) partitioned by hour, with
// the server's ingestion time as the designated timestamp. Publishers: one ILP-over-HTTP sender
// per publisher; what arrives within 1 ms goes out as one request, acknowledged once QuestDB
// has committed it to its write-ahead log (no fsync: commit mode nosync, its default). Each
// row carries its publisher and a per-(publisher, table) sequence number.
//
// Subscribers: per table, a loop of SQL queries over PostgreSQL wire for the rows past the
// last (publisher, sequence) seen; a publisher's rows become visible in its order, so that
// cursor misses nothing. A query that returns rows is followed at once by the next, an empty
// one by a 1 ms pause.
type questdbDriver struct {
	cfg  driver.Config
	http string
	pg   string
}

var questdbTables = [gen.NumChannels]string{"md_trades", "md_quotes", "md_l2"}

func init() { driver.Register("questdb", newQuestDB) }

func newQuestDB(c driver.Config) (driver.Driver, error) {
	host := strings.Split(c.Split()[0], ":")[0]
	return &questdbDriver{cfg: c, http: host + ":9000", pg: "postgres://admin:quest@" + host + ":8812/qdb"}, nil
}

func (d *questdbDriver) exec(sql string) error {
	resp, err := http.Get("http://" + d.http + "/exec?query=" + url.QueryEscape(sql))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s: %s", sql, b)
	}
	return nil
}

func (d *questdbDriver) Setup(ctx context.Context) error {
	deadline := time.Now().Add(3 * time.Minute)
	for {
		if err := d.exec("SELECT 1"); err == nil {
			break
		} else if time.Now().After(deadline) {
			return err
		}
		time.Sleep(time.Second)
	}
	for _, t := range questdbTables {
		_ = d.exec("DROP TABLE IF EXISTS " + t)
		if err := d.exec("CREATE TABLE " + t + " (ts TIMESTAMP, pub INT, pseq LONG, sent LONG, seq LONG, sym INT, symbol SYMBOL CAPACITY 1024, payload VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR WAL"); err != nil {
			return err
		}
	}
	return nil
}

type questdbMsg struct {
	ch   gen.Channel
	key  string
	v    []byte
	done func(error)
}

type questdbProducer struct {
	id     int
	s      qdb.LineSender
	q      chan questdbMsg
	stop   chan struct{}
	pseq   [gen.NumChannels]int64
	linger time.Duration
}

func (d *questdbDriver) NewProducer(ctx context.Context, id int) (driver.Producer, error) {
	s, err := qdb.NewLineSender(ctx, qdb.WithHttp(), qdb.WithAddress(d.http), qdb.WithAutoFlushDisabled(),
		qdb.WithRequestTimeout(60*time.Second), qdb.WithRetryTimeout(60*time.Second))
	if err != nil {
		return nil, err
	}
	linger, err := time.ParseDuration(d.cfg.Opt("linger", "1ms"))
	if err != nil {
		return nil, err
	}
	p := &questdbProducer{id: id, s: s, q: make(chan questdbMsg, 1<<16), stop: make(chan struct{}), linger: linger}
	go p.run()
	return p, nil
}

func (p *questdbProducer) Send(m driver.Message, done func(error)) {
	p.q <- questdbMsg{gen.Channel(m.Topic), string(m.Key), m.Value, done}
}

func (p *questdbProducer) row(m questdbMsg) error {
	sent, seq, sym, _, _ := gen.ParseHeader(m.v)
	p.pseq[m.ch]++
	return p.s.Table(questdbTables[m.ch]).Symbol("symbol", m.key).Int64Column("pub", int64(p.id)).
		Int64Column("pseq", p.pseq[m.ch]).Int64Column("sent", sent).Int64Column("seq", int64(seq)).
		Int64Column("sym", int64(sym)).StringColumn("payload", string(m.v[gen.HeaderLen:])).AtNow(context.Background())
}

func (p *questdbProducer) run() {
	defer close(p.stop)
	ctx := context.Background()
	for m := range p.q {
		batch := []func(error){m.done}
		err := p.row(m)
		timer := time.NewTimer(p.linger)
	collect:
		for len(batch) < 10000 {
			select {
			case m2, ok := <-p.q:
				if !ok {
					break collect
				}
				if e := p.row(m2); e != nil && err == nil {
					err = e
				}
				batch = append(batch, m2.done)
			case <-timer.C:
				break collect
			}
		}
		timer.Stop()
		if err == nil {
			err = p.s.Flush(ctx)
		}
		for _, d := range batch {
			d(err)
		}
	}
}

func (p *questdbProducer) Flush() {}

func (p *questdbProducer) Close() error {
	close(p.q)
	<-p.stop
	return p.s.Close(context.Background())
}

func (d *questdbDriver) Consume(ctx context.Context, id int, h driver.Handler) error {
	for ch, table := range questdbTables {
		conn, err := pgx.Connect(ctx, d.pg)
		if err != nil {
			return err
		}
		go func(ch gen.Channel, table string, conn *pgx.Conn) {
			defer conn.Close(context.Background())
			last := map[int64]int64{}   // publisher -> last pseq seen
			lastTs := map[int64]int64{} // publisher -> ts (µs) of that row
			buf := make([]byte, 0, 4096)
			errs := 0
			for ctx.Err() == nil {
				// rows past each publisher's cursor, from a little before the oldest cursor's
				// time (the designated timestamp prunes the scan)
				var cond []string
				from := int64(0)
				for pub, seq := range last {
					cond = append(cond, fmt.Sprintf("(pub = %d AND pseq > %d)", pub, seq))
					if t := lastTs[pub]; from == 0 || t < from {
						from = t
					}
				}
				q := "SELECT ts, pub, pseq, sent, seq, sym, payload FROM " + table
				where := []string{}
				if from > 0 {
					where = append(where, "ts > "+strconv.FormatInt(from-1_000_000, 10)+"::timestamp")
				}
				if len(cond) > 0 {
					known := make([]string, 0, len(last))
					for pub := range last {
						known = append(known, strconv.FormatInt(pub, 10))
					}
					where = append(where, "("+strings.Join(cond, " OR ")+" OR pub NOT IN ("+strings.Join(known, ",")+"))")
				}
				if len(where) > 0 {
					q += " WHERE " + strings.Join(where, " AND ")
				}
				q += " ORDER BY ts, pseq LIMIT 20000"
				rows, err := conn.Query(ctx, q, pgx.QueryExecModeSimpleProtocol)
				if err != nil {
					if errs++; errs <= 3 && ctx.Err() == nil {
						log.Printf("questdb: %s: %v", table, err)
					}
					time.Sleep(10 * time.Millisecond)
					continue
				}
				n := 0
				for rows.Next() {
					var ts time.Time
					var pub, pseq, sent, seq, sym int64
					var payload []byte
					if err := rows.Scan(&ts, &pub, &pseq, &sent, &seq, &sym, &payload); err != nil {
						break
					}
					if s, ok := last[pub]; ok && pseq <= s {
						continue
					}
					last[pub], lastTs[pub] = pseq, ts.UnixMicro()
					buf = buf[:gen.HeaderLen]
					hdr := buf
					clear(hdr)
					putU64(hdr[0:8], uint64(sent))
					putU64(hdr[8:16], uint64(seq))
					putU32(hdr[16:20], uint32(sym))
					hdr[20] = byte(ch)
					buf = append(buf, payload...)
					h(append([]byte(nil), buf...))
					n++
				}
				rows.Close()
				if n == 0 {
					time.Sleep(time.Millisecond)
				}
			}
		}(gen.Channel(ch), table, conn)
	}
	return nil
}

func (d *questdbDriver) Close() error { return nil }

func putU64(b []byte, v uint64) {
	for i := range 8 {
		b[i] = byte(v >> (8 * i))
	}
}

func putU32(b []byte, v uint32) {
	for i := range 4 {
		b[i] = byte(v >> (8 * i))
	}
}
