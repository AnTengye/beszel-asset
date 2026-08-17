package ledger

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/antengye/beszel-asset/internal/store"
)

const DefaultGap = 15 * time.Minute

type Sample struct {
	SourceRecordID string
	SampledAt      time.Time
	UptimeSeconds  uint64
	TxCounter      uint64
	RxCounter      uint64
}

type State struct {
	SourceRecordID string
	SampledAt      time.Time
	UptimeSeconds  uint64
	TxCounter      uint64
	RxCounter      uint64
	Quality        string
}

type Delta struct {
	TxBytes    int64
	RxBytes    int64
	Quality    string
	Duplicate  bool
	OutOfOrder bool
	Reboot     bool
	TxReset    bool
	RxReset    bool
	GapSeconds int64
}

func Calculate(previous *State, current Sample, tolerance uint64) (Delta, error) {
	if current.SourceRecordID == "" {
		return Delta{}, errors.New("source record id is required")
	}
	if current.SampledAt.IsZero() {
		return Delta{}, errors.New("sample time is required")
	}
	if current.TxCounter > math.MaxInt64 || current.RxCounter > math.MaxInt64 {
		return Delta{}, errors.New("counter exceeds SQLite integer range")
	}
	if previous == nil {
		return Delta{Quality: "baseline"}, nil
	}
	if current.SourceRecordID == previous.SourceRecordID {
		return Delta{Duplicate: true, Quality: "duplicate"}, nil
	}
	if !current.SampledAt.After(previous.SampledAt) {
		return Delta{OutOfOrder: true, Quality: "out_of_order"}, errors.New("sample is out of order")
	}
	result := Delta{Quality: "ok"}
	result.Reboot = previous.UptimeSeconds > current.UptimeSeconds+tolerance
	result.TxReset = current.TxCounter < previous.TxCounter
	result.RxReset = current.RxCounter < previous.RxCounter
	if result.Reboot || result.TxReset || result.RxReset {
		result.Quality = "counter_reset"
	}
	if current.SampledAt.Sub(previous.SampledAt) > DefaultGap {
		if result.Quality == "ok" {
			result.Quality = "gap"
		}
		result.GapSeconds = int64(current.SampledAt.Sub(previous.SampledAt).Seconds())
	}
	if result.TxReset || result.Reboot {
		result.TxBytes = int64(current.TxCounter)
	} else {
		result.TxBytes = int64(current.TxCounter - previous.TxCounter)
	}
	if result.RxReset || result.Reboot {
		result.RxBytes = int64(current.RxCounter)
	} else {
		result.RxBytes = int64(current.RxCounter - previous.RxCounter)
	}
	return result, nil
}

type part struct {
	start, end time.Time
	tx, rx     int64
}

func split(previous State, current Sample, delta Delta, plan store.Plan) ([]part, error) {
	if delta.TxBytes == 0 && delta.RxBytes == 0 {
		return nil, nil
	}
	if delta.Reboot || delta.TxReset || delta.RxReset || !previous.SampledAt.Before(current.SampledAt) {
		start, end, err := store.Bucket(current.SampledAt, plan)
		if err != nil {
			return nil, err
		}
		return []part{{start: start, end: end, tx: delta.TxBytes, rx: delta.RxBytes}}, nil
	}
	total := current.SampledAt.Sub(previous.SampledAt)
	if total <= 0 {
		return nil, nil
	}
	remainingTx, remainingRx := delta.TxBytes, delta.RxBytes
	var result []part
	point := previous.SampledAt
	for point.Before(current.SampledAt) {
		bucketStart, bucketEnd, err := store.Bucket(point, plan)
		if err != nil {
			return nil, err
		}
		end := bucketEnd
		if end.After(current.SampledAt) {
			end = current.SampledAt
		}
		seconds := end.Sub(point).Seconds() / total.Seconds()
		tx := int64(math.Floor(float64(delta.TxBytes) * seconds))
		rx := int64(math.Floor(float64(delta.RxBytes) * seconds))
		if !end.Before(current.SampledAt) {
			tx, rx = remainingTx, remainingRx
		} else {
			remainingTx -= tx
			remainingRx -= rx
		}
		result = append(result, part{start: bucketStart, end: bucketEnd, tx: tx, rx: rx})
		if !end.After(point) {
			break
		}
		point = end
	}
	return result, nil
}

func Apply(ctx context.Context, db *sql.DB, assetID, iface string, sample Sample, plan store.Plan) (Delta, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return Delta{}, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	previous, err := readState(ctx, tx, assetID, iface)
	if err != nil {
		return Delta{}, err
	}
	result, calcErr := Calculate(previous, sample, 60)
	if calcErr != nil && !result.OutOfOrder {
		return result, calcErr
	}
	if result.Duplicate {
		return result, nil
	}
	if result.OutOfOrder {
		return result, calcErr
	}
	if previous == nil {
		if err = writeState(ctx, tx, assetID, iface, sample, "baseline"); err != nil {
			return result, err
		}
		if err = tx.Commit(); err != nil {
			return result, err
		}
		committed = true
		return result, nil
	}
	parts, err := split(*previous, sample, result, plan)
	if err != nil {
		return result, err
	}
	for _, p := range parts {
		_, err = tx.ExecContext(ctx, `INSERT INTO traffic_daily(asset_id,bucket_start_at,bucket_end_at,bucket_timezone,tx_bytes,rx_bytes,sample_count,reset_count,gap_seconds,first_sample_at,last_sample_at) VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(asset_id,bucket_start_at) DO UPDATE SET tx_bytes=tx_bytes+excluded.tx_bytes,rx_bytes=rx_bytes+excluded.rx_bytes,sample_count=sample_count+excluded.sample_count,reset_count=reset_count+excluded.reset_count,gap_seconds=gap_seconds+excluded.gap_seconds,last_sample_at=excluded.last_sample_at`, assetID, p.start.UTC().Format(time.RFC3339Nano), p.end.UTC().Format(time.RFC3339Nano), plan.ResetTimezone, p.tx, p.rx, 1, boolInt(result.Quality == "counter_reset"), result.GapSeconds, sample.SampledAt.UTC().Format(time.RFC3339Nano), sample.SampledAt.UTC().Format(time.RFC3339Nano))
		if err != nil {
			return result, err
		}
	}
	if result.Quality == "counter_reset" || result.Quality == "gap" {
		data, _ := json.Marshal(map[string]any{"reboot": result.Reboot, "tx_reset": result.TxReset, "rx_reset": result.RxReset, "gap_seconds": result.GapSeconds})
		_, err = tx.ExecContext(ctx, `INSERT INTO traffic_events(id,asset_id,interface,event_type,event_at,source_record_id,details_json) VALUES(?,?,?,?,?,?,?)`, eventID(), assetID, iface, result.Quality, sample.SampledAt.UTC().Format(time.RFC3339Nano), sample.SourceRecordID, string(data))
		if err != nil {
			return result, err
		}
	}
	if err = writeState(ctx, tx, assetID, iface, sample, result.Quality); err != nil {
		return result, err
	}
	if err = tx.Commit(); err != nil {
		return result, err
	}
	committed = true
	return result, nil
}

func readState(ctx context.Context, tx *sql.Tx, assetID, iface string) (*State, error) {
	var s State
	var timestamp string
	err := tx.QueryRowContext(ctx, `SELECT last_source_record_id,last_sample_at,last_uptime_seconds,last_tx_counter,last_rx_counter,last_quality FROM traffic_state WHERE asset_id=? AND interface=?`, assetID, iface).Scan(&s.SourceRecordID, &timestamp, &s.UptimeSeconds, &s.TxCounter, &s.RxCounter, &s.Quality)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	s.SampledAt, err = time.Parse(time.RFC3339Nano, timestamp)
	if err != nil {
		return nil, err
	}
	return &s, nil
}

func writeState(ctx context.Context, tx *sql.Tx, assetID, iface string, sample Sample, quality string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO traffic_state(asset_id,interface,last_source_record_id,last_sample_at,last_uptime_seconds,last_tx_counter,last_rx_counter,last_quality) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(asset_id,interface) DO UPDATE SET last_source_record_id=excluded.last_source_record_id,last_sample_at=excluded.last_sample_at,last_uptime_seconds=excluded.last_uptime_seconds,last_tx_counter=excluded.last_tx_counter,last_rx_counter=excluded.last_rx_counter,last_quality=excluded.last_quality`, assetID, iface, sample.SourceRecordID, sample.SampledAt.UTC().Format(time.RFC3339Nano), sample.UptimeSeconds, sample.TxCounter, sample.RxCounter, quality)
	return err
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
func eventID() string { return fmt.Sprintf("event_%d", time.Now().UnixNano()) }
