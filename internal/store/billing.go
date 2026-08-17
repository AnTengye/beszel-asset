package store

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Cycle returns the half-open billing interval containing at. The boundary is
// calculated in the plan's IANA timezone and converted to UTC for storage.
func Cycle(at time.Time, p Plan) (time.Time, time.Time, error) {
	loc, err := time.LoadLocation(defaultString(p.ResetTimezone, "UTC"))
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("invalid reset timezone: %w", err)
	}
	resetHour, resetMinute, resetSecond, err := parseClock(defaultString(p.ResetTime, "00:00:00"))
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	local := at.In(loc)
	day := clampDay(local.Year(), local.Month(), p.ResetDay)
	start := time.Date(local.Year(), local.Month(), day, resetHour, resetMinute, resetSecond, 0, loc)
	if local.Before(start) {
		start = previousMonthStart(local, p, loc, resetHour, resetMinute, resetSecond)
	}
	months := p.RenewalMonths
	if months <= 0 {
		months = 1
	}
	end := addMonthBoundary(start, months, p.ResetDay, resetHour, resetMinute, resetSecond, loc)
	return start.UTC(), end.UTC(), nil
}

// Bucket returns the daily billing bucket around a sample. It uses reset_time
// and reset_timezone, so a provider day need not equal UTC midnight.
func Bucket(at time.Time, p Plan) (time.Time, time.Time, error) {
	loc, err := time.LoadLocation(defaultString(p.ResetTimezone, "UTC"))
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("invalid reset timezone: %w", err)
	}
	h, m, s, err := parseClock(defaultString(p.ResetTime, "00:00:00"))
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	local := at.In(loc)
	start := time.Date(local.Year(), local.Month(), local.Day(), h, m, s, 0, loc)
	if local.Before(start) {
		start = start.AddDate(0, 0, -1)
	}
	return start.UTC(), start.AddDate(0, 0, 1).UTC(), nil
}

func parseClock(value string) (int, int, int, error) {
	parts := strings.Split(value, ":")
	if len(parts) != 3 {
		return 0, 0, 0, fmt.Errorf("reset_time must be HH:MM:SS")
	}
	h, err1 := strconv.Atoi(parts[0])
	m, err2 := strconv.Atoi(parts[1])
	s, err3 := strconv.Atoi(parts[2])
	if err1 != nil || err2 != nil || err3 != nil || h < 0 || h > 23 || m < 0 || m > 59 || s < 0 || s > 59 {
		return 0, 0, 0, fmt.Errorf("invalid reset_time %q", value)
	}
	return h, m, s, nil
}

func previousMonthStart(local time.Time, p Plan, loc *time.Location, h, m, s int) time.Time {
	previous := local.AddDate(0, -1, 0)
	return time.Date(previous.Year(), previous.Month(), clampDay(previous.Year(), previous.Month(), p.ResetDay), h, m, s, 0, loc)
}

func addMonthBoundary(start time.Time, months, resetDay, h, m, s int, loc *time.Location) time.Time {
	target := start.In(loc).AddDate(0, months, 0)
	return time.Date(target.Year(), target.Month(), clampDay(target.Year(), target.Month(), resetDay), h, m, s, 0, loc)
}

func clampDay(year int, month time.Month, day int) int {
	if day < 1 {
		day = 1
	}
	last := time.Date(year, month+1, 0, 0, 0, 0, 0, time.UTC).Day()
	if day > last {
		return last
	}
	return day
}

func defaultString(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}
