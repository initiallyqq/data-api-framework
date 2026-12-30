package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"regexp"
	"time"

	"github.com/dolphindb/api-go/v3/model"

	"github.com/initiallyqq/data-api-framework/timezone"
)

// DateWindow is an inclusive pair of civil dates in Beijing time.
type DateWindow struct{ Begin, End time.Time }

func day(t time.Time) time.Time {
	y, m, d := t.In(timezone.Beijing).Date()
	return time.Date(y, m, d, 0, 0, 0, 0, timezone.Beijing)
}

// Windows splits a date interval into consecutive blocks of at most days
// calendar days. It never advances by a fixed number of trading sessions.
func Windows(begin, end time.Time, days int) (iter.Seq[DateWindow], error) {
	first, last := day(begin), day(end)
	if begin.IsZero() || end.IsZero() || first.After(last) || first.Year() < 1 || last.Year() > 9999 || days < 1 || days > 366 {
		return nil, errors.New("invalid date interval or window size (1..366)")
	}
	return func(yield func(DateWindow) bool) {
		for start := first; !start.After(last); {
			stop := start.AddDate(0, 0, days-1)
			if stop.After(last) {
				stop = last
			}
			if !yield(DateWindow{start, stop}) {
				return
			}
			start = stop.AddDate(0, 0, 1)
		}
	}, nil
}

var identifier = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z_0-9]*$`)

// SelectWindow restricts one service-owned projection to a closed DATE
// range. Columns is trusted program text. No additional Where is accepted.
func SelectWindow[T any](ctx context.Context, s *Session, q Query, column string, w DateWindow) ([]T, error) {
	first, last := day(w.Begin), day(w.End)
	if q.Where != "" || !identifier.MatchString(column) || !identifier.MatchString(q.Table) ||
		w.Begin.IsZero() || w.End.IsZero() || first.After(last) || first.Year() < 1 || last.Year() > 9999 || !last.Before(first.AddDate(0, 0, 366)) {
		return nil, errors.New("invalid DATE window, table or column")
	}
	q.Where = fmt.Sprintf("%s >= %s, %s <= %s", column, first.Format("2006.01.02"), column, last.Format("2006.01.02"))
	return selectRows[T](ctx, s, q, windowRow)
}

// GetRowJSON quotes every value, even numbers, and uses display precision.
// Use native scalar values here, keeping legacy Select's wire format intact.
func windowRow(t *model.Table, index int) ([]byte, error) {
	row := make(map[string]any, len(t.ColNames))
	for i, name := range t.ColNames {
		if _, ok := row[name]; ok {
			return nil, fmt.Errorf("duplicate source column %q", name)
		}
		cell := t.GetColumnByIndex(i).Get(index)
		if cell.IsNull() {
			row[name] = nil
			continue
		}
		switch cell.DataType() {
		case model.DtBool, model.DtShort, model.DtInt, model.DtLong, model.DtFloat, model.DtDouble:
			row[name] = cell.Value()
		default:
			row[name] = cell.String()
		}
	}
	return json.Marshal(row)
}
