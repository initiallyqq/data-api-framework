package upstream_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/initiallyqq/data-api-framework/test/harness"
	"github.com/initiallyqq/data-api-framework/timezone"
	"github.com/initiallyqq/data-api-framework/upstream"
)

func TestDateWindowBoundaries(t *testing.T) {
	start := time.Date(2024, 2, 27, 16, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 0, 4)
	windows, err := upstream.Windows(start, end, 2)
	if err != nil {
		t.Fatal(err)
	}
	w := slices.Collect(windows)
	if len(w) != 3 || w[0].Begin.Day() != 28 || w[0].End.Day() != 29 || w[1].Begin.Day() != 1 || w[2].End.Day() != 3 || w[2].Begin != w[2].End {
		t.Fatal(w)
	}
	for _, n := range []int{-1, 0, 367} {
		if _, err := upstream.Windows(start, end, n); err == nil {
			t.Fatal(n)
		}
	}
	if _, err := upstream.Windows(end, start, 1); err == nil {
		t.Fatal("reversed range")
	}
	for _, q := range []upstream.Query{{Table: "a b"}, {Table: "x", Where: "true"}} {
		if _, err := upstream.SelectWindow[int](t.Context(), nil, q, "tradeday", w[0]); err == nil {
			t.Fatal("invalid projection accepted")
		}
	}
	if _, err := upstream.SelectWindow[int](t.Context(), nil, upstream.Query{Table: "x"}, "date or true", w[0]); err == nil {
		t.Fatal("invalid column accepted")
	}
}

func TestDolphinDBWindowRead(t *testing.T) {
	d := harness.ScratchDatabase(t, "framework_window_", "VALUE, 2026.01M..2026.12M")
	const cols = "`tradeday`qty`price`ticker"
	d.Run(fmt.Sprintf(`
schema = table(1:0, %s, [DATE,INT,DOUBLE,SYMBOL])
db = database(%q)
db.createTable(schema, "observations")
t = table([2026.01.01,2026.01.02,2026.01.03] as tradeday, [1,2,4] as qty,
          [1.0,12.34567890123,double(NULL)] as price, symbol(take("000001",3)) as ticker)
loadTable(%q,"observations").append!(t)`, cols, d.Database, d.Database))
	path := filepath.Join(t.TempDir(), "account.env")
	if err := os.WriteFile(path, []byte("DDB_USER=admin\nDDB_PASSWORD=123456\n"), 0600); err != nil {
		t.Fatal(err)
	}
	s, err := upstream.Connect(t.Context(), upstream.Source{Address: d.Address, Database: d.Database, CredentialsFile: path})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	names, err := s.Tables(t.Context())
	if err != nil || !slices.Contains(names, "observations") {
		t.Fatal(names, err)
	}
	start := time.Date(2026, 1, 2, 0, 0, 0, 0, timezone.Beijing)
	type row struct {
		Qty    int      `json:"qty"`
		Price  *float64 `json:"price"`
		Ticker string   `json:"ticker"`
	}
	rows, err := upstream.SelectWindow[row](t.Context(), s, upstream.Query{Table: "observations", Columns: "qty, price, ticker"}, "tradeday", upstream.DateWindow{Begin: start, End: start.AddDate(0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatal("wrong window size", len(rows))
	}
	if rows[0].Qty == 4 {
		rows[0], rows[1] = rows[1], rows[0]
	}
	if rows[0].Qty != 2 || rows[1].Qty != 4 {
		t.Fatal("wrong integer values")
	}
	if rows[0].Ticker != "000001" || rows[1].Ticker != "000001" {
		t.Fatal("ticker lost leading zeros")
	}
	if rows[0].Price == nil || *rows[0].Price != 12.34567890123 {
		t.Fatal("price changed precision")
	}
	if rows[1].Price != nil {
		t.Fatal("NULL price became a number")
	}
	type legacy struct {
		Qty string `json:"qty"`
	}
	original, err := upstream.Select[legacy](t.Context(), s, upstream.Query{Table: "observations", Columns: "qty"})
	if err != nil || len(original) != 3 || original[0].Qty == "" {
		t.Fatal("legacy projection changed", err)
	}
}
