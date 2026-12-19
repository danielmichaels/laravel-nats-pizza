package pizza

import (
	"testing"
	"time"
)

func TestSeasonAt(t *testing.T) {
	day := func(y int, m time.Month, d, h int) time.Time { return time.Date(y, m, d, h, 0, 0, 0, time.UTC) }
	for _, c := range []struct {
		at   time.Time
		want string
	}{
		{day(2026, time.November, 30, 23), ""},
		{day(2026, time.December, 1, 0), "christmas"},
		{day(2026, time.December, 26, 23), "christmas"},
		{day(2026, time.December, 27, 0), ""},
		{day(2027, time.March, 20, 23), ""},
		{day(2027, time.March, 21, 0), "easter"},
		{day(2027, time.March, 29, 23), "easter"},
		{day(2027, time.March, 30, 0), ""},
		{day(2028, time.April, 9, 12), "easter"},
		{day(2028, time.April, 18, 0), ""},
	} {
		got := ""
		if s := SeasonAt(c.at); s != nil {
			got = s.Slug
		}
		if got != c.want {
			t.Errorf("SeasonAt(%s) = %q, want %q", c.at.Format(time.DateTime), got, c.want)
		}
	}
}
