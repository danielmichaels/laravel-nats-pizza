package pizza

import "time"

// Season is a holiday that dresses up the store and adds its specials to
// the menu from First to Last, both days included.
type Season struct {
	Slug   string
	Name   string
	First  time.Time
	Last   time.Time
	Pizzas []Pizza
}

var (
	christmasPizzas = []Pizza{
		{Slug: "glazed-ham", Name: "Ham & cranberry", Cents: 2190, Special: true},
		{Slug: "prawn-mango", Name: "Prawn & mango", Cents: 2290, Special: true},
	}
	easterPizzas = []Pizza{
		{Slug: "hot-cross-bun", Name: "Hot cross bun", Cents: 1790, Special: true},
		{Slug: "lamb-mint", Name: "Lamb & mint", Cents: 2190, Special: true},
	}
)

// SeasonAt is the season on the day of t, or nil. Christmas runs from 1 to
// 26 December. Easter runs from Palm Sunday to Easter Monday.
func SeasonAt(t time.Time) *Season {
	y, loc := t.Year(), t.Location()
	easter := easterSunday(y, loc)
	for _, s := range []Season{
		{Slug: "christmas", Name: "Christmas", First: time.Date(y, time.December, 1, 0, 0, 0, 0, loc), Last: time.Date(y, time.December, 26, 0, 0, 0, 0, loc), Pizzas: christmasPizzas},
		{Slug: "easter", Name: "Easter", First: easter.AddDate(0, 0, -7), Last: easter.AddDate(0, 0, 1), Pizzas: easterPizzas},
	} {
		if !t.Before(s.First) && t.Before(s.Last.AddDate(0, 0, 1)) {
			return &s
		}
	}
	return nil
}

// easterSunday is Western Easter Sunday in the year, by the anonymous
// Gregorian algorithm.
func easterSunday(y int, loc *time.Location) time.Time {
	a, b, c := y%19, y/100, y%100
	d, e := b/4, b%4
	f := (b + 8) / 25
	g := (b - f + 1) / 3
	h := (19*a + b - d - g + 15) % 30
	i, k := c/4, c%4
	l := (32 + 2*e + 2*i - h - k) % 7
	m := (a + 11*h + 22*l) / 451
	n := h + l - 7*m + 114
	return time.Date(y, time.Month(n/31), n%31+1, 0, 0, 0, 0, loc)
}
