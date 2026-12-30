package upgrades

import (
	"errors"
	"net/http"

	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

func Store(r *web.Request) *web.Response {
	upgrade, ok := pizza.FindUpgrade(r.PathValue("upgrade"))
	if !ok {
		return web.Abort(http.StatusNotFound)
	}
	err := pizza.Buy(r, pizza.GuestOf(r), upgrade)
	switch {
	case errors.Is(err, pizza.ErrRunning):
		return web.Invalid("upgrade", "Someone just started that one. It has to wear off first.")
	case errors.Is(err, pizza.ErrShort):
		return web.Invalid("upgrade", "There isn't enough in the till. Someone may have just spent it.")
	case errors.Is(err, pizza.ErrTooSoon):
		return web.Invalid("upgrade", "You just bought something. Give the others a minute.")
	case err != nil:
		return web.Fail(err)
	}
	return web.Back().With("status", "You bought "+upgrade.What()+".")
}
