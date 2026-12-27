package bootstrap

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/middleware"
	"go.laravel.com/schedule"
	"go.laravel.com/web"

	laravelnats "github.com/danielmichaels/laravel-nats"

	"github.com/danielmichaels/laravel-nats-pizza/database/migrations"
	"github.com/danielmichaels/laravel-nats-pizza/demo"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/redact"
	"github.com/danielmichaels/laravel-nats-pizza/routes"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

// Public is the public directory that main embeds in the binary.
var Public fs.FS

func Options() laravel.Options {
	var trustedProxy string
	return laravel.Options{
		Packages: []laravel.Package{laravelnats.Install(func(cfg *laravelnats.Config) {
			cfg.Services = pizza.Services
			cfg.QueueBlockFor = time.Second

			cfg.EventsStream.Subjects = pizza.EventsSubjects
			cfg.EventsStream.MaxAge = 24 * time.Hour
			cfg.EventsStream.MaxBytes = 32 << 20

			demo.Configure(cfg)
		})},
		Routes: laravel.Routes{
			Web:    routes.Web,
			Health: "/up",
		},
		Configure: func(cfg *config.Config, env *config.Env) {
			trustedProxy = env.String("TRUSTED_PROXY")
			if Public != nil {
				if err := publish(Public, cfg.App.PublicPath()); err != nil {
					panic(err)
				}
			}
		},
		Middleware: func(m *laravel.Middleware, cfg *config.Config) {
			if trustedProxy != "" {
				m.TrustedProxies = []string{trustedProxy}
			}
		},
		LogHandler: func(next slog.Handler, env *config.Env) (slog.Handler, error) {
			return redact.Handler(next), nil
		},
		Errors:     web.Errors{Respond: finishError},
		Drivers:    []db.Driver{sqlite.Driver},
		Migrations: migrations.All,
		Features:   pizza.Features,
		Jobs:       []any{pizza.PrintReceipt{}, pizza.PlaceOrder{}},
		Workflows:  []any{pizza.Deliver{}},
		Listeners:  []laravel.Listener{laravel.Listen(pizza.CountRefusal)},
		Schedule: func(ctx context.Context, s *schedule.Schedule) {
			s.Call("driver locations", pizza.PublishLocations).EverySecond().OnOneRunner()
			s.Command("workflow:recover").EveryFiveMinutes()

			demo.Schedule(s)
		},
	}
}

// finishError sends a form whose session expired back to the form, and
// renders other errors that a browser sees as the app's error page.
func finishError(r *web.Request, res *web.Response, err error) *web.Response {
	switch {
	case r.ExpectsJSON(), err == nil, res.Status < 400, !r.HasSession():
		return res
	case errors.Is(err, middleware.ErrCSRFTokenMismatch) && r.Method != http.MethodGet:
		return web.Back().WithStatus(http.StatusSeeOther).With("status", "The page expired. Please try again.")
	case res.Status >= 500 && config.From(r).App.Debug:
		return res
	}
	page := views.Render(r, views.ErrorPage(res.Status, web.PublicMessage(r, err))).WithStatus(res.Status)
	for key, values := range res.Header {
		if key != "Content-Type" && key != "Content-Length" {
			page.Header[key] = values
		}
	}
	return page
}

// publish writes each embedded public file to dir, because Laravel serves
// public files from disk.
func publish(files fs.FS, dir string) error {
	return fs.WalkDir(files, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		target := filepath.Join(dir, filepath.FromSlash(path))
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := fs.ReadFile(files, path)
		if err != nil {
			return err
		}
		if old, err := os.ReadFile(target); err == nil && string(old) == string(data) {
			return nil
		}
		return os.WriteFile(target, data, 0o644)
	})
}
