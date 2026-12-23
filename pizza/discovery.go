package pizza

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

const (
	// ServiceVersion is what the store's services advertise.
	ServiceVersion = "1.0.0"
	// SubjectServiceStats asks every NATS micro service for its statistics.
	SubjectServiceStats = "$SRV.STATS"
	discoverWithin      = 500 * time.Millisecond
	discoverStall       = 100 * time.Millisecond
)

// ServiceInstance is one running copy of a service. Its counters start at
// zero when its process starts.
type ServiceInstance struct {
	Name      string            `json:"name"`
	ID        string            `json:"id"`
	Version   string            `json:"version"`
	Endpoints []ServiceEndpoint `json:"endpoints"`
}

type ServiceEndpoint struct {
	Subject    string `json:"subject"`
	QueueGroup string `json:"queue_group"`
	Requests   int64  `json:"num_requests"`
	Errors     int64  `json:"num_errors"`
	// LastError is "code:description" in the NATS micro protocol.
	LastError string `json:"last_error"`
	// AverageNanos is a number, because encoding/json/v2 has no default
	// format for a time.Duration.
	AverageNanos int64 `json:"average_processing_time"`
}

func (e ServiceEndpoint) LastErrorDescription() string {
	if _, description, _ := strings.Cut(e.LastError, ":"); description != "" {
		return description
	}
	return e.LastError
}

func (e ServiceEndpoint) Average() time.Duration { return time.Duration(e.AverageNanos) }

// Discover lists the services that answer now, whatever process or language
// runs them. An empty list means that none answered.
func Discover(ctx context.Context) ([]ServiceInstance, error) {
	ctx, cancel := context.WithTimeout(ctx, discoverWithin)
	defer cancel()
	replies, err := laravelnats.RequestMany[ServiceInstance](ctx, SubjectServiceStats, nil, laravelnats.Stall(discoverStall))
	if err != nil {
		return nil, err
	}
	instances := []ServiceInstance{}
	for r, err := range replies {
		if err == nil {
			instances = append(instances, r.Value)
		}
	}
	slices.SortFunc(instances, func(a, b ServiceInstance) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	return instances, nil
}
