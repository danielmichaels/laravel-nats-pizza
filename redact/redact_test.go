package redact

import (
	"strings"
	"testing"
)

func TestString(t *testing.T) {
	for _, tc := range []struct {
		in      string
		private []string
	}{
		{`{"job":"pizza.place-order","data":{"guest_id":"8ecf655a764ce649","pizza":"margherita"}}`, []string{"8ecf655a764ce649"}},
		{`$KV.LARAVEL_SESSIONS.S5KX0NY2sE1Hy2xNwXcTyo2oLX5Z3obelJ4zBg19`, []string{"S5KX0NY2sE1Hy2xNwXcTyo2oLX5Z3obelJ4zBg19"}},
		{`$KV.LARAVEL_CACHE.pizza.rate_limit=3Acc89a6cbbc95e736bd7c0a41236e6a2c`, []string{"cc89a6cbbc95e736bd7c0a41236e6a2c"}},
		{`{"courier":"youber","slot":1,"owner":"K3JQ7ZT2M5XW4RBN6YHD2PCVLA"}`, []string{"K3JQ7ZT2M5XW4RBN6YHD2PCVLA"}},
		{`$KV.LARAVEL_FEATURES.pineapple.Guest.2c53d2f91b7f5319`, []string{"2c53d2f91b7f5319"}},
		{`order-ip:203.0.113.7`, []string{"203.0.113.7"}},
		{`host x.203.0.113.7 and fdaa:0:1:a7b:1::2`, []string{"203.0.113.7", "fdaa:0:1:a7b:1::2"}},
	} {
		out := String(tc.in)
		for _, p := range tc.private {
			if strings.Contains(out, p) {
				t.Errorf("String(%q) = %q, which still holds %q", tc.in, out, p)
			}
		}
		if !strings.Contains(out, "hash:") {
			t.Errorf("String(%q) = %q, with no hash", tc.in, out)
		}
	}

	for _, keep := range []string{
		`$JS.ACK.LARAVEL_QUEUES.default.1.12.8.1797502603609191382.0`,
		`{"run":"01a28381-06ff-7e4d-ab71-22e68a872660","at":"2026-12-17T10:16:37.589Z"}`,
		`$KV.LARAVEL_LOCKS.pizza.claim.orders.1.kitchen`,
		`{"host":"127.0.0.1"}`,
	} {
		if out := String(keep); out != keep {
			t.Errorf("String(%q) = %q, want it unchanged", keep, out)
		}
	}

	if String("8ecf655a764ce649") != String("8ecf655a764ce649") {
		t.Error("the same value hashes differently")
	}
}
