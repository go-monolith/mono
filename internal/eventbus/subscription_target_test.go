package eventbus

import "testing"

func TestSubscriptionTarget(t *testing.T) {
	for subject, want := range map[string]string{ // "" : receives no module's messages
		"services.billing.charge":        "billing",
		"*.billing.charge":               "billing",
		">":                              "*",
		"*.>":                            "*",
		"*.*.charge":                     "*",
		"*":                              "",
		"*.x":                            "",
		"mono.delayed.billing.charge.id": "billing",
		"mono.delayed.billing.charge.*":  "billing",
		"mono.>":                         "*",
		"mono.*.>":                       "*",
		"mono.*.*.charge.*":              "*",
		"mono.*.billing.charge.*":        "billing",
		"mono.*.billing.>":               "billing",
		"*.*.billing.charge.x":           "*",
		// Matches services.delayed.billing.… of a module named "delayed" too.
		"*.delayed.billing.charge.*": "*",
		"*.delayed.delayed.charge.*": "delayed",
		"mono.*":                     "",
		"mono.*.billing.charge":      "",
		"mono.*.a.b.c.d":             "",
		"mono.dead-letter.>":         "",
		"events.billing.>":           "",
	} {
		got, ok := SubscriptionTarget(subject)
		if got != want || ok != (want != "") {
			t.Errorf("%s: %q, %v; want %q", subject, got, ok, want)
		}
	}
}
