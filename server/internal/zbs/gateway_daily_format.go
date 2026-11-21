package zbs

import (
	"strings"
	"time"
)

// Formatting operates on validated decimal strings, never floating point.
func groupDailyInteger(value string) string {
	var result strings.Builder
	for i := 0; i < len(value); i++ {
		if i > 0 && (len(value)-i)%3 == 0 {
			result.WriteByte('.')
		}
		result.WriteByte(value[i])
	}
	return result.String()
}

func formatDailyUSD(value string) string {
	whole, fraction, _ := strings.Cut(value, ".")
	fraction = strings.TrimRight(fraction, "0")
	for len(fraction) < 2 {
		fraction += "0"
	}
	return groupDailyInteger(whole) + "," + fraction
}

// Presentation is separate from canonical content used by existing delivery
// digests. Only the visible heading and number/time formatting differ; cosmetic
// changes must not invalidate an already claimed request.
func displayDailyReport(p dailyReport) string {
	if p.Status == "BLOCKED" {
		return strings.Replace(formatDailyReport(p), "ULTRON —", "FRIDAY —", 1)
	}
	providers := make(map[string]map[string]string, len(p.Providers))
	for provider, values := range p.Providers {
		formatted := make(map[string]string, len(values))
		for key, value := range values {
			if key == "cost_usd" || key == "usage_usd_credits" {
				formatted[key] = formatDailyUSD(value)
			} else {
				formatted[key] = groupDailyInteger(value)
			}
		}
		providers[provider] = formatted
	}
	p.Providers = providers
	stamp, _ := time.Parse(time.RFC3339Nano, p.SnapshotAt)
	p.SnapshotAt = stamp.In(time.FixedZone("ICT", 7*60*60)).Format("02/01/2006 15:04:05") + " (giờ Việt Nam, UTC+7)"
	return strings.Replace(formatDailyReport(p), "ULTRON —", "FRIDAY —", 1)
}
