package zbs

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDailyDisplayGroupsNumbersWithoutRounding(t *testing.T) {
	cases := []struct{ input, want string }{
		{"0", "0,00"},
		{"7", "7,00"},
		{"12.3", "12,30"},
		{"1234.567890", "1.234,56789"},
		{"0.000012", "0,000012"},
		{"123456789012345678.123456789012345678", "123.456.789.012.345.678,123456789012345678"},
	}
	for _, tc := range cases {
		if got := formatDailyUSD(tc.input); got != tc.want {
			t.Fatalf("%s formatted as %s, want %s", tc.input, got, tc.want)
		}
	}
	if got := groupDailyInteger("123456789012345678901234"); got != "123.456.789.012.345.678.901.234" {
		t.Fatalf("large token count formatted as %s", got)
	}
}

func TestDailyDisplayKeepsCanonicalDigestAndInput(t *testing.T) {
	p := syntheticDaily()
	const oldDigest = "6deba8c6e7c8767db543e8f9674bec25eb0c1c32f418c2df65913e3c18bae7b0"
	if got := dailyReportDigest(p); got != oldDigest {
		t.Fatalf("previous canonical digest changed: %s", got)
	}
	p.Providers["OpenRouter"]["tokens_total"] = "1234567"
	p.Providers["OpenRouter"]["usage_usd_credits"] = "1234.567890"
	p.Providers["Anthropic"]["web_search_count"] = "1234567"
	p.Providers["Anthropic"]["cost_usd"] = "0.000012"
	before, _ := json.Marshal(p)
	text := displayDailyReport(p)
	for _, part := range []string{"1.234.567", "1.234,56789 USD credits", "0,000012 USD", "28/10/2026 07:30:33 (giờ Việt Nam, UTC+7)", "Ngày dữ liệu: 2026-10-27 UTC"} {
		if !strings.Contains(text, part) {
			t.Fatalf("missing displayed value %q", part)
		}
	}
	if strings.Contains(text, "1234.567890") || strings.Contains(text, "0.000012") {
		t.Fatal("display leaked unformatted decimal")
	}
	after, _ := json.Marshal(p)
	if string(before) != string(after) {
		t.Fatal("display mutated report input")
	}
	if got := dailyReportDigest(syntheticDaily()); got != oldDigest {
		t.Fatalf("canonical digest changed after display: %s", got)
	}
}

func TestDailyDisplayCrossesVietnamMidnight(t *testing.T) {
	p := syntheticDaily()
	p.SnapshotAt = "2026-10-28T18:30:33Z"
	if got := displayDailyReport(p); !strings.Contains(got, "29/10/2026 01:30:33 (giờ Việt Nam, UTC+7)") ||
		!strings.Contains(got, "Ngày dữ liệu: 2026-10-27 UTC") {
		t.Fatalf("incorrect display across Vietnam midnight: %s", got)
	}
}

func TestDailyDisplayBLOCKEDNeverAddsNumbers(t *testing.T) {
	p := dailyReport{Version: 1, RequestID: dailyRequestID("2026-10-27"), Cutoff: "2026-10-27", Scope: "providers-only", Timezone: "UTC", Status: "BLOCKED", Blocker: "BLOCKED_COVERAGE"}
	oldDigest := dailyReportDigest(p)
	text := displayDailyReport(p)
	if !strings.HasPrefix(text, "FRIDAY — ") {
		t.Fatalf("BLOCKED display heading is not FRIDAY: %s", text)
	}
	if strings.Count(text, "FRIDAY") != 1 || strings.Contains(text, "ULTRON") {
		t.Fatalf("BLOCKED display brand leaked: %s", text)
	}
	if got := dailyReportDigest(p); got != oldDigest {
		t.Fatalf("BLOCKED display changed canonical digest: %s", got)
	}
	want := "ULTRON" + strings.TrimPrefix(text, "FRIDAY")
	if want != formatDailyReport(p) {
		t.Fatalf("BLOCKED display changed more than the heading: %s", text)
	}
}

func TestDailyDisplayUsesFRIDAYHeadingOnly(t *testing.T) {
	blocked := dailyReport{Version: 1, RequestID: dailyRequestID("2026-10-27"), Cutoff: "2026-10-27", Scope: "providers-only", Timezone: "UTC", Status: "BLOCKED", Blocker: "BLOCKED_COVERAGE"}
	for _, p := range []dailyReport{blocked, syntheticDaily()} {
		display := displayDailyReport(p)
		canonical := formatDailyReport(p)
		if !strings.HasPrefix(display, "FRIDAY — báo cáo OpenRouter + Anthropic\n") {
			t.Fatalf("display heading is not FRIDAY: %s", display)
		}
		if !strings.HasPrefix(canonical, "ULTRON — báo cáo OpenRouter + Anthropic\n") {
			t.Fatalf("canonical content changed: %s", canonical)
		}
		if strings.Contains(display, "ULTRON") {
			t.Fatalf("display still carries the old brand: %s", display)
		}
	}
	if got := dailyReportDigest(syntheticDaily()); got != "6deba8c6e7c8767db543e8f9674bec25eb0c1c32f418c2df65913e3c18bae7b0" {
		t.Fatalf("canonical digest changed: %s", got)
	}
}
