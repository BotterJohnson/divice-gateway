package location

import "testing"

// TestParsePoint 覆盖两种报文都可能出现的占位值、单项零、非法值和舍入边界。
func TestParsePoint(t *testing.T) {
	cases := []struct {
		lng, lat string
		want     Point
		ok       bool
	}{
		{"0", "0", Point{}, false},
		{"-0.0", "+0.0000004", Point{}, false},
		{"0", "-1.1234565", Point{0, -1123457}, true},
		{"180", "0", Point{180000000, 0}, true},
		{" -180.000000 ", "+90", Point{-180000000, 90000000}, true},
		{"113.123456789", "23.00000", Point{113123457, 23000000}, true},
		{"-0.0000005", "0", Point{-1, 0}, true},
		{"", "2", Point{}, false}, {"1", " ", Point{}, false},
		{"1e2", "2", Point{}, false}, {"-1", "-90.0000001", Point{}, false},
		{"180.0000001", "0", Point{}, false}, {"NaN", "3", Point{}, false},
		{"1", "Inf", Point{}, false}, {"1.2.3", "0", Point{}, false},
		{"99999999999999", "1", Point{}, false}, {".", "123", Point{}, false},
	}
	for i, tc := range cases {
		got, ok := ParsePoint(tc.lng, tc.lat)
		if got != tc.want || ok != tc.ok {
			t.Fatalf("case %d got %v,%v", i, got, ok)
		}
	}
}
