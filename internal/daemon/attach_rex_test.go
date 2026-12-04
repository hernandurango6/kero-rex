package daemon

import (
	"testing"

	"kero/internal/proto"
	"kero/internal/rexconn"
)

func TestRexThemeRoundTrip(t *testing.T) {
	// proto.Theme → set_theme args → stream event → proto.Theme.
	var th proto.Theme
	th.Foreground = [4]byte{0xd6, 0xde, 0xeb, 255}
	th.Background = [4]byte{0x01, 0x16, 0x27, 255}
	th.Cursor = [4]byte{0x80, 0xa4, 0xc2, 255}
	th.Palette[1] = [4]byte{0xef, 0x53, 0x50, 255}
	th.Palette[15] = [4]byte{0xff, 0xff, 0xff, 255}

	fg, bg, cursor, scheme, palette := rexThemeArgs(th)
	if fg != "d6deeb" || bg != "011627" || cursor != "80a4c2" || scheme != "" {
		t.Fatalf("args: %q %q %q %q", fg, bg, cursor, scheme)
	}
	if len(palette) != 2 || palette[0] != "1=#ef5350" || palette[1] != "15=#ffffff" {
		t.Fatalf("palette: %v", palette)
	}

	ev := rexconn.StreamEvent{
		Type:        "theme",
		Foreground:  "#d6deeb",
		Background:  "#011627",
		Cursor:      "#80a4c2",
		Palette:     []string{"1=#ef5350", "15=#ffffff"},
		Scheme:      "dark",
	}
	got := rexTheme(ev)
	if got.Foreground != th.Foreground || got.Background != th.Background || got.Cursor != th.Cursor {
		t.Fatalf("colors: %+v", got)
	}
	if got.Palette[1] != th.Palette[1] || got.Palette[15] != th.Palette[15] || got.Palette[0] != [4]byte{} {
		t.Fatalf("palette: %+v", got.Palette)
	}
}

func TestRexColorEdge(t *testing.T) {
	if c := rexColor(""); c != [4]byte{} {
		t.Fatalf("empty color = %v", c)
	}
	if c := rexColor("#xyz"); c != [4]byte{} {
		t.Fatalf("bad color = %v", c)
	}
	if c := rexColor("RRGGBB"); c != [4]byte{} {
		t.Fatalf("non-hex = %v", c)
	}
	if h := rexHex([4]byte{}); h != "" {
		t.Fatalf("zero color hex = %q", h)
	}
	if h := rexHex([4]byte{1, 2, 3, 0}); h != "" {
		t.Fatalf("A0 color hex = %q", h)
	}
}
