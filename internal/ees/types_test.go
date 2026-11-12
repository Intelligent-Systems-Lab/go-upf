package ees

import (
	"encoding/json"
	"regexp"
	"testing"
)

func TestVolumeMeasurementJSONUsesTrafficVolume(t *testing.T) {
	v := VolumeMeasurement{
		TotalVolume:   formatTrafficVolume(13000),
		UlVolume:      formatTrafficVolume(5000),
		DlVolume:      formatTrafficVolume(8000),
		UlNbOfPackets: 3,
	}
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err = json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	pattern := regexp.MustCompile(`^\d+(\.\d+)? (B|kB|MB|GB|TB)$`)
	want := map[string]string{"totalVolume": "13000 B", "ulVolume": "5000 B", "dlVolume": "8000 B"}
	for key, value := range want {
		s, ok := got[key].(string)
		if !ok || s != value || !pattern.MatchString(s) {
			t.Errorf("%s = %v, want %q", key, got[key], value)
		}
	}
	if got["ulNbOfPackets"] != float64(3) {
		t.Errorf("ulNbOfPackets = %v, want number 3", got["ulNbOfPackets"])
	}
}
