package opencost

import (
	"bytes"
	"encoding/hex"
	"testing"
	"time"
)

// NetworkInsight codec version 1 stored NetworkDetail.Bytes in GiB. Decoding
// version 1 data must convert it to bytes.
func TestNetworkDetail_DecodeVersion1ConvertsGiBToBytes(t *testing.T) {
	const gib = 84.375
	nd := &NetworkDetail{
		Cost:             10.125,
		Bytes:            gib,
		EndPoint:         "service-one",
		TrafficDirection: NetworkTrafficDirectionEgress,
		TrafficType:      NetworkTrafficTypeInternet,
	}

	data, err := nd.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	if data[0] != NetworkInsightCodecVersion {
		t.Fatalf("expected version byte %d, got %d", NetworkInsightCodecVersion, data[0])
	}
	data[0] = 1 // as written before the unit change

	var decoded NetworkDetail
	if err := decoded.UnmarshalBinary(data); err != nil {
		t.Fatalf("UnmarshalBinary: %v", err)
	}

	if want := gib * BytesPerGiB; decoded.Bytes != want {
		t.Errorf("Bytes = %v, want %v", decoded.Bytes, want)
	}
	if decoded.Cost != nd.Cost {
		t.Errorf("Cost = %v, want %v", decoded.Cost, nd.Cost)
	}
	if decoded.Key() != nd.Key() {
		t.Errorf("Key = %s, want %s", decoded.Key(), nd.Key())
	}
}

// Data written with the current version is already in bytes and must not be
// converted again.
func TestNetworkInsightSet_RoundTripKeepsBytes(t *testing.T) {
	const wantBytes = 90_596_966_400.0
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	nd := &NetworkDetail{
		Cost:             10.125,
		Bytes:            wantBytes,
		EndPoint:         "service-one",
		TrafficDirection: NetworkTrafficDirectionEgress,
		TrafficType:      NetworkTrafficTypeInternet,
	}
	ni := &NetworkInsight{
		Cluster:        "cluster-one",
		Namespace:      "namespace-one",
		Pod:            "pod-one",
		Labels:         map[string]string{},
		NetworkDetails: NetworkDetailsSet{nd.Key(): nd},
	}
	nis := NewNetworkInsightSet(start, start.Add(24*time.Hour))
	if err := nis.Insert(ni, []NetworkInsightProperty{}); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	data, err := nis.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	var decoded NetworkInsightSet
	if err := decoded.UnmarshalBinary(data); err != nil {
		t.Fatalf("UnmarshalBinary: %v", err)
	}

	if len(decoded.NetworkInsights) != 1 {
		t.Fatalf("expected 1 network insight, got %d", len(decoded.NetworkInsights))
	}
	for _, dni := range decoded.NetworkInsights {
		for _, dnd := range dni.NetworkDetails {
			if dnd.Bytes != wantBytes {
				t.Errorf("Bytes = %v, want %v", dnd.Bytes, wantBytes)
			}
		}
	}
}

// networkInsightSetV1Hex is a NetworkInsightSet encoded by codec version 1
// (before the unit change): one egress internet detail with Bytes = 84.375
// (GiB) and Cost = 10.125.
const networkInsightSetV1Hex = "" +
	"42475354090000002100636c75737465722d6f6e652f6e616d6573706163652d" +
	"6f6e652f706f642d6f6e650b00636c75737465722d6f6e650d006e616d657370" +
	"6163652d6f6e6500000700706f642d6f6e651b00736572766963652d6f6e652f" +
	"4567726573732f496e7465726e65740b00736572766963652d6f6e6506004567" +
	"726573730800496e7465726e6574010101000000000000000100000000010100" +
	"0000020000000300000004000000030000000100000000030000000300000000" +
	"0000000000000000000000000000000000000000000000000000000000000001" +
	"0100000005000000010000000001000000000040244000000000001855400600" +
	"000007000000080000000000000012010f000000010000000ee2a00500000000" +
	"00ffff010f000000010000000ee2a1568000000000ffff"

// Data written by codec version 1 must decode with Bytes in bytes, through
// both the in-memory and the reader-based decode paths.
func TestNetworkInsightSet_DecodeVersion1Fixture(t *testing.T) {
	data, err := hex.DecodeString(networkInsightSetV1Hex)
	if err != nil {
		t.Fatalf("decode hex: %v", err)
	}

	decoders := map[string]func(*NetworkInsightSet) error{
		"UnmarshalBinary": func(nis *NetworkInsightSet) error { return nis.UnmarshalBinary(data) },
		"UnmarshalBinaryFromReader": func(nis *NetworkInsightSet) error {
			return nis.UnmarshalBinaryFromReader(bytes.NewReader(data))
		},
	}
	for name, decode := range decoders {
		t.Run(name, func(t *testing.T) {
			var nis NetworkInsightSet
			if err := decode(&nis); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if len(nis.NetworkInsights) != 1 {
				t.Fatalf("expected 1 network insight, got %d", len(nis.NetworkInsights))
			}
			for _, ni := range nis.NetworkInsights {
				if len(ni.NetworkDetails) != 1 {
					t.Fatalf("expected 1 network detail, got %d", len(ni.NetworkDetails))
				}
				for _, nd := range ni.NetworkDetails {
					if want := 84.375 * BytesPerGiB; nd.Bytes != want {
						t.Errorf("Bytes = %v, want %v", nd.Bytes, want)
					}
					if nd.Cost != 10.125 {
						t.Errorf("Cost = %v, want 10.125", nd.Cost)
					}
				}
			}
		})
	}
}
