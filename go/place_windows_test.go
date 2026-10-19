//go:build windows

package download

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"golang.org/x/sys/windows"
)

func TestReusedDeliveryKeepsTheNetworkFileAccessList(t *testing.T) {
	r, store, _ := newRunner(t)
	body, digest := payload(t, 4096)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write(body)
	}))
	t.Cleanup(server.Close)
	spec := Spec{
		Artifact: Artifact{Size: int64(len(body)), Digest: digest},
		Sources:  []Source{{Scheme: "http", Locator: server.URL}},
		Sink:     Sink{Final: "out/network.bin"},
	}
	network, err := Submit(store, spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Run(t.Context(), network); err != nil {
		t.Fatal(err)
	}
	server.Close()
	spec.Sink.Final = "out/reused.bin"
	reused, err := Submit(store, spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Run(t.Context(), reused); err != nil {
		t.Fatalf("reuse reached the closed network source: %v", err)
	}
	readACL := func(path string) string {
		t.Helper()
		sd, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
		if err != nil {
			t.Fatal(err)
		}
		return sd.String()
	}
	if want, got := readACL(finalOf(t, store, network)), readACL(finalOf(t, store, reused)); want == "" || got != want {
		t.Fatalf("network DACL %q, reused DACL %q", want, got)
	}
}
