package config

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The deploy kits change the relay with kubectl directly and so skip
// relay-release.sh, the only image/config generation check. check-kits.sh
// lists every such step in a kit directory (exit 2) and passes a kit that
// changes the relay only through relay-release.sh (exit 0). The deploy repo
// runs it in CI or a pre-commit hook; the kits themselves are not changed here.
func TestCheckKitsRefusesARelayChangeOutsideTheReleaseScript(t *testing.T) {
	run := func(t *testing.T, files map[string]string) (int, string) {
		t.Helper()
		dir := t.TempDir()
		for name, body := range files {
			p := filepath.Join(dir, name)
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		out, err := exec.Command("bash", "../../scripts/check-kits.sh", dir).CombinedOutput()
		code := 0
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else if err != nil {
			t.Fatal(err)
		}
		return code, string(out)
	}
	bad := map[string]map[string]string{
		"image patch":               {"kit/README.md": "1. Apply: `kubectl patch deployment relay -n gold --type strategic --patch-file relay.patch.yaml`\n"},
		"config apply then restart": {"kit/40-relay-config.configmap.yaml": "# Apply: kubectl apply -f <this>; then kubectl -n gold rollout restart deploy/relay\n"},
		"set image":                 {"kit/roll.sh": "kubectl -n gold set image deployment/relay relay=img:2\n"},
		"manifest with an image":    {"kit/relay.yaml": "kind: Deployment\nmetadata:\n  name: relay\nspec:\n  template:\n    spec:\n      containers:\n        - name: relay\n          image: img:2\n"},
	}
	for name, files := range bad {
		t.Run(name, func(t *testing.T) {
			code, out := run(t, files)
			if code != 2 || !strings.Contains(out, "bypass:") {
				t.Fatalf("exit %d, want 2 with the bypass listed:\n%s", code, out)
			}
		})
	}
	good := map[string]map[string]string{
		"through the release script": {"kit/README.md": "1. scripts/relay-release.sh apply --image img:2 --config relay.yaml --namespace gold --deployment relay --container relay --config-volume config\n"},
		"another deployment":         {"kit/README.md": "kubectl -n gold patch deployment wing-relay --patch-file p.yaml\nkubectl -n gold rollout restart deploy/relay-poller\n"},
	}
	for name, files := range good {
		t.Run(name, func(t *testing.T) {
			if code, out := run(t, files); code != 0 {
				t.Fatalf("exit %d, want 0:\n%s", code, out)
			}
		})
	}
}
