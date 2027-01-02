package config

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// The image runs only a config of its own generation: a config without the
// key (written for the images before enforcement) or of another release is
// refused before anything starts.
func TestConfigGenerationMustMatchTheImage(t *testing.T) {
	for _, g := range []int{0, ImageConfigGeneration + 1} {
		if err := (&RelayConfig{ConfigGeneration: g}).CheckConfigGeneration(); err == nil || !strings.Contains(err.Error(), "together") {
			t.Errorf("generation %d: %v, want a refusal", g, err)
		}
	}
	if err := (&RelayConfig{ConfigGeneration: ImageConfigGeneration}).CheckConfigGeneration(); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadRelay(writeTemp(t, "config_generation: 1\nmode: live\nstorage:\n  postgres:\n    connection_string: x\n"))
	if err != nil || cfg.ConfigGeneration != 1 {
		t.Fatalf("load: %v %+v", err, cfg)
	}
}

// The shipped config, the Dockerfile label and the constant agree.
func TestShippedConfigDockerfileAndImageAgree(t *testing.T) {
	df, err := os.ReadFile("../../Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^LABEL org\.lightgate\.relay\.config-generation="(\d+)"`).FindSubmatch(df)
	if m == nil {
		t.Fatal("Dockerfile has no org.lightgate.relay.config-generation label")
	}
	if g, _ := strconv.Atoi(string(m[1])); g != ImageConfigGeneration {
		t.Fatalf("Dockerfile label %d, image constant %d", g, ImageConfigGeneration)
	}
	raw, err := os.ReadFile("../../relay.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`(?m)^config_generation: ` + strconv.Itoa(ImageConfigGeneration) + `$`).Match(raw) {
		t.Fatal("relay.yaml does not declare this image's config_generation")
	}
}

// The release script refuses an image and a config of different
// generations, in both directions, before it touches the cluster, and with
// matching ones changes the image and the config volume in one patch.
func TestReleaseScriptRefusesAMismatch(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("no bash")
	}
	bin := t.TempDir()
	log := filepath.Join(bin, "kubectl.log")
	// docker: images named *old* have no label and no config-generation
	// subcommand (the images before enforcement); *new* ones carry label 1.
	stub := func(name, body string) {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/usr/bin/env bash\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	stub("docker", `case "$1" in
  image) [ "$2" = inspect ] || exit 1; for a; do img=$a; done
         case "$*" in *Labels*) case "$img" in *new*) echo 1 ;; *) echo "<no value>" ;; esac ;; esac ;;
  pull) exit 0 ;;
  run) exit 2 ;;
esac`)
	stub("kubectl", `echo "kubectl $*" >> `+log+`; [ "$*" != "${*%apply -f -}" ] && cat >/dev/null; exit 0`)
	newCfg := writeTemp(t, "config_generation: 1\nmode: live\n")
	oldCfg := writeTemp(t, "mode: live\nregistry:\n  blend:\n    allow_unknown_v2: true\n")
	run := func(args ...string) (int, string) {
		cmd := exec.Command("bash", append([]string{"../../scripts/relay-release.sh"}, args...)...)
		cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"))
		out, err := cmd.CombinedOutput()
		if ee, ok := err.(*exec.ExitError); ok {
			return ee.ExitCode(), string(out)
		}
		if err != nil {
			t.Fatal(err)
		}
		return 0, string(out)
	}
	apply := func(image, cfg string) []string {
		return []string{"apply", "--image", image, "--config", cfg, "--namespace", "ns", "--deployment", "relay",
			"--container", "relay", "--config-volume", "config"}
	}
	for _, c := range []struct{ image, cfg string }{{"reg/relay:old", newCfg}, {"reg/relay:new", oldCfg}} {
		if code, out := run(apply(c.image, c.cfg)...); code != 2 || !strings.Contains(out, "REFUSED") {
			t.Fatalf("%s + %s: exit %d, want 2 (REFUSED):\n%s", c.image, filepath.Base(c.cfg), code, out)
		}
	}
	if b, _ := os.ReadFile(log); len(b) != 0 {
		t.Fatalf("a refused release touched the cluster:\n%s", b)
	}
	for _, c := range []struct{ image, cfg string }{{"reg/relay:new", newCfg}, {"reg/relay:old", oldCfg}} {
		if code, out := run(apply(c.image, c.cfg)...); code != 0 {
			t.Fatalf("%s + %s: exit %d:\n%s", c.image, filepath.Base(c.cfg), code, out)
		}
	}
	b, _ := os.ReadFile(log)
	var patches []string
	for _, l := range strings.Split(string(b), "\n") {
		if strings.Contains(l, " patch deployment relay ") {
			patches = append(patches, l)
		}
	}
	if len(patches) != 2 {
		t.Fatalf("want one deployment patch per release, got:\n%s", b)
	}
	for i, img := range []string{"reg/relay:new", "reg/relay:old"} {
		if !strings.Contains(patches[i], `"image":"`+img+`"`) || !strings.Contains(patches[i], `"configMap":{"name":"relay-config-`) {
			t.Errorf("patch %d does not set the image and the config together: %s", i, patches[i])
		}
	}
}

func writeTemp(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "relay.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}
