// Package buildinfo reads the VCS stamp Go embeds at build time so startup
// logs and health endpoints can say exactly which revision is running.
package buildinfo

import "runtime/debug"

// Summary returns a short build identifier suitable for startup logs and health output.
func Summary() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	revision := ""
	modified := ""
	for _, setting := range info.Settings {
		switch setting.Key {
		case "vcs.revision":
			if len(setting.Value) > 12 {
				revision = setting.Value[:12]
			} else {
				revision = setting.Value
			}
		case "vcs.modified":
			modified = setting.Value
		}
	}
	if revision == "" {
		if info.Main.Version != "" && info.Main.Version != "(devel)" {
			return info.Main.Version
		}
		return "devel"
	}
	if modified == "true" {
		return revision + "-dirty"
	}
	return revision
}
