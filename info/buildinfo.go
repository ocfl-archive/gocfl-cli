package info

import (
	"fmt"
	"runtime/debug"
	"strings"
	"time"
)

var VCSRevision string
var VCSTime time.Time
var MainVersion string
var GoVersion string
var Version string

func init() {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return
	}
	MainVersion = info.Main.Version
	GoVersion = info.GoVersion
	for _, setting := range info.Settings {
		switch setting.Key {
		case "vcs.revision":
			VCSRevision = setting.Value
		case "vcs.time":
			if t, err := time.Parse(time.RFC3339, setting.Value); err == nil {
				VCSTime = t
			}
		}
	}
	var parts []string
	if MainVersion != "" {
		parts = append(parts, MainVersion)
	}
	if VCSRevision != "" {
		parts = append(parts, VCSRevision)
	}
	if !VCSTime.IsZero() {
		parts = append(parts, fmt.Sprintf("(%s)", VCSTime.Format(time.RFC3339)))
	}
	if GoVersion != "" {
		parts = append(parts, GoVersion)
	}
	Version = strings.Join(parts, " ")
}
