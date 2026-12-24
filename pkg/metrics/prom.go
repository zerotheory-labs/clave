package metrics

import (
	"fmt"
	"io"
	"sort"
)

type Gauge struct {
	Name   string
	Help   string
	Labels map[string]string
	Value  float64
}

func WriteText(w io.Writer, gauges []Gauge) {
	seenHelp := map[string]bool{}
	for _, g := range gauges {
		if !seenHelp[g.Name] && g.Help != "" {
			fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n", g.Name, g.Help, g.Name)
			seenHelp[g.Name] = true
		}
		if len(g.Labels) == 0 {
			fmt.Fprintf(w, "%s %g\n", g.Name, g.Value)
			continue
		}
		keys := make([]string, 0, len(g.Labels))
		for k := range g.Labels {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var labelStr string
		for i, k := range keys {
			if i > 0 {
				labelStr += ","
			}
			labelStr += fmt.Sprintf("%s=%q", k, g.Labels[k])
		}
		fmt.Fprintf(w, "%s{%s} %g\n", g.Name, labelStr, g.Value)
	}
}
