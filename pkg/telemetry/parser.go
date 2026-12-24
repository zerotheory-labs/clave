package telemetry

import (
	"bufio"
	"io"
	"strconv"
	"strings"
)

// Sample represents a parsed Prometheus / OpenMetrics text-format sample line.
type Sample struct {
	Name   string
	Labels map[string]string
	Value  float64
}

// ParseOpenMetrics parses Prometheus text exposition format (0.0.4) and OpenMetrics 1.0 streams.
func ParseOpenMetrics(r io.Reader) ([]Sample, error) {
	var out []Sample
	scanner := bufio.NewScanner(r)
	// Support long metric lines with high-cardinality label sets.
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, 1024*1024)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		name, labels, rest, ok := splitMetricSelector(line)
		if !ok {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			continue
		}
		val, err := strconv.ParseFloat(fields[0], 64)
		if err != nil {
			continue
		}
		out = append(out, Sample{
			Name:   name,
			Labels: labels,
			Value:  val,
		})
	}
	return out, scanner.Err()
}

func splitMetricSelector(line string) (name string, labels map[string]string, rest string, ok bool) {
	braceIdx := strings.IndexByte(line, '{')
	spaceIdx := strings.IndexAny(line, " 	")

	if braceIdx == -1 || (spaceIdx != -1 && spaceIdx < braceIdx) {
		if spaceIdx == -1 {
			return "", nil, "", false
		}
		return line[:spaceIdx], nil, strings.TrimSpace(line[spaceIdx+1:]), true
	}

	name = strings.TrimSpace(line[:braceIdx])
	endBrace := findClosingBrace(line[braceIdx:])
	if endBrace == -1 {
		return "", nil, "", false
	}
	closePos := braceIdx + endBrace
	labelBlock := line[braceIdx+1 : closePos]
	rest = strings.TrimSpace(line[closePos+1:])
	return name, parseLabels(labelBlock), rest, true
}

func findClosingBrace(s string) int {
	inQuotes := false
	escaped := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if escaped {
			escaped = false
			continue
		}
		if ch == '\\' && inQuotes {
			escaped = true
			continue
		}
		if ch == '"' {
			inQuotes = !inQuotes
			continue
		}
		if ch == '}' && !inQuotes {
			return i
		}
	}
	return -1
}

func parseLabels(raw string) map[string]string {
	out := make(map[string]string)
	i := 0
	for i < len(raw) {
		for i < len(raw) && (raw[i] == ' ' || raw[i] == ',' || raw[i] == '	') {
			i++
		}
		if i >= len(raw) {
			break
		}
		eq := strings.IndexByte(raw[i:], '=')
		if eq == -1 {
			break
		}
		key := strings.TrimSpace(raw[i : i+eq])
		i += eq + 1
		for i < len(raw) && raw[i] == ' ' {
			i++
		}
		if i >= len(raw) || raw[i] != '"' {
			break
		}
		i++ // skip opening quote
		var sb strings.Builder
		for i < len(raw) {
			if raw[i] == '\\' && i+1 < len(raw) {
				i++
				sb.WriteByte(raw[i])
				i++
				continue
			}
			if raw[i] == '"' {
				i++
				break
			}
			sb.WriteByte(raw[i])
			i++
		}
		if key != "" {
			out[key] = sb.String()
		}
	}
	return out
}
