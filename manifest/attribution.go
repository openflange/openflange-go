package manifest

import (
	"regexp"
	"strings"
)

var (
	commentRe  = regexp.MustCompile(`(?s)<!--.*?(-->|\z)`)
	fenceRe    = regexp.MustCompile("^ {0,3}(`{3,}|~{3,})")
	linkTailRe = regexp.MustCompile(`\]\(\s*<?https://openflange\.org/>?(?:\s+(?:"[^"]*"|'[^']*'|\([^)]*\)))?\s*\)`)
	listRe     = regexp.MustCompile(`^ {0,3}([-*+]|\d{1,9}[.)])( |$)`)
	autoRe     = regexp.MustCompile(`<https://openflange\.org/>`)
	refDefRe   = regexp.MustCompile(`(?m)^ {0,3}\[([^\]]+)\]:\s*<?https://openflange\.org/>?(?:\s+(?:"[^"]*"|'[^']*'|\([^)]*\)))?\s*$`)
)

// HasAttribution reports whether a Markdown body contains a visible Markdown
// hyperlink whose target is exactly https://openflange.org/. Links inside HTML
// comments, fenced code blocks or code spans do not count; neither do images
// or links with empty text. Inline links, reference links and autolinks are
// recognised.
func HasAttribution(body string) bool {
	text := stripInvisible(body)
	if autoRe.MatchString(text) {
		return true
	}
	for _, loc := range linkTailRe.FindAllStringIndex(text, -1) {
		if visibleLinkText(text, loc[0]) {
			return true
		}
	}
	for _, def := range refDefRe.FindAllStringSubmatch(text, -1) {
		label := regexp.QuoteMeta(strings.TrimSpace(def[1]))
		// [text][label], [label][] or shortcut [label] (not the definition itself)
		full := regexp.MustCompile(`(?i)\[[^\]]*\S[^\]]*\]\[` + label + `\]`)
		short := regexp.MustCompile(`(?i)(^|[^!\]])\[` + label + `\](\[\])?([^:(\[]|$)`)
		if full.MatchString(text) || short.MatchString(text) {
			return true
		}
	}
	return false
}

// visibleLinkText checks the "[text" part that ends at closeIdx (the index of
// the closing bracket): balanced brackets, non-empty text, not an image.
func visibleLinkText(text string, closeIdx int) bool {
	depth := 0
	for i := closeIdx; i >= 0; i-- {
		switch text[i] {
		case ']':
			depth++
		case '[':
			depth--
			if depth == 0 {
				if i > 0 && text[i-1] == '!' {
					return false
				}
				return strings.TrimSpace(text[i+1:closeIdx]) != ""
			}
		}
	}
	return false
}

// stripInvisible removes HTML comments, fenced code blocks and code spans.
func stripInvisible(body string) string {
	body = commentRe.ReplaceAllString(body, "")
	var out []string
	fence := ""
	prevBlank, inIndented, inList := true, false, false
	for _, line := range strings.Split(body, "\n") {
		if fence != "" {
			t := strings.TrimSpace(line)
			if strings.HasPrefix(t, fence) && strings.Trim(t, fence[:1]) == "" {
				fence = ""
			}
			continue
		}
		if m := fenceRe.FindStringSubmatch(line); m != nil {
			fence = m[1]
			prevBlank, inIndented = false, false
			continue
		}
		// indented code block: 4+ columns of indentation, starting after a
		// blank line (it cannot interrupt a paragraph) and not continuing a
		// list item
		blank := strings.TrimSpace(line) == ""
		indented := strings.HasPrefix(line, "    ") || strings.HasPrefix(line, "\t")
		if indented && !blank && (inIndented || (prevBlank && !inList)) {
			inIndented = true
			continue
		}
		if !blank {
			inIndented = false
			if !indented {
				inList = listRe.MatchString(line)
			}
		}
		prevBlank = blank
		out = append(out, line)
	}
	return stripCodeSpans(strings.Join(out, "\n"))
}

func stripCodeSpans(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		if s[i] != '`' {
			b.WriteByte(s[i])
			i++
			continue
		}
		n := 0
		for i+n < len(s) && s[i+n] == '`' {
			n++
		}
		// find a closing run of exactly n backticks
		j := i + n
		closed := -1
		for j < len(s) {
			if s[j] != '`' {
				j++
				continue
			}
			k := 0
			for j+k < len(s) && s[j+k] == '`' {
				k++
			}
			if k == n {
				closed = j + k
				break
			}
			j += k
		}
		if closed < 0 {
			b.WriteString(s[i : i+n])
			i += n
			continue
		}
		b.WriteByte(' ')
		i = closed
	}
	return b.String()
}
