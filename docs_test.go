package rociadb_test

import (
	"bufio"
	"bytes"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// markdownFiles are the Markdown files whose code blocks are checked. The
// list is explicit on purpose: only these files are published, and a local
// folder git does not track is never read.
var markdownFiles = []string{
	"README.md",
	"AGENTS.md",
	"CHANGELOG.md",
	"docs/authentication.md",
	"docs/documents.md",
	"docs/graph.md",
	"docs/files.md",
	"docs/pagination.md",
	"docs/errors-and-retries.md",
	"docs/tenancy.md",
	"docs/transport.md",
}

// isGo reports whether a fence language is Go: lowercased and split on commas,
// its first word is "go" or "golang" (so "Go", "go,no_run" and "golang" count).
func isGo(lang string) bool {
	first, _, _ := strings.Cut(strings.ToLower(lang), ",")
	return first == "go" || first == "golang"
}

// exampleTag marks the Go block that follows it as the body of the named
// Example function in example_test.go.
var exampleTag = regexp.MustCompile(`^<!--\s*example:\s*(Example\w*)\s*-->$`)

// fence is one fenced code block of a Markdown file.
type fence struct {
	line int    // 1-based line of the opening fence
	lang string // first word of the info string, "" when it has none
	tag  string // Example name from the tag above it, "" when untagged
	body string
}

// TestMarkdownExamples keeps the Markdown code in step with compiled code:
// every Go block in the README and the guides must carry an example tag and
// be, up to gofmt, the body of that Example function in example_test.go,
// which the compiler checks against the public API. Every other block must
// name its language, so that no block is Go by accident.
func TestMarkdownExamples(t *testing.T) {
	examples := exampleBodies(t, "example_test.go")
	checkedGuides(t)
	for _, path := range markdownFiles {
		t.Run(path, func(t *testing.T) {
			fences := markdownFences(t, path)
			if path == "README.md" {
				goBlocks := 0
				for _, f := range fences {
					if isGo(f.lang) {
						goBlocks++
					}
				}
				if goBlocks == 0 {
					t.Errorf("%s has no checked Go block", path)
				}
			}
			for _, f := range fences {
				switch {
				case f.lang == "":
					t.Errorf("%s:%d: code block has no language", path, f.line)
				case isGo(f.lang) && f.tag == "":
					t.Errorf("%s:%d: Go block has no <!-- example: ExampleName --> tag above it", path, f.line)
				case isGo(f.lang):
					want, ok := examples[f.tag]
					if !ok {
						t.Errorf("%s:%d: %s does not exist in example_test.go", path, f.line, f.tag)
						continue
					}
					got, err := normalise(f.body)
					if err != nil {
						t.Errorf("%s:%d: Go block does not parse: %v", path, f.line, err)
						continue
					}
					if got != want {
						t.Errorf("%s:%d: Go block differs from the body of %s\n--- markdown\n%s\n--- example_test.go\n%s",
							path, f.line, f.tag, got, want)
					}
				case f.tag != "":
					t.Errorf("%s:%d: example tag %s above a %q block, not a Go one", path, f.line, f.tag, f.lang)
				}
			}
		})
	}
}

// checkedGuides fails for any Markdown file under docs/ that markdownFiles does
// not list, so a new guide cannot ship with unchecked code blocks.
func checkedGuides(t *testing.T) {
	t.Helper()
	listed := map[string]bool{}
	for _, path := range markdownFiles {
		listed[path] = true
	}
	guides, err := filepath.Glob("docs/*.md")
	if err != nil {
		t.Fatalf("glob docs/*.md: %v", err)
	}
	for _, guide := range guides {
		if !listed[filepath.ToSlash(guide)] {
			t.Errorf("%s is not in markdownFiles, so its code blocks are not checked", guide)
		}
	}
}

// markdownFences returns every fenced code block of the file at path. A
// dangling example tag, one not directly followed by a code block, fails the
// test, and so does a block left unclosed.
func markdownFences(t *testing.T, path string) []fence {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var (
		fences  []fence
		current *fence
		body    strings.Builder
		tag     string
		tagLine int
	)
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for n := 1; scanner.Scan(); n++ {
		line := scanner.Text()
		trimmed := strings.TrimSpace(line)
		if current != nil {
			if trimmed == "```" {
				current.body = body.String()
				fences = append(fences, *current)
				current = nil
				body.Reset()
				continue
			}
			body.WriteString(line)
			body.WriteByte('\n')
			continue
		}
		if m := exampleTag.FindStringSubmatch(trimmed); m != nil {
			if tag != "" {
				t.Errorf("%s:%d: example tag %s is not followed by a code block", path, tagLine, tag)
			}
			tag, tagLine = m[1], n
			continue
		}
		if strings.HasPrefix(trimmed, "~~~") {
			t.Errorf("%s:%d: use ``` fences, ~~~ fences are not checked", path, n)
			continue
		}
		if info, ok := strings.CutPrefix(trimmed, "```"); ok {
			lang := ""
			if fields := strings.Fields(info); len(fields) > 0 {
				lang = fields[0]
			}
			current = &fence{line: n, lang: lang, tag: tag}
			tag = ""
			continue
		}
		if tag != "" && trimmed != "" {
			t.Errorf("%s:%d: example tag %s is not followed by a code block", path, tagLine, tag)
			tag = ""
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if current != nil {
		t.Errorf("%s:%d: code block is never closed", path, current.line)
	}
	if tag != "" {
		t.Errorf("%s:%d: example tag %s is not followed by a code block", path, tagLine, tag)
	}
	return fences
}

// exampleBodies returns the gofmt-normalised body of every Example function
// declared in the Go file at path, keyed by function name.
func exampleBodies(t *testing.T, path string) map[string]string {
	t.Helper()
	src, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, src, parser.ParseComments)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	bodies := map[string]string{}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || fn.Body == nil || !strings.HasPrefix(fn.Name.Name, "Example") {
			continue
		}
		start := fset.Position(fn.Body.Lbrace).Offset + 1
		end := fset.Position(fn.Body.Rbrace).Offset
		body, err := normalise(string(src[start:end]))
		if err != nil {
			t.Fatalf("%s: body of %s: %v", path, fn.Name.Name, err)
		}
		bodies[fn.Name.Name] = body
	}
	return bodies
}

// normalise returns body, a sequence of Go statements, as gofmt lays it out
// inside a function, so that indentation and surrounding blank lines do not
// count as differences.
func normalise(body string) (string, error) {
	src := "package p\n\nfunc f() {\n" + strings.TrimSpace(body) + "\n}\n"
	out, err := format.Source([]byte(src))
	if err != nil {
		return "", fmt.Errorf("gofmt: %w", err)
	}
	return string(out), nil
}
