// Command audit checks the module's dependency direction, required test
// events and native cross-package statement coverage.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

const module = "github.com/initiallyqq/data-api-framework"

type listed struct {
	Dir, ImportPath            string
	GoFiles, CgoFiles, Imports []string
}

func local(name string) string {
	if name == module {
		return "."
	}
	return strings.TrimPrefix(name, module+"/")
}

func inventory(r io.Reader, rules map[string][]string) (map[string]bool, error) {
	found := map[string]bool{}
	dec := json.NewDecoder(r)
	for {
		var p listed
		err := dec.Decode(&p)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		files := slices.Concat(p.GoFiles, p.CgoFiles)
		if len(files) == 0 {
			continue
		}
		name := local(p.ImportPath)
		allow, ok := rules[name]
		if !ok {
			return nil, fmt.Errorf("unclassified package %s", name)
		}
		for _, dep := range p.Imports {
			if (dep == module || strings.HasPrefix(dep, module+"/")) && !slices.Contains(allow, local(dep)) {
				return nil, fmt.Errorf("%s cannot import %s", name, dep)
			}
		}
		found[name] = false
		for _, file := range files {
			f, err := parser.ParseFile(token.NewFileSet(), filepath.Join(p.Dir, file), nil, 0)
			if err != nil {
				return nil, err
			}
			ast.Inspect(f, func(n ast.Node) bool {
				if b, ok := n.(*ast.BlockStmt); ok && len(b.List) > 0 {
					found[name] = true
				}
				return true
			})
		}
	}
	if len(found) != len(rules) || len(found) == 0 {
		return nil, errors.New("package inventory does not match policy")
	}
	return found, nil
}

var counter = regexp.MustCompile(`^([^: ]+\.go):([0-9]+\.[0-9]+,[0-9]+\.[0-9]+) ([0-9]+) ([0-9]+)$`)

type total struct{ hit, n int }

func (t total) print(out io.Writer, name string) {
	if t.n == 0 {
		fmt.Fprintln(out, name, "N/A")
		return
	}
	fmt.Fprintf(out, "%s %d/%d %.2f%%\n", name, t.hit, t.n, 100*float64(t.hit)/float64(t.n))
}

func coverage(r io.Reader, expected map[string]bool, out io.Writer) error {
	sc := bufio.NewScanner(r)
	if !sc.Scan() || sc.Text() != "mode: atomic" {
		return errors.New("expected native atomic coverage")
	}
	blocks := map[string]total{}
	totals := map[string]total{}
	for sc.Scan() {
		m := counter.FindStringSubmatch(sc.Text())
		if m == nil {
			return errors.New("invalid coverage record")
		}
		pkg := local(path.Dir(m[1]))
		if _, ok := expected[pkg]; !ok {
			return fmt.Errorf("unclassified coverage package %s", pkg)
		}
		n, err := strconv.Atoi(m[3])
		if err != nil {
			return err
		}
		hits, err := strconv.ParseUint(m[4], 10, 64)
		if err != nil {
			return err
		}
		key := m[1] + ":" + m[2]
		old, seen := blocks[key]
		if seen && old.n != n {
			return errors.New("conflicting block sizes")
		}
		now := total{n: n}
		if hits > 0 || old.hit > 0 {
			now.hit = n
		}
		blocks[key] = now
		t := totals[pkg]
		totals[pkg] = total{t.hit + now.hit - old.hit, t.n + now.n - old.n}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	var names []string
	for name := range expected {
		names = append(names, name)
	}
	slices.Sort(names)
	var sum total
	for _, name := range names {
		t := totals[name]
		if expected[name] && t.n == 0 {
			return fmt.Errorf("missing native counters for %s", name)
		}
		t.print(out, name)
		sum.hit += t.hit
		sum.n += t.n
	}
	if sum.n == 0 {
		return errors.New("no measured statements")
	}
	sum.print(out, "total")
	return nil
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("expected packages, scenarios or coverage")
	}
	switch args[0] {
	case "scenarios":
		list, err := os.Open(".config/checks/scenarios.txt")
		if err != nil {
			return err
		}
		defer list.Close()
		return scenarios(list, os.Stdin, os.Stdout, os.Stderr)
	case "packages", "coverage":
		raw, err := os.ReadFile(".config/checks/packages.json")
		if err != nil {
			return err
		}
		var rules map[string][]string
		if err := json.Unmarshal(raw, &rules); err != nil {
			return err
		}
		expected, err := inventory(os.Stdin, rules)
		if err != nil || args[0] == "packages" {
			return err
		}
		if len(args) != 2 {
			return errors.New("expected coverage profile")
		}
		profile, err := os.Open(args[1])
		if err != nil {
			return err
		}
		defer profile.Close()
		return coverage(profile, expected, os.Stdout)
	default:
		return errors.New("unknown audit mode")
	}
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
