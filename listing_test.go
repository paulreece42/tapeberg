package main

import (
	"reflect"
	"testing"
)

func mkObjs(keys ...string) []Object {
	out := make([]Object, len(keys))
	for i, k := range keys {
		out[i] = Object{Key: k}
	}
	return out
}

var tree = mkObjs(
	"a.txt", "aa1.txt", "dir1/x", "dir1/y", "dir1/sub/deep", "dir2/z", "dir2/", "zed.txt")

func entryKinds(page []listEntry) []string {
	var out []string
	for _, e := range page {
		if e.common != "" {
			out = append(out, "g:"+e.common)
		} else {
			out = append(out, "o:"+e.obj.Key)
		}
	}
	return out
}

func TestPaginateFlatNoDelimiter(t *testing.T) {
	page, trunc := paginateAndRollup(tree, "", "", "", 100)
	if trunc {
		t.Fatal("a page bigger than the tree is not truncated")
	}
	want := []string{"o:a.txt", "o:aa1.txt", "o:dir1/x", "o:dir1/y", "o:dir1/sub/deep", "o:dir2/z", "o:dir2/", "o:zed.txt"}
	if got := entryKinds(page); !reflect.DeepEqual(got, want) {
		t.Fatalf("flat page = %v, want %v", got, want)
	}
}

func TestPaginateRollsUpDirectories(t *testing.T) {
	page, trunc := paginateAndRollup(tree, "", "", "/", 100)
	if trunc {
		t.Fatal("rollup page must not be truncated")
	}
	want := []string{"o:a.txt", "o:aa1.txt", "g:dir1/", "g:dir2/", "o:zed.txt"}
	if got := entryKinds(page); !reflect.DeepEqual(got, want) {
		t.Fatalf("rollup page = %v, want %v", got, want)
	}
}

func TestPaginateDelimiterSubPages(t *testing.T) {
	// prefix dir1/ + delimiter: x and y are objects, sub/ is a group.
	sub := mkObjs("dir1/sub/deep", "dir1/x", "dir1/y")
	page, trunc := paginateAndRollup(sub, "dir1/", "", "/", 100)
	if trunc {
		t.Fatal("subtree rollup must not be truncated")
	}
	want := []string{"g:dir1/sub/", "o:dir1/x", "o:dir1/y"}
	if got := entryKinds(page); !reflect.DeepEqual(got, want) {
		t.Fatalf("subtree rollup = %v, want %v", got, want)
	}
}

func TestPaginateWalksAllPages(t *testing.T) {
	// Walk the whole tree 2 entries at a time; every key/group must be
	// seen exactly once and the walk must terminate.
	marker := ""
	seen := 0
	for i := 0; i < 100; i++ {
		// Re-start from the full ordered tree each page: listAllOrdered
		// has no marker pushdown, paginating filters purely in Go.
		page, trunc := paginateAndRollup(tree, "", marker, "/", 2)
		if len(page) == 0 && !trunc {
			break
		}
		seen += len(page)
		if !trunc {
			break
		}
		marker = entryMarker(page[len(page)-1])
	}
	if seen != 5 { // 3 objects + 2 groups (delimiter view of the tree)
		t.Fatalf("walked %d entries across pages, want 5", seen)
	}
}

func TestPaginateGroupBoundaryTruncates(t *testing.T) {
	page, trunc := paginateAndRollup(tree, "", "", "/", 3)
	if !trunc {
		t.Fatal("page limited at a group boundary must still report more")
	}
	want := []string{"o:a.txt", "o:aa1.txt", "g:dir1/"}
	if got := entryKinds(page); !reflect.DeepEqual(got, want) {
		t.Fatalf("boundary page = %v, want %v", got, want)
	}
	// Resuming on the emitted group's marker must skip its leftovers.
	page2, trunc2 := paginateAndRollup(tree, "", entryMarker(page[len(page)-1]), "/", 100)
	if trunc2 {
		t.Fatal("resume page must not be truncated")
	}
	want2 := []string{"g:dir2/", "o:zed.txt"}
	if got := entryKinds(page2); !reflect.DeepEqual(got, want2) {
		t.Fatalf("resume page = %v, want %v", got, want2)
	}
}

func TestPaginateStartAfterIsStrictlyAfter(t *testing.T) {
	page, trunc := paginateAndRollup(tree, "", "k:aa1.txt", "", 100)
	if trunc {
		t.Fatal("start-after walk to the end must not be truncated")
	}
	want := []string{"o:dir1/x", "o:dir1/y", "o:dir1/sub/deep", "o:dir2/z", "o:dir2/", "o:zed.txt"}
	if got := entryKinds(page); !reflect.DeepEqual(got, want) {
		t.Fatalf("start-after page = %v, want %v", got, want)
	}
}

func TestEscapeLikeKeepsMetacharactersLiteral(t *testing.T) {
	cases := map[string]string{
		"100%_files":               `100\%\_files`,
		"plain":                    "plain",
		"a\\b":                     `a\\b`,
		"dir/sub":                  "dir/sub",
		"Space Documentary (2019)": `Space Documentary (2019)`,
	}
	for in, want := range cases {
		if got := escapeLike(in); got != want {
			t.Errorf("escapeLike(%q) = %q, want %q", in, got, want)
		}
	}
}
