package main

import "testing"

func TestRequiredBy(t *testing.T) {
	const root = "github.com/lynxland/messaging-go"
	for _, tc := range []struct {
		name   string
		body   string
		module string
		want   bool
	}{
		{"single-line require", "module x\n\ngo 1.25\n\nrequire " + root + " v0.0.0-2026\n", root, true},
		{"block require", "module x\n\nrequire (\n\t" + root + " v0.1.0\n)\n", root, true},
		// 根模块路径是子模块路径的前缀：只引用 kafkacommon 不算引用了根模块。
		{"only the longer path", "require " + root + "/contrib/kafkacommon v0.0.0-1\n", root, false},
		{"subdirectory module", "require (\n\t" + root + "/contrib/kafkacommon v0.1.0 // indirect\n)\n",
			root + "/contrib/kafkacommon", true},
		{"mentioned in a comment only", "// " + root + " v0.1.0 is required\nrequire x v1\n", root, false},
		{"replace only", "require x v1\n\nreplace " + root + " => ../\n", root, false},
		{"no reference", "module x\n\nrequire github.com/other/y v1\n", root, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := requiredBy([]byte(tc.body), tc.module); got != tc.want {
				t.Fatalf("requiredBy = %v, want %v", got, tc.want)
			}
		})
	}
}
