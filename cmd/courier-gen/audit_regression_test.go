package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGeneratedReservedImportParamNamesCompile(t *testing.T) {
	src, err := os.ReadFile("../../examples/gen/shapes/shapes.go")
	require.NoError(t, err)

	for _, name := range []string{"courier", "fmt"} {
		t.Run(name, func(t *testing.T) {
			input := regexp.MustCompile(`\b(data|fail)\b`).ReplaceAll(src, []byte(name))
			output, err := generate(input, "github.com/nextpkg/courier")
			require.NoError(t, err)

			dir, err := os.MkdirTemp("../../examples", "courier-gen-audit-")
			require.NoError(t, err)
			t.Cleanup(func() { _ = os.RemoveAll(dir) })

			require.NoError(t, os.WriteFile(filepath.Join(dir, "shapes.go"), input, 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "shapes_courier.go"), output, 0o600))

			cmd := exec.Command("go", "test", ".")
			cmd.Dir = dir
			out, err := cmd.CombinedOutput()
			require.NoError(t, err, "generated package failed to compile:\n%s", out)
		})
	}
}

func TestGenerateDropsUnusedImportMatchingLocalVarName(t *testing.T) {
	src, err := os.ReadFile("../../examples/gen/shapes/shapes.go")
	require.NoError(t, err)

	// Inject an import whose alias ("server", "args", "result") matches local variable names
	// in generated *_courier.go but is not referenced in service signatures.
	injected := bytes.Replace(src, []byte(`"context"`), []byte("\"context\"\n\tserver \"example.com/unused/server\"\n\targs \"example.com/unused/args\""), 1)
	output, err := generate(injected, "github.com/nextpkg/courier")
	require.NoError(t, err)
	code := string(output)

	require.NotContains(t, code, `"example.com/unused/server"`)
	require.NotContains(t, code, `"example.com/unused/args"`)
}
