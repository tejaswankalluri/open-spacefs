package config

import (
	"fmt"
	"os"
	"strings"
)

// LoadDotEnv applies KEY=VALUE pairs from path to the process environment.
// Existing environment variables are never overridden. A missing file is not
// an error. Returns the number of variables applied.
func LoadDotEnv(path string) (int, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("dotenv: read %s: %w", path, err)
	}
	applied := 0
	for i, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := cut(line)
		if !ok {
			return applied, fmt.Errorf("dotenv: %s:%d malformed line", path, i+1)
		}
		if _, exists := os.LookupEnv(k); !exists {
			if err := os.Setenv(k, v); err != nil {
				return applied, fmt.Errorf("dotenv: set %s: %w", k, err)
			}
			applied++
		}
	}
	return applied, nil
}

func cut(line string) (key, val string, ok bool) {
	eq := strings.IndexByte(line, '=')
	if eq <= 0 {
		return "", "", false
	}
	key = strings.TrimSpace(line[:eq])
	if key == "" || !validKey(key) {
		return "", "", false
	}
	val = strings.TrimSpace(line[eq+1:])
	if len(val) >= 2 && (val[0] == '"' && val[len(val)-1] == '"' ||
		val[0] == '\'' && val[len(val)-1] == '\'') {
		val = val[1 : len(val)-1]
	}
	return key, val, true
}

func validKey(k string) bool {
	for i := 0; i < len(k); i++ {
		c := k[i]
		if c == '_' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' ||
			i > 0 && c >= '0' && c <= '9' {
			continue
		}
		return false
	}
	return true
}
