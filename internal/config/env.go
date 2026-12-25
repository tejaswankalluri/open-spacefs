package config

import (
	"fmt"
	"io"
	"os"
	"strings"
)

const (
	// envPrefix is what the names of all variables with settings begin with.
	envPrefix = "SPACEFS_"
	// envFile is the variable with the path of a file that has more of them.
	envFile = "SPACEFS_ENV_FILE"
)

// LoadEnvFile sets the variables of the file that SPACEFS_ENV_FILE names, lines with
// SPACEFS_NAME=VALUE, for this process and those that it starts. What is set already stays.
//
// No file is read that nobody has named: a .env in the current folder can come with a
// foreign project, and would send the files of a drive to somebody else's bucket. For the
// same reason other names are skipped: LD_PRELOAD would run code in the daemon.
func LoadEnvFile() error {
	path := os.Getenv(envFile)
	if path == "" {
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("%s: %w", envFile, err)
	}
	for i, line := range strings.Split(string(data), "\n") {
		if line = setting(line); line == "" {
			continue
		}
		k, v, ok := cut(line)
		if !ok {
			return fmt.Errorf("%s: %s:%d malformed line", envFile, path, i+1)
		}
		if _, exists := os.LookupEnv(k); !exists {
			if err := os.Setenv(k, v); err != nil {
				return fmt.Errorf("%s: set %s: %w", envFile, k, err)
			}
		}
	}
	// It is done. The daemon gets the variables, and does not read the file again, which can
	// have changed or be a pipe.
	return os.Setenv(envFile, "")
}

// StrayEnvFile reports whether the current folder has a .env with settings that are not
// used. Versions before 0.1.0 read it.
func StrayEnvFile() bool {
	if _, named := os.LookupEnv(envFile); named {
		return false // it can be this one
	}
	if info, err := os.Stat(".env"); err != nil || !info.Mode().IsRegular() {
		return false
	}
	f, err := os.Open(".env")
	if err != nil {
		return false
	}
	defer f.Close()
	data, _ := io.ReadAll(io.LimitReader(f, 1<<20))
	for _, line := range strings.Split(string(data), "\n") {
		if setting(line) != "" {
			return true
		}
	}
	return false
}

// setting returns the line without export if it is about a variable of ospacefs, else "".
func setting(line string) string {
	line = strings.TrimSpace(line)
	if rest, ok := strings.CutPrefix(line, "export "); ok {
		line = strings.TrimSpace(rest)
	}
	if !strings.HasPrefix(line, envPrefix) {
		return ""
	}
	return line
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
