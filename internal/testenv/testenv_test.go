package testenv

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
)

const childEnv = "TESTENV_CHILD"

func TestMain(m *testing.M) {
	if os.Getenv(childEnv) == "" {
		os.Exit(m.Run())
	}
	os.Exit(Run(m))
}

// In a folder with a .env, with variables and with a configuration, nothing of them is seen.
func TestNothingIsSeen(t *testing.T) {
	if os.Getenv(childEnv) != "" {
		if n, err := config.LoadDotEnv(".env"); n != 0 || err != nil {
			t.Errorf("%d variables, %v", n, err)
		}
		cfg, err := config.LoadEffective("")
		if err != nil || cfg.Storage != (config.Storage{}) {
			t.Errorf("%+v, %v", cfg, err)
		}
		if strings.HasPrefix(cfg.Cache.Dir, os.Getenv("REAL_HOME")) {
			t.Errorf("the cache is %s", cfg.Cache.Dir)
		}
		return
	}
	home := t.TempDir()
	const setting = "SPACEFS_BUCKET=real\n"
	if err := os.WriteFile(home+"/.env", []byte(setting), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := config.Save(home+"/open-spacefs/config.yaml", &config.Config{
		Storage: config.Storage{Bucket: "real"}, Cache: config.Defaults().Cache,
	}); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=^TestNothingIsSeen$")
	cmd.Dir = home
	cmd.Env = append(os.Environ(), childEnv+"=1", "HOME="+home, "REAL_HOME="+home, "XDG_CONFIG_HOME="+home, "XDG_CACHE_HOME="+home, "SPACEFS_ENDPOINT=https://real.example")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Errorf("%v\n%s", err, out)
	}
}
