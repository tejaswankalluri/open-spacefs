package ui

import (
	"net/url"
	"regexp"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/desktop/internal/program"
)

// Services that the page has a form for.
const (
	r2 = "r2"
	s3 = "s3" // Amazon, or another one that works like it
)

const r2Domain = ".r2.cloudflarestorage.com"

// Settings are the saved ones. The secret never gets here, only whether there is one.
type Settings struct {
	Service     string `json:"service"`
	Account     string `json:"account"` // of R2: the ID, or the address if it is an unusual one
	Endpoint    string `json:"endpoint"`
	Region      string `json:"region"`
	Bucket      string `json:"bucket"`
	AccessKeyID string `json:"accessKeyID"`
	HasSecret   bool   `json:"hasSecret"`
}

// service finds out which form fits.
func (s *Settings) service() {
	s.Service = s3
	if s.Endpoint == "" {
		s.Service = r2
	}
	u, err := url.Parse(s.Endpoint)
	if err != nil {
		return
	}
	if name, ok := strings.CutSuffix(u.Host, r2Domain); ok {
		s.Service, s.Account = r2, s.Endpoint
		if accountID.MatchString(name) {
			s.Account = name
		}
		s.Endpoint, s.Region = "", ""
	}
}

// Input is what the user has entered. An empty secret means the saved one.
type Input struct {
	Service   string `json:"service"`
	Account   string `json:"account"`
	Endpoint  string `json:"endpoint"`
	Region    string `json:"region"`
	Bucket    string `json:"bucket"`
	AccessKey string `json:"accessKeyID"`
	Secret    string `json:"secret"`
	// SaveAnyway saves without a check, for somebody without a connection.
	SaveAnyway bool `json:"saveAnyway"`
}

// values are the input of ospacefs setup --stdin.
type values struct {
	Endpoint        string `json:"endpoint"`
	Region          string `json:"region"`
	Bucket          string `json:"bucket"`
	AccessKeyID     string `json:"access_key_id"`
	SecretAccessKey string `json:"secret_access_key"`
}

var (
	accountID = regexp.MustCompile(`^[0-9a-fA-F]{32}$`)
	regionID  = regexp.MustCompile(`^[a-z0-9-]+$`)
)

// values makes the address out of what the services call differently. All else is checked by
// ospacefs. What is empty there would silently keep the saved value, so it is refused here.
func (in Input) values() (values, error) {
	no := func(code, text string) (values, error) {
		return values{}, &program.Message{Code: code, Text: text}
	}
	v := values{Bucket: strings.TrimSpace(in.Bucket), AccessKeyID: strings.TrimSpace(in.AccessKey), SecretAccessKey: strings.TrimSpace(in.Secret)}
	account, region := strings.TrimSpace(in.Account), strings.TrimSpace(in.Region)
	switch in.Service {
	case r2:
		v.Region = "auto"
		switch {
		case accountID.MatchString(account):
			v.Endpoint = "https://" + strings.ToLower(account) + r2Domain
		case strings.Contains(account, "."): // the whole address
			v.Endpoint = account
		case account == "":
			return no("bad-endpoint", "The account ID is missing.")
		default:
			return no("bad-endpoint", "An account ID has 32 characters, 0 to 9 and a to f. You can also paste the whole address.")
		}
	case s3:
		if region != "" && !regionID.MatchString(region) {
			return no("bad-region", "A region looks like eu-central-1.")
		}
		v.Endpoint = strings.TrimSpace(in.Endpoint)
		if v.Endpoint == "" {
			if region == "" {
				return no("bad-region", "The region is missing. It looks like eu-central-1.")
			}
			v.Endpoint = "https://s3." + region + ".amazonaws.com"
		}
		v.Region = region // if it is empty, the one from before is removed
	default:
		return no("bad-service", "Choose a service.")
	}
	if v.Bucket == "" && !strings.Contains(strings.TrimPrefix(v.Endpoint, "https://"), "/") {
		return no("bad-bucket", "The name of the bucket is missing.")
	}
	if v.AccessKeyID == "" {
		return no("bad-access-key", "The access key ID is missing.")
	}
	return v, nil
}
