package cli

import (
	"bufio"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/s3utils"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// SetupCmd asks for what ospacefs needs to know of the bucket.
type SetupCmd struct {
	Stdin      bool `name:"stdin" help:"Ask nothing, and read the values as JSON from the standard input: endpoint, region, bucket, access_key_id, secret_access_key. What is left out stays as it is. They are saved only if the bucket can be used"`
	SaveAnyway bool `name:"save-anyway" help:"With --stdin: save the values without asking the bucket, for example without an internet connection"`
}

// exitInterrupted is what shells use for Ctrl-C.
const exitInterrupted = 130

func (c *SetupCmd) Run(ctx *Context) error {
	if c.Stdin {
		return c.fromStdin(ctx)
	}
	if c.SaveAnyway {
		return exitf(ExitUsage, "--save-anyway is only for --stdin")
	}
	if !isTerminal(ctx.Stdin) {
		return &ExitError{ExitUsage, &messages.Error{Message: messages.Message{
			Code: "no-terminal",
			Text: "ospacefs setup asks questions, so it needs a terminal.",
			Next: "Without one, set the variables SPACEFS_ENDPOINT, SPACEFS_BUCKET, SPACEFS_ACCESS_KEY_ID and SPACEFS_SECRET_ACCESS_KEY. They can also be in a file, one NAME=VALUE per line, whose path is in SPACEFS_ENV_FILE.",
		}}}
	}
	if err := config.LoadEnvFile(); err != nil { // for the notes at the end
		return err
	}
	cfg, path, err := loadConfigForEdit(ctx)
	if err != nil {
		return err
	}
	ask := &asker{in: ctx.Stdin, lines: bufio.NewReader(ctx.Stdin), out: ctx.Stderr}
	if err := ask.storage(&cfg.Storage); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, errStopped) {
			return exitf(exitInterrupted, "stopped, and nothing was saved")
		}
		return err
	}
	if err := config.Save(path, cfg); err != nil {
		return err
	}
	fmt.Fprintf(ctx.Stderr, "\nSaved in %s\n", path)
	for _, name := range setVariables() {
		fmt.Fprintf(ctx.Stderr, "Note: the variable %s is set, here or in the file that SPACEFS_ENV_FILE names. The other commands use it instead of what is saved.\n", name)
	}
	fmt.Fprintln(ctx.Stderr, "Checking the bucket ...")
	run, stop := interruptible()
	defer stop()
	if err := verify(run, cfg.Storage); err != nil {
		if run.Err() != nil {
			return exitf(exitInterrupted, "stopped before the end of the check. The values are saved. To check them: ospacefs config verify")
		}
		_, text := whatIsWrong(err)
		return fmt.Errorf("the values are saved, but the check has failed. %s\nTo correct them, run ospacefs setup again. Enter keeps a value.\nThe error: %w", text, err)
	}
	if ctx.JSON {
		return ctx.printJSON(map[string]string{"status": "ok", "path": path, "bucket": cfg.Storage.Bucket, "endpoint": cfg.Storage.Endpoint})
	}
	ctx.println("The bucket %q can be used.", cfg.Storage.Bucket)
	if goos == "linux" {
		ctx.println("\nMake a space:  ospacefs create NAME\nThen mount it: ospacefs mount NAME")
	} else {
		ctx.println("\nMount a space: ospacefs mount NAME")
	}
	return nil
}

// setVariables returns those that go before what is saved.
func setVariables() (names []string) {
	for _, name := range []string{"ENDPOINT", "BUCKET", "ACCESS_KEY_ID", "SECRET_ACCESS_KEY", "PREFIX", "REGION"} {
		if name = "SPACEFS_" + name; os.Getenv(name) != "" {
			names = append(names, name)
		}
	}
	return names
}

// fromStdin is for programs. The secret must not be an argument, which everybody on the
// computer can read.
func (c *SetupCmd) fromStdin(ctx *Context) error {
	refuse := func(code, text string) error {
		return &ExitError{ExitUsage, &messages.Error{Message: messages.Message{Code: code, Text: text, Next: "Nothing was saved."}}}
	}
	var in struct {
		Endpoint        string  `json:"endpoint"`
		Region          *string `json:"region"` // "" removes it
		Bucket          string  `json:"bucket"`
		AccessKeyID     string  `json:"access_key_id"`
		SecretAccessKey string  `json:"secret_access_key"`
	}
	dec := json.NewDecoder(io.LimitReader(ctx.Stdin, 64<<10))
	dec.DisallowUnknownFields()
	err := dec.Decode(&in)
	if err == nil {
		if _, err = dec.Token(); err == io.EOF {
			err = nil
		} else {
			err = errors.New("more than one value")
		}
	}
	if err != nil { // the error could have a part of the secret
		return refuse("bad-input", "The values are not the JSON that ospacefs setup --stdin reads.")
	}
	if err := config.LoadEnvFile(); err != nil { // for the warnings
		return err
	}
	cfg, path, err := loadConfigForEdit(ctx)
	if err != nil {
		return err
	}
	s := &cfg.Storage
	var bucket string // from the address
	if in.Endpoint = strings.TrimSpace(in.Endpoint); in.Endpoint != "" {
		if s.Endpoint, bucket, err = endpoint(in.Endpoint); err != nil {
			return refuse("bad-endpoint", err.Error())
		}
	}
	for _, v := range []struct {
		to               *string
		value, code, ask string
	}{
		{&s.Bucket, cmp.Or(strings.TrimSpace(in.Bucket), bucket), "bad-bucket", "The name of the bucket is missing."},
		{&s.AccessKeyID, strings.TrimSpace(in.AccessKeyID), "bad-access-key", "The access key ID is missing."},
		{&s.SecretAccessKey, strings.TrimSpace(in.SecretAccessKey), "bad-secret", "The secret access key is missing."},
	} {
		if v.value != "" {
			if *v.to, err = oneWord(v.value); err != nil {
				return refuse(v.code, err.Error())
			}
		}
		if *v.to == "" {
			return refuse(v.code, v.ask)
		}
	}
	if in.Region != nil {
		if s.Region, err = oneWord(strings.TrimSpace(*in.Region)); err != nil {
			return refuse("bad-region", err.Error())
		}
	}
	if s.Endpoint == "" {
		return refuse("bad-endpoint", "The endpoint is missing.")
	}
	if s3utils.CheckValidBucketName(s.Bucket) != nil {
		return refuse("bad-bucket", "A bucket cannot have this name.")
	}
	status := "unchecked"
	if !c.SaveAnyway { // before saving: the values from before may be the ones that work
		run, stop := interruptible()
		defer stop()
		if err := verify(run, *s); run.Err() != nil {
			return &ExitError{exitInterrupted, &messages.Error{Message: messages.Message{Code: "stopped", Text: "The check was stopped.", Next: "Nothing was saved."}}}
		} else if err != nil {
			code, text := whatIsWrong(err)
			return &messages.Error{Message: messages.Message{Code: code, Text: text, Next: "Nothing was saved.", Detail: err.Error()}}
		}
		status = "ok"
	}
	if err := config.Save(path, cfg); err != nil {
		return err
	}
	if ctx.JSON {
		var warnings []messages.Message
		for _, name := range setVariables() {
			warnings = append(warnings, messages.Message{Code: "variable-set", Text: "The variable " + name + " is set. ospacefs uses it instead of what is saved.", Next: "Remove it to use the saved value."})
		}
		return ctx.printJSON(struct {
			Status   string             `json:"status"`
			Path     string             `json:"path"`
			Bucket   string             `json:"bucket"`
			Endpoint string             `json:"endpoint"`
			Warnings []messages.Message `json:"warnings,omitempty"`
		}{status, path, s.Bucket, s.Endpoint, warnings})
	}
	if c.SaveAnyway {
		ctx.println("Saved in %s", path)
		return nil
	}
	ctx.println("The bucket %q can be used.", s.Bucket)
	return nil
}

// whatIsWrong also returns a code for programs. check-key is for services that do not say
// which of the two is wrong.
func whatIsWrong(err error) (code, text string) {
	var refused minio.ErrorResponse
	if errors.As(err, &refused) {
		switch refused.Code {
		case "InvalidAccessKeyId":
			return "check-key-id", "The access key is refused: the bucket does not know this ID."
		case "SignatureDoesNotMatch":
			return "check-secret", "The access key is refused: the secret does not belong to this ID."
		case "AccessDenied", "Unauthorized":
			return "check-key", "The access key is refused: it or the secret is wrong, or it is not allowed to use this bucket."
		}
	} else if strings.HasSuffix(err.Error(), "does not exist") { // see store.S3.Probe
		return "check-bucket", "There is no such bucket."
	}
	return "check-connection", "The bucket cannot be reached."
}

// asker asks on a terminal.
type asker struct {
	in    *os.File
	lines *bufio.Reader
	out   io.Writer
}

var errStopped = errors.New("stopped by a signal")

func (a *asker) storage(s *config.Storage) error {
	fmt.Fprintln(a.out, "ospacefs keeps your files in a bucket of Cloudflare R2, or of another service that works like\nAmazon S3. The access key must be allowed to read and write objects there.")
	if s.Endpoint != "" {
		fmt.Fprintln(a.out, "Enter keeps the value in brackets.")
	}
	fmt.Fprintln(a.out)
	var bucket string // from the address
	var err error
	s.Endpoint, err = a.ask("Endpoint, like https://ACCOUNT.r2.cloudflarestorage.com", s.Endpoint, func(text string) (v string, err error) {
		v, bucket, err = endpoint(text)
		return v, err
	})
	if err != nil {
		return err
	}
	if bucket != "" {
		fmt.Fprintf(a.out, "  This address has a bucket in it, %s. The endpoint is only %s\n", bucket, s.Endpoint)
	}
	if s.Bucket, err = a.ask("Bucket", cmp.Or(bucket, s.Bucket), oneWord); err != nil {
		return err
	}
	if s.AccessKeyID, err = a.ask("Access key ID", s.AccessKeyID, oneWord); err != nil {
		return err
	}
	s.SecretAccessKey, err = a.askSecret("Secret access key", s.SecretAccessKey)
	return err
}

// ask repeats the question until check has no objection. Enter alone takes was.
func (a *asker) ask(what, was string, check func(string) (string, error)) (string, error) {
	for {
		if was != "" {
			fmt.Fprintf(a.out, "%s [%s]: ", what, was)
		} else {
			fmt.Fprintf(a.out, "%s: ", what)
		}
		line, err := a.lines.ReadString('\n')
		if err != nil {
			fmt.Fprintln(a.out)
			return "", err
		}
		text := cmp.Or(strings.TrimSpace(line), was)
		if text == "" {
			continue
		}
		if text, err = check(text); err == nil {
			return text, nil
		}
		fmt.Fprintf(a.out, "  %v\n", err)
	}
}

// askSecret is ask for what must not be seen, neither while it is typed nor later.
func (a *asker) askSecret(what, was string) (string, error) {
	if was != "" {
		what += " [the saved one]"
	}
	for {
		line, err := a.readHidden(what + ", not shown while you type: ")
		if err != nil {
			return "", err
		}
		text := cmp.Or(strings.TrimSpace(line), was)
		if text == "" {
			continue
		}
		if _, err := oneWord(text); err != nil {
			fmt.Fprintf(a.out, "  %v\n", err)
			continue
		}
		return text, nil
	}
}

// readHidden reads a line while the terminal does not show what is typed. It shows it again
// afterwards, also if a signal comes.
func (a *asker) readHidden(prompt string) (string, error) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGQUIT)
	defer signal.Stop(signals)
	signal.Ignore(syscall.SIGTSTP) // the shell would show it
	defer signal.Reset(syscall.SIGTSTP)
	show, err := hideInput(a.in)
	if err != nil {
		return "", fmt.Errorf("the terminal cannot hide what you type, so ospacefs does not ask for the secret: %w", err)
	}
	defer func() {
		show()
		fmt.Fprintln(a.out)
	}()
	fmt.Fprint(a.out, prompt)
	type answer struct {
		line string
		err  error
	}
	got := make(chan answer, 1)
	go func() {
		line, err := a.lines.ReadString('\n')
		got <- answer{line, err}
	}()
	select {
	case x := <-got:
		return x.line, x.err
	case <-signals: // the program ends, and with it the reading
		return "", errStopped
	}
}

// oneWord refuses what can only be a mistake. It does not repeat the text: it can be the secret.
func oneWord(text string) (string, error) {
	if strings.ContainsFunc(text, func(r rune) bool { return r <= ' ' || r > '~' }) {
		return "", errors.New("There is a blank or a special character in it. Please enter it again.")
	}
	return text, nil
}

// endpoint takes an address as the pages of the services show it. Some have the bucket at the
// end, which would be ignored later.
func endpoint(text string) (address, bucket string, err error) {
	if !strings.Contains(text, "://") {
		text = "https://" + text
	}
	u, err := url.Parse(text)
	if err != nil || u.Scheme != "https" && u.Scheme != "http" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", "", errors.New("This is not the address of a server. It looks like https://NAME")
	}
	bucket = strings.Trim(u.Path, "/")
	if strings.Contains(bucket, "/") {
		return "", "", errors.New("This address has a folder in it. Please enter only the part before it, like https://NAME")
	}
	return u.Scheme + "://" + u.Host, bucket, nil
}
