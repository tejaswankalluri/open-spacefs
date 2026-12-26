package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"time"

	"github.com/godbus/dbus/v5"
)

// WebKit shows the page in a sandbox made by bwrap. Ubuntu lets only programs with an
// AppArmor profile do that. Without the sandbox WebKit ends the app at once, without a word.
var (
	bwrap  = "/usr/bin/bwrap"
	zenity = "/usr/bin/zenity"
)

var noNamespace = regexp.MustCompile(`(?i)uid map|namespace|not permitted|permission denied`)

// sandboxWorks tries what WebKit will do. If it cannot tell, it says yes.
func sandboxWorks() bool {
	if os.Getenv("WEBKIT_DISABLE_SANDBOX_THIS_IS_DANGEROUS") == "1" { // WebKit does not try it then
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, bwrap, "--ro-bind", "/", "/", "--unshare-user", "--", "/bin/true").CombinedOutput()
	var failed *exec.ExitError
	switch {
	case err == nil || ctx.Err() != nil:
		return true
	case errors.As(err, &failed):
		return !noNamespace.Match(out)
	default: // there is no bwrap
		return false
	}
}

const (
	noWindow     = "Open-SpaceFS cannot open its window"
	noWindowText = "This computer does not let the app start the sandbox that its window needs.\n\n" +
		"Install the app with the package for your system, on Ubuntu the file that ends in .deb. It brings what is needed for that. " +
		"If you have done that already, restart the computer.\n\n" +
		"Your spaces are not affected, and the command ospacefs works without the window."
)

// tell shows a message without WebKit, and waits until it is read if it can.
func tell(title, text string) {
	fmt.Fprintf(os.Stderr, "%s.\n%s\n", title, text)
	if exec.Command(zenity, "--error", "--no-markup", "--width=420", "--title="+title, "--text="+text).Run() == nil {
		return
	}
	bus, err := dbus.ConnectSessionBus()
	if err != nil {
		return
	}
	defer bus.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bus.Object("org.freedesktop.Notifications", "/org/freedesktop/Notifications").CallWithContext(ctx,
		"org.freedesktop.Notifications.Notify", 0, "Open-SpaceFS", uint32(0), "dialog-error", title, text,
		[]string{}, map[string]dbus.Variant{"urgency": dbus.MakeVariant(byte(2))}, int32(0))
}

// iconIsShown reports whether the desktop shows icons of apps in its bar. GNOME needs an
// extension for that, which Ubuntu has.
func iconIsShown() bool {
	bus, err := dbus.ConnectSessionBus()
	if err != nil {
		return false
	}
	defer bus.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	const name = "org.kde.StatusNotifierWatcher"
	var shown dbus.Variant
	err = bus.Object(name, "/StatusNotifierWatcher").CallWithContext(ctx, "org.freedesktop.DBus.Properties.Get",
		dbus.FlagNoAutoStart, name, "IsStatusNotifierHostRegistered").Store(&shown)
	yes, _ := shown.Value().(bool)
	return err == nil && yes
}
