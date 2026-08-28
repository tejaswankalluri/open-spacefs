package nfs

import (
	"fmt"
	"os/exec"
	"runtime"
)

// MountAt attaches the exported loopback NFS share at mountPoint.
// Uses explicit port options so no portmapper/root is required (macOS). soft
// opts into bounded retries so a crashed loopback server returns an error.
func MountAt(port int, mountPoint string, soft bool) error {
	if runtime.GOOS != "darwin" {
		return fmt.Errorf("nfs: MountAt supported on darwin only in v1")
	}
	opts := fmt.Sprintf("port=%d,mountport=%d,vers=3,tcp,mountporttimeo=3", port, port)
	if soft {
		opts += ",soft,timeo=50,retrans=2"
	}
	out, err := exec.Command("/sbin/mount", "-o", opts,
		"-t", "nfs", "127.0.0.1:/", mountPoint).CombinedOutput()
	if err != nil {
		return fmt.Errorf("nfs: mount %s: %v: %s", mountPoint, err, out)
	}
	return nil
}

// UnmountAt detaches the share using the least-privileged working method.
func UnmountAt(mountPoint string) error {
	if out, err := exec.Command("/usr/sbin/diskutil", "unmount", mountPoint).CombinedOutput(); err == nil {
		return nil
	} else if out2, err2 := exec.Command("/sbin/umount", mountPoint).CombinedOutput(); err2 == nil {
		return nil
	} else {
		return fmt.Errorf("nfs: unmount %s: %v: %s / %v: %s",
			mountPoint, err, out, err2, out2)
	}
}
