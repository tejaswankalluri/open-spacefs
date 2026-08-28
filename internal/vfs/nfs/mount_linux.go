package nfs

import (
	"fmt"
	"os/exec"
	"runtime"
)

// MountAt attaches the exported loopback NFS share at mountPoint on Linux.
// Uses explicit port options so no portmapper/root is required when the
// server and client share the same ports (go-nfs listens on one TCP port for
// both NFS and MOUNT). soft opts into bounded retries.
func MountAt(port int, mountPoint string, soft bool) error {
	if runtime.GOOS != "linux" {
		return fmt.Errorf("nfs: MountAt(linux) called on %s", runtime.GOOS)
	}
	// nfsvers=3 + tcp; nolock avoids rpc.statd dependency for a local loopback share.
	opts := fmt.Sprintf("port=%d,mountport=%d,nfsvers=3,tcp,nolock", port, port)
	if soft {
		opts += ",soft,timeo=50,retrans=2"
	}
	// Prefer mount.nfs when present; fall back to mount -t nfs.
	cmd := exec.Command("mount.nfs", "-o", opts, "127.0.0.1:/", mountPoint)
	out, err := cmd.CombinedOutput()
	if err != nil {
		cmd = exec.Command("mount", "-t", "nfs", "-o", opts, "127.0.0.1:/", mountPoint)
		out2, err2 := cmd.CombinedOutput()
		if err2 != nil {
			return fmt.Errorf("nfs: mount %s: mount.nfs: %v: %s; mount: %v: %s",
				mountPoint, err, out, err2, out2)
		}
	}
	return nil
}

// UnmountAt detaches the share. Tries fusermount-style lazy unmount as a
// fallback for busy mounts.
func UnmountAt(mountPoint string) error {
	if out, err := exec.Command("umount", mountPoint).CombinedOutput(); err == nil {
		return nil
	} else if out2, err2 := exec.Command("umount", "-l", mountPoint).CombinedOutput(); err2 == nil {
		return nil
	} else {
		return fmt.Errorf("nfs: unmount %s: %v: %s / lazy: %v: %s",
			mountPoint, err, out, err2, out2)
	}
}
