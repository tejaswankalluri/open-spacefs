# Commands

`ospacefs COMMAND --help` says more about each. With `--json`, the answers are for programs.

| Command | What it does |
|---|---|
| `ospacefs setup` | Asks for the bucket and its access key, checks them and saves them |
| `ospacefs create NAME` | Makes a space |
| `ospacefs mount NAME` | Mounts a space, at `~/OpenSpaceFS/NAME` |
| `ospacefs unmount NAME` | Takes the folder away. What is not uploaded yet stays on this computer until the next mount |
| `ospacefs spaces list` | Lists the spaces in the bucket |
| `ospacefs status` | Shows what is mounted, what is not uploaded yet, and what needs you. With `--details` also how many requests were sent |
| `ospacefs sync NAME` | Waits until everything is uploaded |
| `ospacefs cleanup NAME` | Shows what a space takes in the bucket. With `--on`, what is left over is deleted from now on ([more](limits.md)) |
| `ospacefs changes list NAME` | Shows changes that cannot be uploaded, and why |
| `ospacefs changes save NAME FOLDER` | Saves copies of these files into another folder |
| `ospacefs changes discard NAME` | Gives such changes up for good. This cannot be undone |
| `ospacefs forget NAME` | Removes what this computer knows about a space |
| `ospacefs logs NAME` | Shows what the program in the background has written down |
| `ospacefs cache stats`, `cache clear --space NAME` | Shows what the cache takes, or empties it. The space must be unmounted to empty it |
| `ospacefs config path`, `get`, `set`, `verify` | Shows and changes the [settings](configuration.md), and tries the bucket |
| `ospacefs version` | Shows the version |
