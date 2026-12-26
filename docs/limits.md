# What does not work yet

This storage format is new. **Keep a copy of your files elsewhere.**

- It needs Linux. Macs cannot open such a space.
- Files that you delete still take up room in the bucket, and so do the earlier versions of files that you change, also in the log of changes. `ospacefs cleanup NAME` shows how much that is. With `ospacefs cleanup NAME --on`, they leave the bucket about 16 days after you have deleted them, if the space is mounted every day, and later otherwise. It is off until you say so. Files that were uploaded together are stored together. As long as more than half of that is needed, all of it stays, however much it is. This is often so for small files, and for the old parts of a large file of which you changed only a part. Once at most half is needed, the rest goes too, if that is enough to be worth it: 1 MB, or in larger spaces a twentieth of the space, but not more than 70 MB. If the space takes more than 8 GB, this goes in small steps and can take months. Files in the trash of your file manager are still in the space.
- Files of spaces in the old format cannot be moved automatically. Mount both spaces and copy them.
- Hard links do not work: programs that make one get "Operation not permitted". `npm install` works all the same.
- It is tested on Linux with kernel 7.0. On older ones, `sync` may miss what a program has just written through a memory map.
- If a program still changes a file through a memory map while the space is taken away, for example because the computer is switched off, what it writes at the very end is lost.
- Without a network you can save files, and open what is in the cache of this computer: what it has read, and what was saved on it, as long as there is room for it. Anything else cannot be opened until the network is back; a program that tries waits for up to a minute, then it gets an error.
- Programs that watch files, such as Vite or an editor, do not notice when another computer has changed one. The file itself is right.
- Never copy the folder `~/.local/state/open-spacefs` to another computer. Each computer makes its own when it mounts the space.
- Never open programs with a database (mail programs, photo catalogues, accounting, password files, browser profiles, virtual machines) on two computers at once. Close the program, run `ospacefs sync NAME`, wait for "Everything is uploaded", and only then open it on the other computer.

## Two computers and one file

If two computers change a file at the same time, both versions stay: the file keeps the one that was uploaded first, and the other one gets a name with "conflict" in it. So a file can have the text of the other computer a moment after you saw your own in it. If you then delete the file or save over it without opening it again, that text is gone, without a copy or a message. So before you delete or replace a file that is also used on another computer, open it again. `ospacefs status NAME` shows that, and everything else that needs you. With `--details` it also shows how many requests were sent since the mount, in the two groups that Cloudflare R2 has free limits for. If a change cannot be uploaded at all, `ospacefs changes list NAME` says why, and how to save a copy of the file or give the change up.
