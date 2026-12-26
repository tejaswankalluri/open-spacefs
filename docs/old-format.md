# Spaces of the old format, and Macs

Versions before 0.1.0 had another storage format. Such spaces still work: mount them as before. On Linux no new ones are made; `mount` of a name that is not in the bucket says so. On a Mac there is only the old format, which has to be built from source and is not tested at the moment: there `ospacefs mount NAME` makes a space if there is none.

## When is a file of an old space in the bucket?

This is about the old format. A space of the new one keeps what you save on this computer first, and uploads it in the background.

- **Linux**: when a program closes or syncs a file, it is uploaded, and the program gets an error if that fails. The same goes for renaming, and for truncating a file by its path.
- **macOS**: the space reports data as saved while it is only in the memory of `ospacefsd`. It is uploaded when nothing was written to the file for 3 seconds.
- A program that changes a file through a memory map must call `msync`, or its changes may stay in the memory of the system for half a minute or more, where `ospacefs` cannot see them. They get out when it unmaps the file, too, and at `unmount`.
- On both, a file that a program has open is also uploaded when nothing was written to it for 3 seconds. So if a program pauses for longer in the middle of a copy, the half file is uploaded, and replaced when the copy goes on.
- A file that is written without a pause, and neither closed nor synced, is not uploaded until that ends, since it could be half. Only a file that is in the bucket already and is just appended to, like a log, is uploaded once a minute.

On Linux, each write goes to `ospacefsd` at once, so that it knows of all changes. Programs that write a file in very small pieces without a buffer are therefore slow: 100 bytes at a time make about 1 MB/s.

`ospacefs status` shows what is not uploaded yet, and how old it is.

`ospacefs unmount` waits as long as uploads make progress. If they don't, or if a program has a file open, it changes nothing and says why. `ospacefs unmount --force` does not wait: it lists the files that are not uploaded and keeps them in a folder on this computer, `unsaved` in the cache folder. The same happens to what is left when the system stops the daemon or the daemon was killed. Files with the ending `.incomplete` may have parts missing. If the path of a file cannot be used there, for example because it is too long with that ending, the file has an id as its name, and a text file next to it says the path. Nothing uploads or deletes these files by itself; `mount` and `status` say where they are.
