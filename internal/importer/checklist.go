package importer

// Checklist is what the owner of a drive has to do, for people who do not know how
// ospacefs works. The command that imports a drive should show it before it starts.
const Checklist = `Moving a drive to the new storage format

Before
 1. On every computer that uses this drive, wait until all files are uploaded.
    Then unmount the drive.
 2. On every one of these computers, quit ospacefs completely and make sure that
    it does not start again by itself. An old version that is still running can
    delete data that the new drive needs. Nothing in the bucket can show that all
    are stopped, so please check each computer.
 3. Run the test run (dry run). It changes nothing. Read the whole report.
    If it lists problems, decide about each of them. A file listed as a problem
    will be missing in the new drive, or be there in an older version.

Move
 4. Start the import. If it is interrupted, start it again.
 5. Run the check (verify), with a sample of files. Go on only if it says OK.
 6. Install the new version on every computer before you mount the drive there.
    Never use an old version with this drive again.

The way back
 7. Until you mount the new drive for the first time, you can go back: remove the
    marker file that keeps old versions out, and use the old version as before.
    If you want to move again later, start over with a new import.
 8. When you mount the new drive for the first time, the way back closes for good.
    From then on an old version would delete data that the new drive needs, and it
    does not know your new changes.

Always
 9. Never delete anything in the bucket by hand, even if it looks old. The new
    drive still uses the data in the folders "files" and "blocks".
`
