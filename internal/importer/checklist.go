package importer

// Checklist is what the owner of a drive has to do, for people who do not know how
// ospacefs works. The command that imports a drive should show it before it starts.
// It has to replace the names of commands in braces: {test-run}, {lock}, {import},
// {verify}, {go-back} and {copy-out}, which are DryRun, writing the fence, Import,
// Verify, GoBack and CopyOut.
const Checklist = `Moving a drive to the new storage format

While the old version still works
 1. Do a test run: {test-run}. It changes nothing. Read the whole report.
 2. Try to open every file that it lists as damaged or missing with the old
    version. Copy those that open to a folder on your computer.
 3. Keep a separate copy, outside of this drive, of all files that you cannot
    afford to lose.
 4. Empty folders, links and changed file dates do not come over. Note those that
    matter to you.

Stop the old version everywhere
 5. On every computer that uses the drive: wait until all files are uploaded.
    Compare your most recent files with another computer or with your own copies.
    Then unmount the drive and quit ospacefs completely. Make sure that it does
    not start again by itself.
 6. Do the same on computers that are asleep or switched off: wake them up and
    quit ospacefs there. An old version that is still running can delete data that
    the new drive needs, and nobody can see that from outside.
 7. Lock out old versions: {lock}. Then do the test run again: {test-run}.

Move
 8. On one computer only, start the import: {import}. If it is interrupted, start
    it again on the same computer. If it lists problems, it does not finish. Read
    them, save what you need with the old files on your computer, and then either
    accept exactly these problems as the report explains, or go back.
 9. Check the result: {verify}. It also reads a sample of your files. If it does
    not say OK, do not mount the new drive. Keep the report and go back (see
    below).
10. Install the new version on every computer. Then mount the new drive.

Going back
11. As long as no computer has mounted the new drive, you can go back to the old
    version. Make sure that the new drive is mounted nowhere, and quit ospacefs on
    every computer. Then: {go-back}. Use only this command. If it is interrupted,
    repeat it until it says that you can use the old version. You can do so at once.
12. If {go-back} refuses, it changes nothing that you can lose. It names the files
    that the old drive does not have, also those that you deleted yourself after
    the move. Copy what you need to a folder on your computer with {copy-out}, and
    only then give them up as the message explains. If it says that the new drive
    is in use, keep the new drive.
13. To move again: wait until the time that {go-back} has named, about two hours.
    Quit ospacefs everywhere, run {go-back} once more until it says that all is
    removed, and begin again with step 5. If it says that the clocks do not agree,
    set the clock of your computer and try again.
14. Once any computer has mounted the new drive, never go back, not even with the
    command. Old versions would delete data that the new drive needs, and you
    would lose your new changes.

Always
15. Never delete anything in the bucket by hand, even if it looks old or unused.
    Only the commands named here may remove anything.
`
