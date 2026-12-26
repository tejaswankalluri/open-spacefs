# Configuration

## In the file

`ospacefs setup` asks for the values, checks them and saves them in `~/.config/open-spacefs/config.yaml`, which only you can read. `ospacefs config set` changes a single one, for example `ospacefs config set storage.prefix work/`. Don't use that for the secret: it would stay in the history of your shell.

## In variables

They count more than the file, and are never written into it. This is the way for scripts, where nobody can answer questions:

```bash
export SPACEFS_ENDPOINT="https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
export SPACEFS_ACCESS_KEY_ID="your_access_key"
export SPACEFS_SECRET_ACCESS_KEY="your_secret_key"
export SPACEFS_BUCKET="open-spacefs"
export SPACEFS_PREFIX=""
```

They can be in a file with such lines, if you name it: `export SPACEFS_ENV_FILE=/path/to/file`. Only names with `SPACEFS_` are taken from it, and variables that are set count more. A file `.env` in the current folder is not read by itself any more, as versions before 0.1.0 did: it can belong to a project of somebody else, and your files would go to their bucket.
