# Cassandra command line

The installed command is `cassandra`. Its aliases are `cassandra-ts` and
`cassandra-typescript`. All three run the same CLI.

Run a CQL statement and print its result as JSON.

```sh
cassandra -e 'SELECT release_version FROM system.local'
```

Start a server with a persistent data directory.

```sh
cassandra --path ./data --port 9042
```

Use `cassandra --help` or `cassandra -h` to see the options and
`cassandra --version` to print the installed version.
