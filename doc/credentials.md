# Credential handling

A store config often appears in a REPL or an error report. Wrap a credential
when you build the config so that printing it does not print the value.
Use a reference when the process opening the store can obtain the value
itself.

## Choose a credential source

```clojure
(require '[konserve.secret :as secret])

(def password (secret/ref {:env "DB_PASSWORD"}))
(def mounted-password (secret/ref {:file "/run/secrets/db-password"}))

(defn jdbc-config [store-id credential]
  {:backend :jdbc
   :id store-id
   :dbtype "postgresql"
   :host "localhost"
   :dbname "example"
   :user "app"
   :password credential})

(def config (jdbc-config #uuid "550e8400-e29b-41d4-a716-446655440000"
                         password))
```

Creating or printing this config does not read the environment. To use it
with PostgreSQL, add the JDBC backend and driver, require
`konserve-jdbc.core` to register the backend, and pass the config to
`konserve.core/create-store` or `konserve.core/connect-store`.
Reuse the store ID and physical location when reconnecting.
The [README](../README.org) has an S3 example.

If your application already has a string, use `secret/secret`. If it has a
provider, pass a zero-argument function returning a string to `secret/from-fn`.

```clojure
(pr-str (secret/secret "example"))  ;; => "#<Secret redacted>"

(defn provider-config [store-id fetch-password]
  (jdbc-config store-id (secret/from-fn fetch-password)))
```

A backend calls `secret/reveal` when it needs the string. Each call resolves
a reference again. A missing variable, an unreadable file or a provider that
fails to return a string raises `::secret/resolution-failed`. An open connection
may keep using the value it obtained earlier. Check the backend's reconnect
or pool lifecycle when rotating credentials.

## Migrate an existing config

Plain strings under [known credential keys](../src/konserve/protocols.cljc)
such as `:password`, `:secret`, `:token` and `:connection-string` still work.
Store operations wrap them and warn once per key per process. This also
covers URI strings with userinfo under `:uri`. The caller's original map
still contains the strings. Wrap them at construction time or use the map
returned by `konserve.store/wrap-credentials` before printing it.

Older backends receive plain strings when Konserve opens or creates a store,
checks for it or deletes it. Their own records and errors may still include
those strings. Check the backend version you use. Backend authors can
[add support for wrapped credentials](backend.org).

### Encryption keys

Use a reference as the `:key` in the store's encryptor settings, for example
`{:type :aes-gcm :key (secret/ref {:env "STORE_KEY"})}`. Supply 64 hexadecimal
characters for AES-GCM. Konserve also accepts 32 raw bytes and converts them
to hex before wrapping. The encryptor resolves the key at construction.
Keep the key available to reopen the store.

Legacy `:aes` derives its key from the original value. Non-string legacy
keys stay unwrapped to preserve that derivation. Take care when printing
configs containing them.

## Printing and persistence

| Value | Printed form | Konserve EDN, Fressian and CBOR data codecs |
| --- | --- | --- |
| Literal | `#<Secret redacted>` | Reject the value |
| Environment or file reference | Tagged descriptor including the variable name or path | Store the descriptor and read it back as untrusted |
| Function reference | `#<SecretRef in-process>` | Reject the value |

Keep sensitive values out of file names and variable names. For a diagnostic
copy of a nested config, `secret/redact` replaces wrapped values with their
display strings or descriptors. It leaves ordinary strings alone.

### Reading deployment configuration

For EDN that your deployment controls, register the reader explicitly.
On the JVM, use the following form.

```clojure
(require '[clojure.edn :as edn])

(edn/read-string {:readers {'konserve/secret secret/read-secret}}
                 "{:password #konserve/secret {:env \"DB_PASSWORD\"}}")
```

In ClojureScript use `cljs.reader/read-string` with the same options.
The JVM also registers the tag for `clojure.core/read`. Read tagged
configuration at runtime. The reader creates trusted references from maps
and wraps strings as literals.

For stored data and incoming messages, keep the default untrusted references.
`secret/reveal` refuses them with `::secret/ref-not-approved`. A deployment
can inspect `secret/descriptor` and supply its own trusted credential for
an approved store and destination. Do not automatically turn an incoming
descriptor into a trusted reference.

### Transport integrations

The [CBOR request codec](../src/konserve/secret/cbor.cljc) can carry literals
for `:create-database`, `:delete-database`, `:connect-database` and `:transact`.
The caller must verify authentication and encryption on the actual connection
before passing those facts to the codec. Decoding checks the operation.
Treat the frame bytes as sensitive and keep them out of logs and storage.

## Runtime limits

- **Files.** Use local paths. Symlinks are followed. The JVM and Node read
  regular files up to 64 KiB as UTF-8, preserving trailing newlines. The JVM
  checks the path before opening it, so a replacement between those steps
  can go undetected. Node also checks the opened descriptor. Jolt uses
  `slurp` without the regular-file or size checks. In a browser without
  access to Node's environment or filesystem, use an in-process provider.
- **EDN.** The preflight check walks collections, metadata, exception data
  and tagged literals. It also visits Java collections and reader conditionals
  on the JVM, and arrays and objects including inherited properties in
  ClojureScript. Jolt uses the portable checks. The walk ignores
  `*print-length*` and has no cycle detection. It skips dereferencing atoms,
  volatiles, delays, futures and promises. The printer may still dereference
  them and write a redacted value that cannot be read back. Keep credentials
  in plain, acyclic configuration data.
