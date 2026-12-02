# Running Konserve on Jolt

The memory and local file stores support synchronous and asynchronous operations on Linux/Chez. File operations return channels by default. Pass `{:sync? true}` for a direct result. The public lifecycle accepts an explicit serializer.

```clojure
(require '[konserve.core :as k])
(def config {:backend :file :id (random-uuid) :path "/tmp/example-store"
             :config {:encoding {:serializer :BoringSerializer}}})
(def store (k/create-store config {:sync? true}))
(k/assoc store :example [1 2 3] {:sync? true})
```

The file store stages each write in the store directory, forces the file before atomic replacement, and forces the directory afterward by default. Writers coordinate through the same permanent per-key lock file as the JVM backend. For crash recovery of the directory tree itself, durably provision the store directory before connecting. Binary writes take byte arrays and reads buffer the payload. Use Boring for registered records. Jolt Fressian supports Konserve's vector representation. Legacy file migration, in-place updates and custom Java filesystems are outside this backend.

## Compression and encryption

`:zstd` (compressor byte 2) uses the system libzstd through `jolt.ffi` and writes frames the JVM and ClojureScript read. Konserve declares libzstd as an optional native, and loads it on first use when it comes from a jar, whose `deps.edn` Jolt does not read. Without libzstd, Konserve loads and `:zstd` throws `:konserve/unsupported-compressor` when used. `:aes` uses the crypto provider's `javax.crypto.Cipher` and reads and writes the JVM's layout. `:lz4` is JVM-only.

## Runtime and dependencies

Use [Jolt 0.8.32](https://github.com/jolt-lang/jolt/releases/tag/v0.8.32) on Linux/Chez. The [consumer profile](deps.edn) selects Jolt's core.async and pins the time, Fressian and upstream [crypto 0.4.0](https://github.com/jolt-lang/crypto/tree/v0.4.0) providers. Boring 0.1.35 comes from Konserve's Maven dependencies. To test a packaged jar, replace the Konserve local root with the jar path and keep the exclusions.

## Verification

- From this directory run `jolt -M:test` for the public memory store.
- Run `jolt -M:zstd` for compressor byte 2: frames written by zstd-java, ClojureScript and zstd-jni, concatenated and skippable frames, checksums, corrupted sizes and write verification.
- From the repository root run `interop/check-jolt-filestore.sh` for the public file lifecycle and full JVM/Node/Jolt store-directory parity with Boring and Fressian, including shorter replacements. The gate uses the Clojure CLI and Node.
- Run `interop/check-jolt-encoding.sh` to check that the JVM and Node read zstd stores Jolt wrote and Jolt reads theirs, and that Jolt and the JVM read each other's AES stores. It needs `npm ci`.
- Run `interop/check-jolt-contention.sh` for competing JVM/Jolt conditional writes and read-modify-write increments. Both processes reopen the store and check the final value.

Set `JOLT` to the absolute path to the Jolt executable for the shell checks.
