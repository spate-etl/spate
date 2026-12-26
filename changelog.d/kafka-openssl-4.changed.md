**The `kafka-tls` feature is built and tested with OpenSSL 4** (`spate-kafka`)

This project now builds and tests `kafka-tls` with the vendored OpenSSL 4.0.4. Version 0.6.0 was tested with OpenSSL 3.6.3. The version requirement is unchanged, so a new project already resolves OpenSSL 4 and an existing lockfile can still hold OpenSSL 3. The crate that vendors OpenSSL no longer updates version 3, so later security fixes reach only version 4. Run `cargo update -p openssl-sys` to move an existing lockfile. A build with `OPENSSL_NO_VENDOR=1` still links the OpenSSL installed on the build host.
