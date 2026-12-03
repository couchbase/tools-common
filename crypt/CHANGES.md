# Changes

## v1.2.3

- Upgrade `github.com/go-jose/go-jose/v4` to v4.1.9.
- Upgrade `github.com/couchbase/tools-common/cloud` to v9.1.1.

## v1.2.2

- Fix KM Azure client secret authentication error message

## v1.2.1

- Upgraded dependencies

## v1.2.0

- Add AuthByInstanceMetaData field to KMS options.
- Add support for Azure managed identity credential with user-provided ID

## v1.1.2

- Upgraded dependencies

## v1.1.1

- Upgraded `github.com/go-jose/go-jose` to v4.1.4

## v1.1.0

- Add `crypt/kms.NewCloudKeeper` to connect to a cloud KMS and return a `Keeper` for direct encrypt/decrypt operations
  without managing a repository key.
- Add `JSONCreds` field to `crypt/kms.Options` for passing GCP service-account credentials as raw JSON. Takes
  precedence over `AuthFile` when set.

## v1.0.0

Initial release.

- Add `crypt.EncryptBytes` and `crypt.DecryptBytes` for AES-256-GCM encryption/decryption.
- Add `crypt/kms.KeyManager` interface and `crypt/kms.CloudKM` implementation supporting AWS KMS, GCP KMS, Azure Key
  Vault, and HashiCorp Vault Transit.
