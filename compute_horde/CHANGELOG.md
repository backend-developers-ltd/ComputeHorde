# Changelog

<!-- towncrier release notes start -->

## [0.0.32](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.32) - 2026-12-14

### Added

- Added job fingerprints to initial job requests so miners can reuse cached results for matching jobs.
- Added support for external cheating reports by making `trusted_job_uuid` optional in `V0JobCheated` and supporting full-request signatures.


## [0.0.31](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.31) - 2026-11-24

### Added

- Added support for the `always_on__cpu__2c__4gb` executor class with 2 CPU cores and 4 GB RAM.


## [0.0.30](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.30) - 2026-11-17

### Infrastructure

- Re-release the library.


## [0.0.29](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.29) - 2026-11-17

### Infrastructure

- Re-release the library.


## [0.0.28](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.28) - 2026-11-17

### Added

- Added support for the `always_on__cpu__4c__8gb` executor class with 4 CPU cores and 8 GB RAM.


## [0.0.27](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.27) - 2026-10-26

### Fixed

- The library requires `certifi>=2026.10.19`, because earlier certifi releases trust the compromised eMudhra/emSign CAs.


## [0.0.26](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.26) - 2025-08-13

No significant changes.


## [0.0.25](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.25) - 2025-07-09


### Fixed

Fixed a bug in `compute_horde.validators.tasks.fetch_validators` where non-default
`settings.COMPUTE_HORDE_VALIDATOR_KEY_FIELD` and `settings.COMPUTE_HORDE_VALIDATOR_ACTIVE_FIELD`
values caused a crash.


## [0.0.24](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.24) - 2025-02-24


Support for cheated jobs.


## [0.0.23](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.23) - 2025-02-21


Change args to list of strings.


## [0.0.22](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.22) - 2025-02-07


Artifacts support.


## [0.0.21](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.21) - 2025-01-28


Fixed keypair generation in facilitator V0AuthenticationRequest.


## [0.0.20](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.20) - 2025-01-20


Fixed 'fetch_validators' task.


## [0.0.19](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.19) - 2025-01-18


Fixes.


## [0.0.18](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.18) - 2024-11-25


Upgraded bittensor package to 8.3.1.


## [0.0.17](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.17) - 2024-11-15


No significant changes.


## [0.0.16](https://github.com/backend-developers-ltd/ComputeHorde/releases/tag/library-v0.0.16) - 2024-11-15


### Infrastructure

- Add CI job to publish `compute-horde` library.
