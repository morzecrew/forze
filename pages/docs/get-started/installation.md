---
title: Installation
icon: lucide/download
summary: Install the Forze core, verify it, and add the integrations you need
---

Forze's core is small — everything backend-specific ships as an opt-in extra you
add when you reach for it, so you install only what your service uses. Start with
the core (it runs fully in-memory, no Docker), then add integrations as you grow.

## Requirements

Forze requires:

- Python 3.13, 3.14 or 3.15. On 3.15 a few dependencies still build from source: PyYAML (pure
  Python without a C compiler), and in the `zstd` and `kms-yc` extras zstandard and grpcio-tools,
  which need a C and a C++ toolchain
- [uv](https://docs.astral.sh/uv/){:target="_blank"} or another PEP 517-compatible package manager

The core installs `cryptography` 50 or later. 50 is the first release line whose published
wheels run ML-KEM and ML-DSA, sign over an external mu and compute that mu incrementally. An
app that pins `cryptography` below 50 fails to resolve beside Forze: raise the pin. The
`webauthn` extra adds fido2, which caps `cryptography` below 52.

A `cryptography` built against an OpenSSL older than 3.5, as some distributions ship it, can lack
ML-KEM and ML-DSA even at 50. [`native_self_test()`](../identity-tenancy-enc/encryption.md#checking-the-backend)
reports what yours runs.

## Install core

Install the framework core:

=== "uv"

    ```bash
    uv add forze
    ```

=== "pip"

    ```bash
    pip install forze
    ```

Verify the installation:

```bash
uv run python -c "from forze._version import __version__; print(__version__)"
```

## Install with integrations

Most functionality is provided through optional integrations packed as sibling packages alongside the core. To install required dependencies, use the `[extras]` syntax.

=== "postgres"

    ```bash
    uv add 'forze[postgres]'
    ```

=== "redis"

    ```bash
    uv add 'forze[redis]'
    ```

=== "fastapi"

    ```bash
    uv add 'forze[fastapi]'
    ```

=== "multiple"

    ```bash
    uv add 'forze[fastapi,postgres,redis]'
    ```

## Next steps

<div class="grid cards fz-cards" markdown>

-   :lucide-zap: **[Quickstart](quickstart.md)**

    ---

    Build a working in-memory service in about ten minutes — no Docker.

-   :lucide-folder-tree: **[Project structure](project-structure.md)**

    ---

    See the directory layout that maps to Forze's layers.

</div>
