---
title: Security floor
icon: lucide/shield-alert
summary: Refuse a rollback to a crypto policy older than the one the deployment has moved past
---

A crypto policy is code, so it ships inside the image. Roll back to an older image and you roll
back its policy too, which can quietly re-enable a suite an incident withdrew. The security floor
stops that: the deployment declares the lowest policy epoch it may run, and a process whose policy
is older refuses to start.

## The epoch and the floor

Every [crypto policy](production-posture.md#crypto-assurance) carries an `epoch`, an integer you
write in code. Raise it each time you tighten the policy, by withdrawing a suite or raising a
requirement, and never reuse a number for a looser one. An epoch claims "at least as strict as
every policy before it".

Once the tightened release runs everywhere, raise the deployment's floor to that epoch:

```python
from forze.application.contracts.crypto import CryptoPolicy
from forze.application.execution import CryptoDepsModule

policy = CryptoPolicy(name="app/2", epoch=4, requirements=(...))

crypto = CryptoDepsModule(
    kms=kms,
    directory=directory,
    required_crypto=policy,
    security_floor=settings.security_floor,  # 4, from the environment
)
```

Building the module compares the two. A policy epoch below the floor raises `configuration`
(`core.crypto.policy_below_floor`), and the message names both epochs and nothing else. No policy
counts as epoch `0`, so a floor above `0` also refuses a deployment that sets no
`required_crypto`. The check runs once, with no I/O, before any production posture is read: it
refuses in every environment, and no `Exempt` lifts it. A floor of `0`, the default, refuses
nothing.

!!! warning "Set the floor where a rollback cannot reach it"

    The floor protects you only if rolling back the image leaves it in place. Read it from an
    environment variable or a configuration object versioned apart from the image tag. If your
    rollback also reverts that configuration, the declared floor does not protect you.

The epoch tracks the crypto policy, not the application version. Rolling back a bug fix that
keeps the same policy epoch is not refused, by design. A release older than the first one to
declare a floor never reads it, so it cannot be refused either.

Every code the check raises is listed under [Crypto codes](../reference/errors.md#crypto-codes).
