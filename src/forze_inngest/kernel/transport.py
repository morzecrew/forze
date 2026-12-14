"""The transport legs the Inngest SDK client opens, read without I/O."""

import attrs
import httpx
import inngest

from forze.application.contracts.transport import TransportLeg, TransportPolicy, url_leg

# ----------------------- #


def legs(sdk: inngest.Inngest, *, target: str) -> tuple[TransportLeg, TransportLeg]:
    """The legs to the Event API and to the REST API *sdk* sends to, in that order.

    The SDK resolves both origins when it is built (its arguments, then ``INNGEST_*`` variables,
    then the Dev Server or Inngest Cloud) and sends over httpx clients of its own: ``https``
    verifies the chain and the hostname on httpx's default context, TLS 1.2 and up, and an
    environment proxy carries a request. It takes no context, so a policy's CA file and floor
    never reach it.

    :param sdk: The SDK client.
    :param target: What the legs are judged and exempted under.
    """

    event_api, api = (
        attrs.evolve(
            # An empty policy: the SDK's own context is the one that runs.
            url_leg(
                origin,
                target=target,
                kind="workflow",
                policy=TransportPolicy(),
                driver_default=httpx.create_ssl_context,
            ),
            accepts_context=False,
        )
        for origin in (sdk.event_api_origin, sdk.api_origin)
    )

    return event_api, api
