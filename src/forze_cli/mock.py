"""``forze mock`` — serve an app on in-memory backends.

Takes the same ``module:attribute`` import string ``forze dst`` does, pointing at a
:class:`~forze_mock.server.MockApp` the user exposes. Nothing about the app is inverted or
re-declared: the declaration carries the app's own factory, and the CLI supplies a runtime.
"""

from __future__ import annotations

from typing import NoReturn

import typer

from forze_cli._compat import require_mock_server
from forze_cli.loader import describe_load_failure, load_object

# ----------------------- #

mock_app_cli = typer.Typer(
    no_args_is_help=True,
    help=(
        "Serve your app on the in-memory mock — real routes, real identity, no infrastructure. "
        "Install with the 'mock-server' extra."
    ),
)

# ....................... #


def _refuse_unless_callable_bare(target: object, ref: str) -> None:
    """Exit with guidance when *target* cannot be called with no arguments."""

    from forze_cli.loader import bare_call_refusal

    if (error := bare_call_refusal(target)) is not None:
        typer.echo(
            f"{ref!r} cannot be called without arguments ({error}). Expose a MockApp "
            "instance, or a zero-argument callable returning one.",
            err=True,
        )
        raise typer.Exit(code=1) from error


# ....................... #


def _cannot_load(ref: str, error: Exception) -> NoReturn:
    """Exit 1, as every refusal of the target does, naming *error* by its type: its message
    can echo the application's configuration."""

    typer.echo(f"Cannot load {ref!r}: {describe_load_failure(error)}", err=True)
    raise typer.Exit(code=1) from None


# ....................... #


@mock_app_cli.command("serve")
def serve(
    ref: str = typer.Argument(
        ...,
        help="Import string of a MockApp, e.g. 'myapp.mock:mock_app'.",
        metavar="MODULE:ATTR",
    ),
    host: str = typer.Option("127.0.0.1", help="Interface to bind."),
    port: int = typer.Option(8000, help="Port to bind."),
    log_level: str = typer.Option("info", help="uvicorn log level."),
) -> None:
    """Serve the declared ``MockApp``.

    Refuses unless ``FORZE_MOCK_SERVER=1`` is set, and unless the composed deps actually
    contain a mock module — this server keeps every byte in memory and enforces none of the
    guarantees a real backend does.
    """

    require_mock_server()

    from forze_mock.server import MockApp
    from forze_mock.server import serve as serve_mock

    try:
        target = load_object(ref)

    except Exception as error:
        _cannot_load(ref, error)

    if callable(target) and not isinstance(target, MockApp):  # pyright: ignore[reportUnnecessaryIsInstance]
        # The signature is checked *before* the call, not by catching TypeError around it:
        # the `MockApp` class itself and a factory needing arguments are both callable and
        # both are the same user mistake, but a factory that raises TypeError internally is
        # a real bug, reported as one.
        _refuse_unless_callable_bare(target, ref)

        try:
            target = target()

        except Exception as error:
            _cannot_load(ref, error)

    if not isinstance(target, MockApp):
        typer.echo(
            f"{ref!r} is not a MockApp (got {type(target).__name__}). Expose one, or a "
            "zero-argument callable returning one.",
            err=True,
        )
        raise typer.Exit(code=1)

    serve_mock(target, host=host, port=port, log_level=log_level)
