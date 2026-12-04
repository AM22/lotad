"""Database management commands: migrations and seeding."""

from __future__ import annotations

import click

from lotad.db.session import get_engine
from lotad.tasks.wiki_review import add_local_character


@click.group()
def db() -> None:
    """Database management (migrations, seeding)."""


@db.command("add-character")
@click.option("--name", required=True, help="Character's name; an English name is valid.")
@click.option("--romanized-name", help="Name used for wiki matching; defaults to --name.")
@click.option("--first-work", help="First appearance work abbreviation, such as SoEW.")
def add_character(name: str, romanized_name: str | None, first_work: str | None) -> None:
    """Add a local character missing from the reference catalog."""
    try:
        with get_engine().begin() as conn:
            character_id = add_local_character(
                conn, name, romanized_name=romanized_name, first_work=first_work
            )
    except ValueError as exc:
        raise click.ClickException(str(exc)) from None
    click.echo(f"Added character #{character_id}: {name}")
    click.echo("Use this local ID under Edit characters when resolving the review task.")


@db.command("seed-playlists")
def seed_playlists() -> None:
    """Seed playlists and scoring configurations."""
    from lotad.db.seeds.playlists import seed

    seed()


@db.command("seed-works")
def seed_works() -> None:
    """Seed the works table with canonical Touhou games, music CDs, and books."""
    from lotad.db.seeds.works import seed

    seed()


@db.command("seed-all")
def seed_all() -> None:
    """Run all seed scripts in dependency order."""
    from lotad.db.seeds.playlists import seed as seed_playlists_fn
    from lotad.db.seeds.works import seed as seed_works_fn

    seed_works_fn()
    seed_playlists_fn()
