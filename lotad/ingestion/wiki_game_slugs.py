"""Games covered by MusicRoom-based wiki enrichment.

Includes the main stage-based games, versus games TH03/09/19, and Seihou.
Versus character themes preserve stage/boss metadata and do not use numbered
spell-card lookups. HRtP and the remaining spin-offs are not configured here.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class WikiGame:
    """A game we enrich via Touhou Wiki.

    ``works_short_name`` matches ``works.short_name`` in the DB; we look up the
    work id at runtime via that column rather than carrying numeric ids here
    (which would couple this module to a particular DB instance).
    """

    works_short_name: str
    wiki_slug: str
    final_stage_number: int
    has_spell_cards: bool


# Order roughly mirrors release chronology so dry-run output reads nicely.
GAMES: tuple[WikiGame, ...] = (
    # PC-98 era — no spell cards (the system was introduced in TH06)
    WikiGame("SoEW", "Story_of_Eastern_Wonderland", final_stage_number=5, has_spell_cards=False),
    WikiGame("PoDD", "Phantasmagoria_of_Dim.Dream", final_stage_number=0, has_spell_cards=False),
    WikiGame("LLS", "Lotus_Land_Story", final_stage_number=6, has_spell_cards=False),
    WikiGame("MS", "Mystic_Square", final_stage_number=6, has_spell_cards=False),
    # Windows main series
    WikiGame("EoSD", "Embodiment_of_Scarlet_Devil", final_stage_number=6, has_spell_cards=True),
    WikiGame("PCB", "Perfect_Cherry_Blossom", final_stage_number=6, has_spell_cards=True),
    WikiGame("IN", "Imperishable_Night", final_stage_number=6, has_spell_cards=True),
    WikiGame("PoFV", "Phantasmagoria_of_Flower_View", final_stage_number=0, has_spell_cards=True),
    WikiGame("MoF", "Mountain_of_Faith", final_stage_number=6, has_spell_cards=True),
    WikiGame("SA", "Subterranean_Animism", final_stage_number=6, has_spell_cards=True),
    WikiGame("UFO", "Undefined_Fantastic_Object", final_stage_number=6, has_spell_cards=True),
    WikiGame("TD", "Ten_Desires", final_stage_number=6, has_spell_cards=True),
    WikiGame("DDC", "Double_Dealing_Character", final_stage_number=6, has_spell_cards=True),
    WikiGame("LoLK", "Legacy_of_Lunatic_Kingdom", final_stage_number=6, has_spell_cards=True),
    WikiGame("HSiFS", "Hidden_Star_in_Four_Seasons", final_stage_number=6, has_spell_cards=True),
    WikiGame(
        "WBaWC", "Wily_Beast_and_Weakest_Creature", final_stage_number=6, has_spell_cards=True
    ),
    WikiGame("UM", "Unconnected_Marketeers", final_stage_number=6, has_spell_cards=True),
    WikiGame(
        "UDoALG",
        "Unfinished_Dream_of_All_Living_Ghost",
        final_stage_number=0,
        has_spell_cards=True,
    ),
    WikiGame("FW", "Fossilized_Wonders", final_stage_number=6, has_spell_cards=True),
    # Seihou — ZUN composed the soundtrack
    WikiGame("SG", "Shuusou_Gyoku", final_stage_number=6, has_spell_cards=False),
    WikiGame("KG", "Kioh_Gyoku", final_stage_number=0, has_spell_cards=False),
)


GAMES_BY_SLUG: dict[str, WikiGame] = {g.wiki_slug: g for g in GAMES}
GAMES_BY_SHORT_NAME: dict[str, WikiGame] = {g.works_short_name: g for g in GAMES}
