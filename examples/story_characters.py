"""Recipe: the cast of each chapter, proposed by a small spaCy model for review.

A story editor keeps chapters as graph nodes. spaCy's small English model
(CPU, 12 MB) finds the people named in each chapter, and each becomes a
proposed ``APPEARS_IN`` edge from a character to the chapter, unaccepted and
marked with the model that proposed it; the author accepts or drops them. A
character is known by the last word of the name ("Captain Rourke" and "Rourke"
are one), and the proposals are scored against the cast the author wrote down.
"""

import spacy
from _stores import GRAPH

from rhizodat import Rhizodat

CHAPTERS = {
    "c1": (
        "The storm reached the harbour at dusk. Mara Quill tied the boat twice, then a third "
        "time, while Tobias Fenn shouted from the pier that the lamps were out.",
        {"Quill", "Fenn"},
    ),
    "c2": (
        "Captain Rourke had not slept. He read the letter again by candlelight and swore that "
        "Elsie Hart would answer for the missing cargo.",
        {"Rourke", "Hart"},
    ),
    "c3": (
        "In the morning the market smelled of salt and tar. Elsie Hart bought bread, avoided "
        "the customs house and found Mara Quill mending nets behind the chapel.",
        {"Hart", "Quill"},
    ),
    "c4": (
        "Dr. Imogen Vale examined the wound without a word. Tobias Fenn watched the door; "
        "Rourke's men had been seen on the hill road since noon.",
        {"Vale", "Fenn", "Rourke"},
    ),
    "c5": (
        "Nobody spoke on the crossing. The fog lifted only once, long enough to show the "
        "wreck on the rocks and the name painted on its stern.",
        set(),
    ),
    "c6": (
        "Mara Quill and Dr. Vale argued until the fire burned low. In the end Mara agreed to "
        "carry the letter to Captain Rourke herself.",
        {"Quill", "Vale", "Rourke"},
    ),
}

nlp = spacy.load("en_core_web_sm")
MODEL = f"spacy/{nlp.meta['lang']}_{nlp.meta['name']}@{nlp.meta['version']}"

with Rhizodat(stores={"story": GRAPH}) as dat:
    story = dat.store("story")
    story.execute("MATCH (n:ExampleChapter) DETACH DELETE n")
    story.execute("MATCH (n:ExampleCharacter) DETACH DELETE n")
    for key, (text, _) in CHAPTERS.items():
        story.execute(
            "CREATE (:ExampleChapter {title: $k, text: $t})",
            {"k": f"ExampleChapter:{key}", "t": text},
        )

    chapters = story.execute("MATCH (c:ExampleChapter) RETURN c.title AS key, c.text AS text")
    proposed: dict[str, set[str]] = {}
    for row in chapters:
        people = {
            e.text.split()[-1].removesuffix("'s")
            for e in nlp(row["text"]).ents
            if e.label_ == "PERSON"
        }
        proposed[row["key"].split(":")[1]] = people
        for name in people:
            story.execute(
                "MERGE (p:ExampleCharacter {title: $p}) WITH p"
                " MATCH (c:ExampleChapter {title: $c})"
                " MERGE (p)-[r:APPEARS_IN]->(c) SET r.accepted = false, r.model = $m",
                {"p": f"ExampleCharacter:{name}", "c": row["key"], "m": MODEL},
            )

    found = sum(len(proposed[k] & cast) for k, (_, cast) in CHAPTERS.items())
    made = sum(len(p) for p in proposed.values())
    true = sum(len(cast) for _, cast in CHAPTERS.values())
    edges = story.execute(
        "MATCH (:ExampleCharacter)-[r:APPEARS_IN {accepted: false}]->() RETURN count(r) AS n"
    ).one()["n"]
    print(f"{len(CHAPTERS)} chapters, {true} appearances in the author's cast")
    print(f"{MODEL}: precision {found / made:.2f}, recall {found / true:.2f}")
    print(f"{edges} APPEARS_IN edges proposed for review")
