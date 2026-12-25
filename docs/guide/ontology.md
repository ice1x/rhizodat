# Ontology proposals (plugin)

`rhizodat-ontology` asks Claude what exported tables hold, and proposes an
ontology: a class per table, what the columns mean, and the relationships
between tables, each with a confidence and the reason. It is a separate
package because a model's answer is not deterministic; rhizodat itself never
calls a model.

```bash
pip install rhizodat-ontology
rhizodat-ontology propose people.csv bugs.csv comments.csv -o proposal.json
```

The model sees each table's columns (with their inferred types) and its first
rows (`--sample-rows`, 20). Its answer is constrained to a JSON schema. The
proposal keeps:

- `provenance`: the model asked, the model that answered (a refusal may have
  been served by a fallback model), the prompt version, a SHA-256 of the
  sample it saw, the time and the tokens used;
- `classes` and `relationships` (every one with `"accepted": false`);
- `dropped`: relationships on tables or columns the data does not have;
- `notes`: what the model was unsure of.

## Settling the obvious locally

Most candidate relationships are obvious one way or the other: `customer_id`
of orders refers to customers, a `severity` of 1..5 does not refer to people
whatever ids they have. `--prefilter` lets the local
[relationship ranker](imports.md#graphs-from-several-tables) settle those
before the model is asked:

```bash
rhizodat-ontology propose people.csv bugs.csv comments.csv -o proposal.json --prefilter
```

After the usual summary it prints how many relationships the ranker settled
and how many it rejected.

- A candidate the ranker scores above the band's top (0.95) joins the
  proposal with `"source": "rhizodat-relate@1"`, its score as the confidence
  and the features that drove it as the reason; one below the band's bottom
  (0.05) is listed under `rejected`. The ranker read every row, so the model
  is shown 5 rows per table instead of 20.
- Only the candidates in between go to the model, with the settled ones named
  so it does not propose them again (if it does, they are `dropped`). Its own
  relationships carry `"source": "model"`.
- `provenance.ranker` records the ranker, a hash of its training data and the
  band; `--band LOW,HIGH` changes the band. Everything still starts
  unaccepted: a person decides.

The default band is the widest at which every decision the ranker settled
agreed with the labels on its held-out benchmark. `python -m
rhizodat_ontology.bench --schemas 240` measures it, on synthetic schemas:

| | prompt | candidates for the model | settled locally | agreement |
|---|---|---|---|---|
| without the pre-filter | 1.63 M chars | 4164 | 0 | |
| with it | 0.72 M chars (56 % shorter) | 257 | 3907 | 1.0000 |

`--live` also asks the model, once per schema with and once without the
pre-filter, and reports the tokens used and each mode's precision and recall
against the labels. It spends tokens, so it is not run in CI. Without
`--prefilter`, proposals are made as before.

## Review, then apply

Set `"accepted": true` on the relationships to keep, then:

```bash
RHIZODAT_STORE_GRAPH=drevo+bolt://... rhizodat-ontology apply proposal.json --store graph
bugs.reporter -> people.id  20/20
loaded 25 nodes, 20 edges -> graph
```

`apply` loads the tables with only the accepted relationships, each first
measured against the data (how many values are keys of the target), through
the [graph import from tables](imports.md#graphs-from-several-tables). Keys
come from the proposal's classes when they are keys in the data.

The deterministic way to the same graph, with relationships inferred from
column names and values, is `rhizodat relate`; the plugin is for tables whose
names do not say how they relate.

Credentials are the Anthropic SDK's (`ANTHROPIC_API_KEY`, or a profile from
`ant auth login`). The model defaults to `claude-opus-5-5` with high effort;
a refused request is retried server-side on a fallback model.
