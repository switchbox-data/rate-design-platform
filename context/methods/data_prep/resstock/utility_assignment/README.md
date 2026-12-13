# ResStock utility assignment methods

How every ResStock `bldg_id` gets an electric and a gas utility. Read the cell-based file first, then the one probability file that matches the territory data the state has.

These files are state-neutral. What a project chose for one state (which territory source, which weight, how to treat municipal utilities) belongs in `context/decisions/<project>/`, which should link here and not restate the method.

## The assignment

The same in every state.

| File                                                                   | What it covers                                                                                                                                                                                                          |
| ---------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [cell_based_building_assignment.md](cell_based_building_assignment.md) | Cells (`in.puma`, `in.county`, `in.city`); the probability table every method must produce; one random draw per building; fallbacks for cells with no probabilities; the check against utility customer counts; limits. |

## Ways to derive the cell probabilities

Pick by the territory data available.

| Territory data                                   | File                                                                                           | What it covers                                                                                                                                                                              |
| ------------------------------------------------ | ---------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Polygons published by the state or the utilities | [cell_probabilities_from_territory_polygons.md](cell_probabilities_from_territory_polygons.md) | Census blocks placed in polygons; land-area, housing-unit and gas-heated-home weights; blocks outside every polygon; checking polygons against a town list.                                 |
| Only a list of the utilities in each town        | [cell_probabilities_from_town_list.md](cell_probabilities_from_town_list.md)                   | Census blocks placed in towns; rules for towns with more than one utility; utilities and towns the list leaves out.                                                                         |
| Both                                             | The polygon file                                                                               | The town list checks the polygons and fills their gaps.                                                                                                                                     |
| Only the national HIFLD polygons                 | [cell_probabilities_from_hifld_polygons.md](cell_probabilities_from_hifld_polygons.md)         | The last resort. Same steps as the polygon file, plus the cleaning HIFLD needs (filter by utility name, merge duplicates, decide each overlap) and how its accuracy compares in New Jersey. |

A state with one electric and one gas utility needs none of this: every building gets that utility.

## Code

The state wrappers in `data/resstock/utility_assignment/` predate cells and draw from one set of probabilities per PUMA. How each one works is in `context/code/data/utility_assignment_resstock.md`. Which source and weight a project chose for its state belongs in that project's decision file. Each method file here lists the shared helpers it uses and what they need to support cells.

Figures are in `img/` and use New Jersey as the example.
