# Assigning ResStock buildings to utilities by cell

How every ResStock `bldg_id` gets an electric and a gas utility, given a table of probabilities for each cell. This part is the same in every state. Where the probabilities come from depends on the territory data a state has, and each way of deriving them has its own file, listed in [README.md](README.md).

The figures use New Jersey as the example. The method does not depend on anything specific to that state.

## The problem: a building knows its cell, not its utility

ResStock does not say where a building is. It gives three coarse location columns:

| Column      | What it holds                                                                                                                                         |
| ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `in.puma`   | The Census PUMA (Public Use Microdata Area). Every building has one. A PUMA holds at least 100,000 people, so it usually spans many towns.            |
| `in.county` | The county. Every building has one. It splits the few PUMAs that cross a county line.                                                                 |
| `in.city`   | The Census place, by name, for buildings in the state's larger cities. Every other building has "In another census Place" or "Not in a census Place". |

We call each combination of the three values that occurs a **cell**. A cell is the finest location we can give a building. ResStock has no tract, ZIP code or coordinates. The `in.weather_file_latitude` and `in.weather_file_longitude` columns locate the weather station, not the home.

A cell is still much coarser than a town, and utility territory lines often run through it.

![Three maps of New Jersey: 564 towns, 73 PUMAs, and electric utility territories with PUMA lines drawn over them. One PUMA in the south is outlined as the example](img/01_three_geographies.png)

We cannot look up a building's utility, because we do not know where in its cell the building is. What we can work out is the share of the cell's homes that each utility serves. That share becomes the probability that a building in the cell belongs to that utility, and each building draws its utility from those probabilities.

## Cells: one set of probabilities for each PUMA, county and city

The probability is conditional on everything ResStock tells us about a building's location:

$$
P(u \mid c), \quad c = (\text{PUMA}, \text{county}, \text{city})
$$

where $u$ is a utility and $c$ is a cell.

The example PUMA has one county and three cells. The city of Vineland runs its own municipal electric utility, and the rest of the PUMA is served by Atlantic City Electric.

![Left, a map of the example PUMA shaded by its three cells: Vineland, other census places such as Millville, and land outside any place, with the municipal utility's territory outlined inside Vineland. Right, four bars. The whole PUMA is 42 percent municipal. The Vineland cell is 76 percent municipal. The other two cells are 100 percent Atlantic City Electric](img/03_cells_conditional_probabilities.png)

With one set of probabilities for the whole PUMA, every building would have a 42% chance of drawing the municipal utility, including the 81 buildings that ResStock says are not in Vineland. With cells, those buildings cannot draw it, and the 94 buildings in Vineland draw it 76% of the time.

### How much cells help

Cells help most where a named city has its own utility, or sits on one side of a territory line. They help little in a PUMA where the line runs through open country or through the middle of a city.

In New Jersey, the three columns make 158 cells out of 73 PUMAs. Taking the territory polygons as the truth, the chance that a home draws a utility other than its own falls from 11.4% with PUMA alone to 9.2% with cells. The share of homes in a cell served almost entirely (99% or more) by one utility rises from 62% to 69%. County added nothing there, because only two PUMAs cross a county line. It costs nothing to keep, and it matters more in states where PUMAs span several counties and territory lines follow county lines.

Cells do not change a utility's expected statewide total. They change which buildings make up that total.

## The probability table

The assignment needs one input: a table with a probability for every cell and utility pair. Any method of deriving it must meet the same contract:

- **One table for electric and one for gas.** Each has the three cell columns, a utility and a probability.
- **Probabilities in a cell sum to 1.**
- **A probability is a share of homes.** For electric, it is the share of the cell's homes that the utility serves. For gas, it is the share of the cell's gas customers.
- **Every cell that has buildings has a row.** A cell without one uses the fallback below.

How to derive the table depends on the territory data available:

| Territory data                       | Method                                                                                         |
| ------------------------------------ | ---------------------------------------------------------------------------------------------- |
| Territory polygons                   | [cell_probabilities_from_territory_polygons.md](cell_probabilities_from_territory_polygons.md) |
| A list of the utilities in each town | [cell_probabilities_from_town_list.md](cell_probabilities_from_town_list.md)                   |
| HIFLD national polygons only         | [cell_probabilities_from_hifld_polygons.md](cell_probabilities_from_hifld_polygons.md)         |

### Putting other data into cells

Both methods count homes by census block, so each block needs the same three values a building has:

- **PUMA and county** come from where the block is. Use the block's internal point.
- **City** comes from Census place boundaries. A block inside a place that ResStock names gets that name. A block inside any other place gets "In another census Place". A block outside every place gets "Not in a census Place".

The names must be written the way ResStock writes them (for example `NJ, Vineland`), and the place boundaries must be the vintage ResStock used. Check both by comparing the cells: every cell with buildings should have census homes, and each cell's share of buildings should be close to its share of homes. For the 2024 release in New Jersey, 2019 Census places passed that check, with a correlation of 0.99 between the two sets of shares.

This step needs only the list of city names from ResStock, so the probability table can be built from geography alone.

## From probabilities to buildings

Every building in a cell gets the same probabilities, and one random draw each, in `bldg_id` order with a fixed seed so that a rerun gives the same assignment.

![The example PUMA's 175 buildings as squares, grouped by cell and colored by the utility each one drew. Of 94 buildings in Vineland, 74 drew the municipal utility. All 81 buildings in the other two cells drew Atlantic City Electric](img/05_sampling_by_cell.png)

The number of buildings a utility is expected to receive from a cell is the cell's building count times the probability. The draw lands near that number, not on it. Two things follow:

- **Small counts are noisy.** In this release one building stands for about 250 homes. A utility with 5% of the homes in a 20-building cell expects one building, and draws none about one time in three.
- **Electric and gas are drawn separately.** Gas is drawn only for buildings that have a gas connection. Every such building uses the same gas probabilities, whether or not it heats with gas.

## Cells with no probabilities

A cell can have buildings but no row in the table, for example when its name does not match or the territory data does not cover it. Use the first level that has probabilities:

1. The cell: PUMA, county and city.
2. The cell's PUMA and county.
3. The cell's PUMA.
4. The nearest PUMA that has probabilities.

Report how many buildings were drawn at each level. In New Jersey every building was drawn at the first.

## Checking the result against customer counts

Customer counts are not an input. They are the test of whether the probabilities were good.

For each utility, add up the homes the probabilities place in it across all cells, and compare that with the residential customers the utility reports (EIA-861 for electric, EIA-176 for gas):

$$
H_u = \sum_{c} H_c \cdot P(u \mid c)
$$

where $H_c$ is the number of homes in cell $c$.

A large gap means one of three things:

- **The weight is wrong.** Counting land in place of homes over-counts utilities with rural territory. The polygon file shows an example.
- **The territory data is wrong.** A polygon that is too big, a duplicated utility, or a utility filed under another state shows up as one utility far over and its neighbor far under.
- **The counts are not comparable.** Housing units include vacant and seasonal homes, and customers are meters, so expect differences of a few percent even when everything is right.

The same comparison is the fairest way to choose between two territory sources, or between two methods: run both and keep the one that lands closer. If utilities report customers or usage by town, the check can be run town by town, which points to the exact places where the territory data and the utilities disagree.

This check cannot tell cells from PUMAs. $H_u$ is the total number of homes the territory data gives to utility $u$, however those homes are grouped. The case for cells rests on the comparison in "How much cells help", not on this one.

We do not rescale the probabilities to force a match. Each scenario run later scales the building weights in a utility by one uniform factor so that they sum to its customer count (`utils/pre/rev_requirement/README.md`), so a gap of a few percent here does not carry into bills. A gap of tens of percent does matter, because it means the wrong buildings are in the utility, and a uniform factor cannot fix that.

After the draw, compare each utility's ResStock energy use with EIA as well. The notebook `reports/templates/data_prep/investigate_resstock.qmd` in the reports2 repo does this for electricity and gas.

## Limits

- **Every building in a cell gets the same odds.** If one utility serves a cell's dense center and another its rural edge, apartments and farmhouses are still drawn from the same probabilities. Utility totals come out right, but the mix of building types within each utility can be off.
- **Most buildings are in a catch-all cell.** `in.city` names only the larger cities. In New Jersey it names 24, which hold 22% of buildings. "In another census Place" lumps together every unnamed place in the PUMA, so a small town with its own utility still shares odds with its neighbors.
- **A Census place is not always a town.** Town lists and territory lines follow municipal boundaries. `in.city` follows Census places, which match incorporated cities but leave much of a state's land outside any place.
- **Place boundaries have a vintage.** The check in "Putting other data into cells" has to be rerun for each new state and release. In New Jersey it has been run for housing units, not for gas-heated homes.
- **Block and PUMA vintages can differ.** ResStock uses 2010 PUMAs and the block counts are from 2020. Placing blocks by their internal point makes the two compatible without a crosswalk.

## Code

The cell-keyed helpers are in `utils/data_prep/resstock/utility_assignment/utils.py`, next to the older helpers that key on PUMA alone (`puma_id`).

| Step                                    | Function                                                         |
| --------------------------------------- | ---------------------------------------------------------------- |
| A building's cell                       | `select_cell_metadata` in `data/resstock/utils.py`               |
| A census block's cell                   | `load_census_places`, `resstock_named_cities`, `add_block_cells` |
| Probabilities and fallback              | `calculate_cell_utility_probabilities`                           |
| Draw per building                       | `sample_utility_per_cell`                                        |
| Fallback levels, expected against drawn | `print_cell_assignment_summary`                                  |
| Check against customer counts           | `data/resstock/validations/real_world_checks.py`                 |

The code stops at the third fallback level. A cell with no probabilities even in its whole PUMA raises an error; borrowing from the nearest PUMA is not implemented.

Each state has a thin wrapper in `data/resstock/utility_assignment/assign_utility_<state>.py` that picks the territory source and the weights. New Jersey's draws by cell. The New York, Maryland and Connecticut wrappers predate cells and draw by PUMA.

## Figure data

The figures use NJDEP electric territory polygons, 2020 census blocks, 2010-definition PUMAs, 2019 Census place boundaries and the 175 ResStock buildings in PUMA 02400 (Cumberland County south, with Vineland and Millville). The draw in the third figure uses seed 42.
