# Cell probabilities from territory polygons

One way to derive the probability table that [cell_based_building_assignment.md](cell_based_building_assignment.md) needs: overlay utility territory polygons on census blocks, and count the homes each utility serves in each cell. Use it when a state has territory polygons good enough to trust. The other way, for a state with only a list of the utilities in each town, is [cell_probabilities_from_town_list.md](cell_probabilities_from_town_list.md).

The figures use New Jersey as the example.

## What you need

| Data                                 | Granularity               | Job                                                         |
| ------------------------------------ | ------------------------- | ----------------------------------------------------------- |
| Territory polygons, electric and gas | Sub-town                  | Says which utility serves each point                        |
| Census blocks with housing units     | Block (a few dozen homes) | Says how many homes are at each point; the electric weight  |
| ACS heating fuel by block group      | Block group               | Gives gas-heated homes per block; the gas weight            |
| Census place boundaries              | Place                     | Gives each block its cell (see the cell-based file)         |
| A town list, if there is one         | Town                      | Checks the polygons and fills their gaps; not needed to run |

This file assumes polygons a state agency or the utilities published. If the only polygons are the national HIFLD layers, read [cell_probabilities_from_hifld_polygons.md](cell_probabilities_from_hifld_polygons.md) as well: the steps are the same, but HIFLD needs more cleaning and more checking.

Territory polygons draw the line between utilities, so they can split a town. Their weakness is accuracy: many were traced from small paper maps, and a line that is a few hundred meters off moves real homes to the wrong utility.

## Steps

1. **Place every census block.** Each block goes whole, by its internal point, into the one cell and the one utility polygon that contain that point.
2. **Add up the weight.** For each cell and utility pair, sum the weight of the blocks placed in both. The weight is the block's housing units for electric, or its gas-heated homes for gas.
3. **Turn sums into probabilities.** Divide each sum by the cell's total:

   $$
   P(u \mid c) = \frac{\sum_{b \in c \cap u} w_b}{\sum_{b \in c} w_b}
   $$

   where $w_b$ is the weight of block $b$, $c$ is a cell and $u$ is a utility.

## Choosing the weight: land area or homes

The simplest version skips the blocks and uses land area: the probability is the share of the cell's area inside each utility's polygon. That is correct only if homes are spread evenly, which they rarely are.

![The example PUMA measured two ways. By land area, the municipal utility has 8 percent. By housing units, shown as one dot per census block, it has 42 percent](img/04_area_vs_homes_overlap.png)

In the example PUMA, the municipal utility covers 8% of the land but serves 42% of the homes, because its territory is the dense part of a city and the rest of the PUMA is farmland and marsh. Area weighting would give it about a fifth of the buildings it should have. The figure shows the whole PUMA to keep the picture simple. The same choice applies inside each cell.

| Weight                     | Needs                                      | Use for                              | Fails when                                               |
| -------------------------- | ------------------------------------------ | ------------------------------------ | -------------------------------------------------------- |
| Land area                  | Polygons only                              | A first pass, or dense uniform areas | Homes are unevenly spread: rural land is over-counted    |
| Housing units per block    | Polygons and decennial census blocks       | Electric                             | Many homes are vacant or seasonal                        |
| Gas-heated homes per block | Polygons, blocks and ACS heating fuel data | Gas                                  | Many gas customers use gas only for cooking or hot water |

Gas needs its own weight because a gas utility's franchise area is much larger than the area its mains reach. Counting gas-heated homes puts the weight where the mains are. ACS reports gas-heated homes by block group, so each block group's count is spread over its blocks in proportion to their housing units.

The customer-count check in the cell-based file shows how much the weight matters. Statewide in New Jersey, area weighting misses the four large electric utilities' reported customers by −5% to +39%. Home weighting is within about 1% for all four.

![Bar chart of the difference between homes placed in each utility and its reported customers. Land-area weighting is off by minus 5 to plus 39 percent. Home weighting is within about 1 percent for all four utilities](img/06_customer_count_check.png)

## Blocks outside every polygon

Census blocks cover the whole state. Hand-drawn territory polygons may not, so some blocks fall outside all of them. Handle such a block with the first rule that applies:

1. **Use the town list.** If the block's town has one utility on the list, the block goes to that utility.
2. **Leave the block out.** The cell's probabilities then come from its covered blocks, which assumes the uncovered homes divide the same way.
3. **Borrow from a neighbor.** If a whole cell or PUMA has no covered blocks, the assignment falls back to a wider area. See "Cells with no probabilities" in the cell-based file.

Report how many homes each rule handled. A gap of more than a percent or two of a cell's homes is worth looking at on a map before accepting.

In New Jersey the gap is small: 0.1% of homes (3,888 of 3.76 million) are outside every electric polygon, nearly all on barrier islands and waterfronts where the drawn coastline stops short of the homes. All but 3 of those homes are in towns with one utility on the list, so the first rule assigns them. The gas polygons leave the same blocks out. The largest gap in any one cell is a single 696-home waterfront block, 24% of a small Jersey City cell.

## Blocks inside more than one polygon

A home has one utility, so a block inside two polygons means one of them is drawn wrong. Handle such a block with the first rule that applies:

1. **One territory lies inside the other.** When at least 90% of a territory's area is inside another utility's territory, the inner utility takes every block the two share. This is a utility drawn on top of the one around it, most often a municipal utility whose town was never cut out of the surrounding polygon.
2. **Any other overlap.** The block's weight is split equally among the utilities that contain it.

The threshold is below 100% because the two outlines rarely match where they should, for example at a shoreline. Two territories that each lie 90% inside the other are near copies of each other, not one inside the other, so the second rule applies to them.

Report how many homes each rule handled. Heavy overlap is a sign of bad territory data, not something to average away.

In New Jersey, 8,402 homes (0.22%) are inside two electric polygons, and every case is a municipal utility or co-op drawn over an investor-owned utility. Two municipal polygons are 93% and 94% inside the surrounding utility. With an equal split they would get half their homes, about half their reported customers. The first rule gives them all 5,170. The other 3,232 homes are in partial overlaps and are split.

Giving the block to whichever polygon covers more of the block's own area does not work for a territory inside another: both polygons cover the whole block.

## Checking polygons against a town list

When a state has both, use the polygons to do the assignment and the town list to check them:

- In a town the list gives to one utility, the polygons should put nearly all of the town's homes in that utility. A town where they do not is a boundary error or a gap in the list, and is worth looking up.
- In a town the list gives to two utilities, only the polygons can say how the homes divide.
- A town list often leaves out utilities that did not report, such as municipal utilities and co-ops. Polygons that show them are then the only source for those territories.

## Limits

- **A block is placed whole.** A block that straddles a territory line goes entirely to the utility that contains its internal point. Blocks are small, so this matters little.
- **A partial overlap is split equally.** The 90% rule settles only the case of one territory inside another. Where two territories overlap along an edge, the split is a guess, and the customer-count check is the way to see whether it was a good one.
- **A polygon can be wrong without leaving a gap.** A territory drawn too small or too large still covers every block. Only the customer-count check or a town list will show it.

## Code

The helpers are in `utils/data_prep/resstock/utility_assignment/utils.py`.

| Step                                          | Function                                                                  |
| --------------------------------------------- | ------------------------------------------------------------------------- |
| Load and save a state agency's polygon layer  | `load_arcgis_territories`                                                 |
| Load PUMAs, places and census blocks          | `load_pumas`, `load_census_places`, `load_census_blocks`                  |
| Gas-heated homes per block                    | `fetch_acs_gas_heated_homes_by_block_group`, `add_block_gas_heated_homes` |
| Give each block its cell                      | `add_block_cells`                                                         |
| Cut a territory out of the one it lies inside | `carve_out_contained_territories`                                         |
| Steps 1 and 2: weight by cell and utility     | `calculate_cell_utility_weights`                                          |
| Step 3: probabilities                         | `calculate_cell_utility_probabilities`                                    |

`calculate_cell_utility_weights` leaves out blocks outside every polygon (the second rule under "Blocks outside every polygon"), applies both overlap rules, and prints each cut and how much weight was left out or split. The 90% threshold is `CONTAINED_TERRITORY_MIN_AREA_SHARE`. Checking polygons against a town list, and filling polygon gaps from it, are not in the shared helpers.

`calculate_puma_utility_overlap` (land area) and `calculate_puma_utility_housing_overlap` (homes) do the same job keyed on PUMA alone, for the wrappers that predate cells.

## Figure data

The figures use NJDEP electric territory polygons, 2020 census blocks, 2010-definition PUMAs, PUMA 02400 (Cumberland County south, with Vineland and Millville) and EIA-861 residential customer counts for 2024.
