# Cell probabilities from a town list

One way to derive the probability table that [cell_based_building_assignment.md](cell_based_building_assignment.md) needs: take a list of the utilities that serve each town, and count the homes in each town by cell. Use it when a state has no territory polygons, or has polygons too rough to trust. When good polygons exist, use [cell_probabilities_from_territory_polygons.md](cell_probabilities_from_territory_polygons.md), and keep the town list as a check on them.

The figure uses New Jersey as the example.

## What a town list says and what it cannot say

A **town list** says which utilities serve each town. It usually comes from the utilities themselves (tariff sheets, or usage they report by town), so it is reliable about which utilities are present. It cannot say where the line runs inside a town that two utilities share.

![The example PUMA drawn twice. On the left, a town list colors six towns for Atlantic City Electric and hatches Vineland as served by two utilities. On the right, territory polygons show the municipal utility covering most of Vineland but not all of it](img/02_town_list_vs_polygons.png)

How much that matters depends on how many homes are in shared towns. In New Jersey's list, 68 of 564 towns have two electric utilities, and they hold 13% of the state's homes. For gas, 33 towns hold 11%.

## What you need

| Data                                                | Granularity               | Job                                                        |
| --------------------------------------------------- | ------------------------- | ---------------------------------------------------------- |
| Town list, electric and gas                         | Town                      | Says which utilities serve each town                       |
| Town boundaries                                     | Town                      | Gives each block its town                                  |
| Census blocks with housing units                    | Block (a few dozen homes) | Says how many homes are at each point; the electric weight |
| ACS heating fuel by block group                     | Block group               | Gives gas-heated homes per block; the gas weight           |
| Census place boundaries                             | Place                     | Gives each block its cell (see the cell-based file)        |
| Customers or usage by town and utility, if reported | Town                      | Splits a shared town between its utilities                 |

Blocks are still needed. A town can cross a cell line, and a cell usually holds many towns, so homes have to be counted at a level that fits inside both.

## Steps

1. **Place every census block** in its cell and its town, by the block's internal point.
2. **Give each town a share for each utility.** A town with one utility gives that utility a share of 1. A town with more than one needs a rule, described below.
3. **Add up the weight.** Each block's weight goes to utilities in its town's shares. The weight is the block's housing units for electric, or its gas-heated homes for gas, as in the polygon file.
4. **Turn sums into probabilities.** Divide by the cell's total:

   $$
   P(u \mid c) = \frac{\sum_{b \in c} w_b \cdot s_{t(b), u}}{\sum_{b \in c} w_b}
   $$

   where $w_b$ is the weight of block $b$, $t(b)$ is the block's town, and $s_{t, u}$ is the share of town $t$ given to utility $u$.

The polygon method is the same formula with a share of 0 or 1 for every block.

## Towns with more than one utility

The list does not say how a shared town divides, so the split is an assumption. Use the first rule the data supports, and state which one was used:

1. **Reported customers or usage.** If utilities report customers or usage by town, split the town in those proportions.
2. **Rough polygons.** If polygons exist but are not trusted statewide, such as HIFLD, use them inside shared towns only: split the town by the homes its blocks have in each listed utility's polygon. See [cell_probabilities_from_hifld_polygons.md](cell_probabilities_from_hifld_polygons.md).
3. **Even split.** Each utility on the town's list gets an equal share.
4. **Largest utility takes all.** Use this only when one utility is known to serve nearly the whole town.

Except with polygons, no rule says which homes in the town belong to which utility. Every block in a shared town gets the same shares, so the split is right in total at best.

## Utilities and towns the list leaves out

- **Utilities that did not report.** Municipal utilities and co-ops are often missing from a list built from investor-owned utility data. Add them from another source, or their customers go to a neighbor.
- **Towns with no entry.** A town without a utility on the list needs one looked up. Do not let its blocks drop out silently, because the cell's probabilities would then rest on its other towns.
- **Towns with no gas service.** A gas list may name the franchise holder for a town that has no mains. The gas-heated weight handles this: such a town has few gas-heated homes, so it adds little weight.

## Limits

- **Shared towns are guesses.** The larger the share of homes in shared towns, the weaker this method is. The customer-count check in the cell-based file will show whether the totals are right, but not whether the right homes were assigned.
- **A list has a date.** Territory changes slowly, but mergers rename utilities. Map the list's names to current utility codes before using it.
- **Town names need matching.** Lists use local names, and two towns in different counties can share one. Match on county and town together.

## Code

Not implemented. No state uses this method yet, and the shared helpers in `utils/data_prep/resstock/utility_assignment/utils.py` have no town-list path. It would reuse the block loading and gas-heated-homes helpers listed in the polygon file, with a join from block to town in place of the polygon overlay.

## Figure data

The figure uses the Sustainable Jersey town list for 2023, NJDEP electric territory polygons and PUMA 02400 (Cumberland County south, with Vineland and Millville).
