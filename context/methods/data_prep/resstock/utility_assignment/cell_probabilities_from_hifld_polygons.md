# Cell probabilities from HIFLD polygons

A fallback way to derive the probability table that [cell_based_building_assignment.md](cell_based_building_assignment.md) needs. HIFLD (Homeland Infrastructure Foundation-Level Data) is a national set of utility territory polygons, so every state has it. It is also the least accurate territory source we use. Use it when a state publishes no polygons of its own.

The steps are the ones in [cell_probabilities_from_territory_polygons.md](cell_probabilities_from_territory_polygons.md). This file covers only what HIFLD changes: the extra cleaning it needs, and how far to trust the result.

## What HIFLD is

Two national layers, one polygon per utility:

- **Electric Retail Service Territories**
- **Natural Gas Local Distribution Company Service Territories**

Both are loaded whole by `load_national_hifld` and cached on S3. The gas layer is read from an archived copy.

## Where it ranks

| Territory data a state has         | Use                                                                                 |
| ---------------------------------- | ----------------------------------------------------------------------------------- |
| State-published polygons           | The polygon method. HIFLD is not needed.                                            |
| A town list, and no state polygons | The town-list method, with HIFLD only to split the towns that two utilities share.  |
| Neither                            | HIFLD alone, with the cleaning below and the customer-count check on every utility. |

A town list beats HIFLD where the list is unambiguous, because it comes from the utilities. HIFLD beats a town list only inside a shared town, where the list says nothing about how the homes divide.

## How good it is: New Jersey

New Jersey has state-published polygons (NJDEP), HIFLD and a town list, so the three can be compared. The town list is the reference in towns it gives to one utility.

| Measure, as a share of homes                       | Electric, state polygons | Electric, HIFLD | Gas, state polygons | Gas, HIFLD |
| -------------------------------------------------- | ------------------------ | --------------- | ------------------- | ---------- |
| Inside two or more utilities' polygons             | 0.2%                     | 4.4%            | 0%                  | 0%         |
| Outside every polygon                              | 0.1%                     | 0.6%            | 0.1%                | 1.7%       |
| In one-utility towns: polygon agrees with the list | 99.0%                    | 95.9%           | 98.9%               | 96.2%      |

HIFLD is right for most homes of the large utilities. Its errors pile up in the small ones:

- **Sussex Rural Electric Cooperative.** Its HIFLD polygon holds 62,700 homes. It reports 11,700 residential customers. Nearly all of the polygon also lies inside JCP&L's.
- **Rockland Electric.** HIFLD has two features for one company, the New York parent and the New Jersey subsidiary. They overlap for 53,800 homes.
- **Municipal utilities.** Their HIFLD polygons hold about the right number of homes (51,200, against 52,100 in the state polygons). But 45,200 of those homes are also inside an investor-owned utility's polygon, because the large polygons are not cut out around the municipal ones.

## What HIFLD changes in the polygon method

1. **Filter by utility name, not by state.** HIFLD files a multi-state utility under one state. Filtering Maryland by its `STATE` attribute dropped Pepco (filed under DC), Potomac Edison (PA) and Delmarva (DE), and left about 40% of the state's customers. Load the national layer and keep the features whose name maps to one of the state's utilities in `utils/utility_codes.py`.
2. **Merge features that are one utility.** A parent and a subsidiary, or an old and a new name, must map to the same utility code before the overlay. Otherwise their overlap is split between them as if they were two utilities.
3. **Decide each overlap by hand.** The polygon method splits a block's weight equally among overlapping polygons. With HIFLD that is wrong in both directions. An equal split halves a municipal utility that sits inside a large utility's polygon. Giving the block to the smaller utility fixes the municipal, and would make Sussex five times too large. List the overlapping pairs with their home counts, and choose a rule for each pair that brings the smaller utility close to its reported customers.
4. **Expect larger gaps, mostly for gas.** Use the rules in "Blocks outside every polygon" in the polygon file. A whole PUMA with no gas polygon takes the probabilities of the nearest PUMA that has them.
5. **Look for utilities with no polygon.** `filter_hifld_for_state` logs every utility in `utils/utility_codes.py` that matched no feature. Its customers go to a neighbor unless a polygon is found elsewhere.
6. **Weight by homes.** HIFLD's rough lines make the land-area weight worse, because a large rural polygon drawn too generously adds area faster than homes.

## Checks to run

- **Customer counts, for every utility.** Compare the homes placed in each utility with EIA-861 and EIA-176 customers, as in the cell-based file. With HIFLD, read the small utilities one by one. A statewide total hides them.
- **The town list, if there is one.** In one-utility towns, the share of homes HIFLD gives to the listed utility should be in the high 90s. Towns where it is not show which lines are wrong.

## Limits

- **Unknown vintage and source for each line.** HIFLD compiles territories from many sources and does not say how each line was drawn, so an error cannot be traced.
- **Cleaning is manual and state-specific.** The overlap rules for one state do not carry to the next. Record them in the project's decision file.
- **A passing customer count does not prove the lines.** Two errors can cancel in a utility's total.

## Code

| Step                                | Function                                                            |
| ----------------------------------- | ------------------------------------------------------------------- |
| Load the national layer             | `load_national_hifld`, `fetch_national_hifld`                       |
| Keep and rename a state's utilities | `filter_hifld_for_state`, `hifld_names` in `utils/utility_codes.py` |
| Fill PUMAs with no polygon          | `fill_missing_puma_probabilities`                                   |

The Maryland and Connecticut wrappers use HIFLD today, keyed on PUMA. Their implementation notes are in `context/code/data/utility_assignment_resstock.md`. Rules for individual overlapping pairs are not in the shared helpers.
