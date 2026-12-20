# 2026 NJ heat pump rates: ResStock utility assignment

How the 2026 New Jersey heat pump rates project gives every ResStock building an electric and a gas utility, and what the result looks like. The method is in [cell_based_building_assignment.md](../../../methods/data_prep/resstock/utility_assignment/cell_based_building_assignment.md) and [cell_probabilities_from_territory_polygons.md](../../../methods/data_prep/resstock/utility_assignment/cell_probabilities_from_territory_polygons.md). This file records only what New Jersey chose.

## Decision

| Choice                        | Value                                                                                                                                      |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| Territory source              | NJ Department of Environmental Protection (NJDEP) electric and gas territory polygons                                                      |
| Assignment                    | By cell: PUMA, county and city (`in.puma`, `in.county`, `in.city`)                                                                         |
| Electric weight               | Housing units per 2020 census block                                                                                                        |
| Gas weight                    | Homes heated with utility gas per block (ACS 2016–2020 table B25040 by block group, spread to blocks by housing units)                     |
| Geography vintages            | 2020 census blocks; 2010-definition PUMAs (TIGER 2019); 2019 Census places                                                                 |
| Municipal utilities and co-op | Kept as their own utilities: nine municipals and Sussex Rural Electric Cooperative                                                         |
| Blocks outside every polygon  | Left out. A cell's probabilities come from its covered blocks                                                                              |
| Blocks inside two polygons    | A territory with at least 90% of its area inside another takes every block they share. Any other overlap splits the block's weight equally |
| Draw                          | One per building in `bldg_id` order, seed 42. Gas only for buildings with `has_natgas_connection`                                          |
| ResStock release              | `res_2024_amy2018_2_sb`, upgrade 00 metadata                                                                                               |
| Code                          | `data/resstock/utility_assignment/assign_utility_nj.py`; config under `NJ` in `data/resstock/state_configs.yaml`                           |
| Output                        | `s3://data.sb/nrel/resstock/res_2024_amy2018_2_sb/metadata_utility/state=NJ/utility_assignment.parquet`. Written 2026-12-13 (see below)    |

## Territory source: NJDEP polygons

NJDEP publishes two layers in its `Utilities` map service:

| Fuel     | Layer                                  | URL                                                                           | Polygons |
| -------- | -------------------------------------- | ----------------------------------------------------------------------------- | -------- |
| Electric | 10, "Electric Utilities Territory Map" | `https://mapsdep.nj.gov/arcgis/rest/services/Features/Utilities/MapServer/10` | 51       |
| Gas      | 11, "Gas Utilities Territory Map"      | `https://mapsdep.nj.gov/arcgis/rest/services/Features/Utilities/MapServer/11` | 33       |

The first run fetches each layer and saves it as `njdep_electric_territories.parquet` and `njdep_gas_territories.parquet`, locally under `/ebs/data/gis/njdep/` and on S3 under `s3://data.sb/gis/utility_boundaries/`. Later runs read the saved copy, so the assignment does not change if NJDEP edits a layer. To take a new snapshot, delete both copies.

We chose these over the two alternatives:

- **HIFLD national polygons.** They are worse in every check we ran. 4.4% of New Jersey homes sit in two or more HIFLD electric polygons, against 0.2% for NJDEP. HIFLD's Sussex co-op polygon holds 62,700 homes for a utility with 11,700 customers. The numbers are in [cell_probabilities_from_hifld_polygons.md](../../../methods/data_prep/resstock/utility_assignment/cell_probabilities_from_hifld_polygons.md).
- **The Sustainable Jersey town list** ("Municipal Energy Use in New Jersey"). It cannot split the 68 towns that two electric utilities share, and it leaves out the municipal utilities and the co-op. We use it only to check the polygons.

### NJDEP labels to utilities

The `LABEL` field names the utility. Municipal polygons all have `LABEL = Municipal`, and `NAME` says which one (`Municipal- Butler` and so on). One municipal polygon has a blank `NAME`. The code identifies it by the Census place that contains it, which is Vineland, and stops if a blank polygon turns up anywhere else.

| Fuel     | NJDEP `LABEL`       | `std_name`                 |
| -------- | ------------------- | -------------------------- |
| Electric | `PSE&G`             | `pseg`                     |
| Electric | `JCP&L`             | `jcpl`                     |
| Electric | `ACE`               | `ace`                      |
| Electric | `Rockland Electric` | `reco`                     |
| Electric | `Cooperative`       | `sussex_rec`               |
| Electric | `Municipal`         | `<town>_muni`, from `NAME` |
| Gas      | `PSE&G`             | `pseg`                     |
| Gas      | `NJNG`              | `njng`                     |
| Gas      | `SJG`               | `sjg`                      |
| Gas      | `ETOWN`             | `etg`                      |

The maps are in `assign_utility_nj.py`. A label that is not in them stops the run. All 18 utilities are new records in `utils/utility_codes.py`. `reco` is Rockland Electric, the New Jersey subsidiary of Orange & Rockland (`or` in New York).

## Municipal utilities and the co-op

Each of the nine municipal utilities and Sussex Rural Electric Cooperative is its own `sb.electric_utility` value, as Connecticut's municipals are. Together they receive 254 of 14,802 buildings (1.7%).

We did not fold them into the investor-owned utility around them. A building in a municipal territory does not pay that utility's rates, and keeping the label lets a later step drop or remap those buildings. The project has no tariffs for these ten utilities, so the rate design runs must choose what to do with their buildings. Six of the municipals (Lavallette, Milltown, Park Ridge, Pemberton, Seaside Heights, South River) have no EIA-861 row for 2018, the year the checks use, so their buildings cannot be scaled to a 2018 customer count.

New Jersey has no municipal gas utility.

## Result

The run uses 158 cells in 73 PUMAs. `in.city` names 24 cities. Every cell that has buildings has census homes, so every building was drawn from its own cell's probabilities and no fallback was used. All 14,802 buildings have an electric utility. The 12,532 buildings with a gas connection have a gas utility, and the other 2,270 have none.

### Electric

"Homes in territory" is the 2020 housing units the polygons place in the utility. Customers are EIA-861 residential customers for 2018, the weather year of the release.

| `std_name`             | EIA-861 id | Homes in territory | EIA customers, 2018 | Homes vs customers | Buildings |
| ---------------------- | ---------- | ------------------ | ------------------- | ------------------ | --------- |
| `pseg`                 | 15477      | 2,078,811          | 1,948,034           | +6.7%              | 8,101     |
| `jcpl`                 | 9726       | 1,040,774          | 999,618             | +4.1%              | 4,138     |
| `ace`                  | 963        | 511,100            | 489,453             | +4.4%              | 2,058     |
| `reco`                 | 16213      | 65,938             | 64,235              | +2.7%              | 251       |
| `vineland_muni`        | 19856      | 17,746             | 21,723              | −18.3%             | 69        |
| `sussex_rec`           | 40299      | 9,722              | 11,672              | −16.7%             | 42        |
| `butler_muni`          | 2650       | 9,394              | 10,328              | −9.0%              | 45        |
| `south_river_muni`     | 17571      | 5,977              |                     |                    | 22        |
| `madison_muni`         | 11476      | 5,956              | 5,869               | +1.5%              | 22        |
| `park_ridge_muni`      | 14472      | 3,415              |                     |                    | 17        |
| `milltown_muni`        | 12608      | 2,707              |                     |                    | 8         |
| `seaside_heights_muni` | 16864      | 2,870              |                     |                    | 16        |
| `lavallette_muni`      | 10776      | 2,300              |                     |                    | 10        |
| `pemberton_muni`       | 14648      | 632                |                     |                    | 3         |

The six smallest municipals are missing from EIA-861 for 2012 to 2018, so they have no 2018 count. Their latest counts are South River 5,769, Park Ridge 3,399, Lavallette 2,393 and Pemberton 664 (all 2019), and Milltown 2,772 and Seaside Heights 2,203 (both 2011).

Housing units include vacant and seasonal homes, so the four large utilities run 3% to 7% above their customer counts. Statewide the polygons hold 3,757,341 homes against 3,550,932 customers (+5.8%). What matters is that the four are close to each other: their shares of homes are within half a percentage point of their shares of customers.

### Gas

"Gas-heated homes" is the gas weight. Customers are EIA-176 residential customers for 2018. The two counts measure different things, since a customer may use gas only for cooking or hot water, so compare the shares.

| `std_name` | EIA-176 operator id | Gas-heated homes in territory | Share | EIA customers, 2018 | Share | Buildings |
| ---------- | ------------------- | ----------------------------- | ----- | ------------------- | ----- | --------- |
| `pseg`     | `17611456NJ`        | 1,464,707                     | 60.1% | 1,681,298           | 59.7% | 7,344     |
| `njng`     | `17610087NJ`        | 429,552                       | 17.6% | 504,967             | 17.9% | 2,229     |
| `sjg`      | `17612684NJ`        | 292,272                       | 12.0% | 361,428             | 12.8% | 1,643     |
| `etg`      | `17672173NJ`        | 249,343                       | 10.2% | 268,721             | 9.5%  | 1,316     |

PUDL's EIA-176 tables carry no company names. The four operator ids were matched on their 2018 residential customer counts.

### Coverage of the polygons

| Measure                                      | Electric            | Gas                            |
| -------------------------------------------- | ------------------- | ------------------------------ |
| Weight outside every polygon (left out)      | 3,888 homes (0.10%) | 1,806 gas-heated homes (0.07%) |
| Weight given to a territory inside another   | 5,170 homes (0.14%) | 0                              |
| Weight inside two polygons and split equally | 3,232 homes (0.09%) | 0                              |

### Blocks inside two polygons

8,402 homes (0.22%) sit inside two electric polygons. Every case is a municipal utility or the co-op drawn on top of an investor-owned utility whose polygon has no hole for it. No two large utilities overlap, and no gas polygons overlap.

| Small polygon   | Inside   | Share of its area inside | Its homes also in the other polygon |
| --------------- | -------- | ------------------------ | ----------------------------------- |
| Seaside Heights | JCP&L    | 93.6%                    | 2,870 of 2,870                      |
| Lavallette      | JCP&L    | 93.0%                    | 2,300 of 2,300                      |
| Butler          | Rockland | 22.7%                    | 807 of 10,470                       |
| Butler          | JCP&L    | 3.5%                     | 1,344 of 10,470                     |
| Sussex co-op    | JCP&L    | 3.0%                     | 1,081 of 10,262                     |

A territory with at least 90% of its area inside another takes every block the two share. That applies to Lavallette and Seaside Heights. With an equal split they would get half their homes: 1,150 for Lavallette, which had 2,393 customers in 2019, and 1,435 for Seaside Heights, which had 2,203 in 2011. Neither is strictly inside JCP&L, because about 7% of each polygon is shoreline that the JCP&L polygon stops short of. That is why the threshold is 90% and not 100%.

Butler and the Sussex co-op overlap their neighbors only in part, so their shared blocks are still split equally.

We considered three other rules:

| Rule                                               | Result                                                                                                                     |
| -------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| Split every overlap equally                        | Lavallette and Seaside Heights get half their homes. 13 buildings differ from the chosen rule                              |
| The polygon covering more of the block's area wins | Decides nothing for 5,844 of the 8,402 homes, where both polygons cover the whole block                                    |
| The smaller territory wins every overlap           | Also gives Butler and the Sussex co-op their shared blocks, which matches their customer counts better. 8 buildings differ |

We kept the 90% rule because it overrides the split only where the geometry shows one territory inside another.

### Blocks outside every polygon

The uncovered homes are nearly all on barrier islands and waterfronts, where the drawn coastline stops short of the homes. Filling them from the town list instead of leaving them out changes the electric utility of 3 buildings and the gas utility of none, so we left the town list out of the pipeline.

295 blocks holding 874 homes have an internal point outside every PUMA polygon, because the PUMA boundaries the pipeline uses are clipped to the shoreline. Each takes the nearest PUMA.

### Energy use against EIA

The reports2 notebook `reports/templates/data_prep/investigate_resstock.qmd` compares each utility's ResStock energy use with EIA. For the `_sb` release in 2018, with electricity net of rooftop solar:

| Utility | ResStock customers vs EIA | Electricity vs EIA, scaled to the utility's EIA customers | The same gap as a share of state electricity |
| ------- | ------------------------- | --------------------------------------------------------- | -------------------------------------------- |
| `pseg`  | +4.9%                     | +10.8%                                                    | +5.2%                                        |
| `jcpl`  | +4.4%                     | −3.3%                                                     | −1.1%                                        |
| `ace`   | +6.1%                     | −0.2%                                                     | 0.0%                                         |
| `reco`  | −1.4%                     | −13.9%                                                    | −0.3%                                        |

| Utility | Gas vs EIA, unscaled | The same gap as a share of state gas |
| ------- | -------------------- | ------------------------------------ |
| `pseg`  | −4.5%                | −2.8%                                |
| `njng`  | +1.3%                | +0.2%                                |
| `sjg`   | +13.1%               | +1.4%                                |
| `etg`   | +12.2%               | +1.1%                                |

PSE&G's customer count is in line with the other utilities, so its electricity gap is not an assignment error. ResStock's PSE&G homes use more electricity per home than PSE&G reports. We tested drawing on building type as well as cell, and it moved these gaps by less than two percentage points, so the assignment does not use it.

## Open questions

- **Municipal and co-op buildings in the rate design runs.** 254 buildings carry a utility the project has no tariff for. For now they are left out of the runs: the ten utilities are on NJ's `excluded_electric_utilities` list with JCP&L, ACE and RECO (see [pseg_residential_charges.md](../tariffs/pseg_residential_charges.md#electric-utilities-that-are-not-modeled)). Mapping them to the neighboring investor-owned utility is still open.
- **Butler and the Sussex co-op still share blocks.** Their polygons overlap a neighbor only in part, so those blocks are split. Butler gets 9,394 homes against 10,328 customers, and the Sussex co-op 9,722 against 11,672. Giving every shared block to the smaller territory would raise them to 10,470 and 10,262 and move 8 more buildings.
- **Vineland and Sussex polygons look small.** The Vineland polygon holds 17,746 homes against 21,723 EIA customers, and the Sussex co-op polygon 9,722 against 11,672. Both utilities may serve homes that NJDEP draws inside Atlantic City Electric or JCP&L.
- **Polygons and the town list disagree in a few towns.** NJDEP places 0.96% of homes in an electric utility that is not on their town's list, and 2.09% of homes (78,611) for gas. The largest gas cases are Woodbridge (38,137 homes) and Hillside (7,844). The list gives both to PSE&G and South Jersey Gas, and NJDEP gives both to Elizabethtown Gas. The mismatched towns sit next to each other in alphabetical order (High Bridge, Highland Park, Highlands, Hillside, Hopatcong; Wood-Ridge, Woodbridge, Woodland Park), which suggests shifted rows in the town list, not wrong polygons. We have not confirmed that against tariffs.
- **Elizabethtown Gas has 24% more ResStock dwellings than EIA meters**, against 10% to 15% for the other three gas utilities. We do not know why. If the town list is right about Woodbridge and Hillside, its polygon is too large.

## Running it and the output

Assignment runs as step 2b of the ResStock pipeline (`data/resstock/main.py`), which writes `metadata_utility/state=NJ/utility_assignment.parquet` locally and uploads it to S3. It can also be run alone, reading and writing S3:

```bash
uv run python -m data.resstock.utility_assignment.assign_utility --state NJ
```

Both need `CENSUS_API_KEY` in the project `.env` for the ACS gas-heated homes.

The assignment was written on 2026-12-13 (manifest run `20261213T214926Z-5ba86acf`) by running step 2b alone on the `_sb` release built on 2026-12-10. The file is on S3 at the path in the Decision table and on EBS at `/ebs/data/nrel/resstock/res_2024_amy2018_2_sb/metadata_utility/state=NJ/utility_assignment.parquet`, and the two copies are identical. The building counts in the Result section are the counts in that file. The same run put the two NJDEP snapshots in `s3://data.sb/gis/utility_boundaries/` and the NJ PUMA shapefile in `s3://data.sb/gis/pumas/state=NJ/`. The pipeline's real-world checks on the release with the assignment in place give 63 ok, 2 warnings and 14 skipped. Neither warning concerns the assignment (statewide propane share and 2010+ year-built share against ACS), and every per-utility electric and gas check passes. Twelve of the skipped checks are the six small municipals with no 2018 EIA-861 row.
