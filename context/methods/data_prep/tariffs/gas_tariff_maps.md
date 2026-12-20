# Gas tariff maps: which gas tariff bills each building

A gas tariff map is a CSV with one row per building and the key of the gas tariff that bills it. One script, `utils/data_prep/tariffs/mappers/gas_tariff_mapper.py`, writes the maps for every state.

This document gives the rules that apply to every state. A project's own keys and building counts go in its decision doc under `context/decisions/`. How the tariffs themselves are fetched is in [gas_tariff_fetch.md](gas_tariff_fetch.md).

## One map per electric utility and upgrade

- **File.** `rate_design/hp_rates/<state>/config/tariff_maps/gas/<electric_utility>_u<upgrade>.csv`.
- **Buildings.** Every building the utility assignment gives to that electric utility, whatever its gas utility. One map can hold the keys of several gas utilities.
- **Upgrades.** `create-gas-tariff-maps-all` writes one map per upgrade in the state's ResStock release. The list is `upgrade_ids` for the state in `data/resstock/state_configs.yaml`, or `resstock.upgrade_ids` in `data/resstock/config.yaml` when the state sets none. To get a map for another upgrade, add the upgrade to that list.
- **Maryland.** `create-gas-tariff-maps-md-all` loops over Maryland's electric utilities and has upgrades 00 and 02 written into the recipe.

```bash
cd rate_design/hp_rates
just s nj create-gas-tariff-maps-all    # pseg_u00.csv, pseg_u01.csv, pseg_u02.csv
```

## The rules, in order

The first rule that matches a building decides its key.

| Order | Building                                                              | Key                                                                 |
| ----- | --------------------------------------------------------------------- | ------------------------------------------------------------------- |
| 1     | No gas connection in this upgrade (`has_natgas_connection` is false)  | `null_gas_tariff`                                                   |
| 2     | A gas utility with its own rules (the branches in `_tariff_key_expr`) | That utility's key, by heating fuel, building type or annual therms |
| 3     | No gas utility (`sb.gas_utility` is null)                             | `null_gas_tariff`                                                   |
| 4     | A gas utility on a state's `excluded_gas_utilities` list              | `null_gas_tariff`                                                   |

`null_gas_tariff` is a tariff with no charges. Each state's `tariffs/gas/` has the file, and a building on it has a gas bill of zero.

## Homes that stop using gas

A home that uses gas at baseline and none after an upgrade gets `null_gas_tariff` in that upgrade's map.

- **Two columns, two sources.** `sb.gas_utility` comes from the utility assignment, which is built once from the baseline and is the same in every upgrade. `has_natgas_connection` is in each upgrade's own metadata: it is true when the building's gas use over the year is above zero.
- **Why rule 1 comes first.** A gas tariff bills its customer charge every month, whatever the use. A home that no longer uses gas closes its account and stops paying that charge. Leaving it on its gas tariff would bill the charge anyway and understate what full electrification saves.
- **The proxy.** ResStock does not say whether an account is open. A full year with no gas use is the signal we have.
- **Homes that keep some gas.** A home that heats with a heat pump and still cooks or heats water with gas keeps a gas tariff. Where the utility has a non-heating rate, it moves to that rate.
- **Required column.** The mapper fails if the metadata has no `has_natgas_connection` column.

### Maps written before December 20, 2026

Before that date the mapper did not read `has_natgas_connection`, so a home that stopped using gas kept its baseline gas tariff in the upgrade maps. A map changes only when it is written again.

Buildings with a gas utility and no gas connection, in the `res_2024_amy2018_2_sb` release:

| State | Upgrade 01         | Upgrade 02 |
| ----- | ------------------ | ---------- |
| NJ    | 348                | 348        |
| NY    | not in the release | 903        |
| RI    | not in the release | 60         |
| MD    | 513                | 513        |
| CT    | 164                | 164        |

New Jersey's maps were written after the change. The committed maps for New York, Rhode Island, Maryland and Connecticut were written before it, and take the new rule the next time they are written.

## Checks

The pipeline's preflight step stops a run when the gas map for either of its two upgrades is missing, or when a key in the map has no tariff JSON in the run's gas tariff directory.
