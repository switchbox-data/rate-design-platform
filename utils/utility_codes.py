"""Central crosswalk for utility identifiers across data sources.

Single source of truth: UTILITIES list. All lookup tables are derived.
Add one record per utility; no duplication across modules.

Adding a new state
-----------------

1. Add records to UTILITIES (below) for each investor-owned utility in the state.
   Each record needs:
   - std_name: short identifier (lowercase, e.g. "xyz")
   - state: 2-letter state code (e.g. "MA")
   - fuels: ["electric"], ["gas"], or ["electric", "gas"]
   - display_name: human-readable name
   - timezone: IANA time zone name (e.g. "America/New_York"), required on every
     record, gas-only records included. One zone per utility per state. For a
     utility whose territory spans zones, use the zone its tariff's TOU windows
     are defined in (the clock time the tariff is filed in). Validated against
     zoneinfo at import. Read it with standard_tz() (data alignment) or
     get_timezone(), not directly.

2. Optional fields by data source:

   - ny_open_data_state_names: names from geometry/polygon data used to assign
     utility to buildings. For NY this comes from NY Open Data service-territory
     polygons. For other states, use the names from your state's equivalent
     source (e.g. PUC filings, service territory shapefiles), or [] if none.
     Used by assign_utility_<state> and get_ny_open_data_to_std_name().

   - eia_utility_ids: EIA-861 utility IDs for that utility in this state.
     Look up in EIA-861 data (e.g. Sales table) or use
     data/eia/861/fetch_electric_utility_stat_parquets.py to discover IDs.
     Enables get_eia_utility_id_to_std_name() and the utility_code column.

   - eia176_operator_ids: EIA-176 operator_id_eia values (e.g. "17602792CT") for
     a gas utility in this state. Look up in the EIA-176 company list or PUDL's
     core_eia176__yearly_gas_disposition_by_consumer table. Enables
     get_eia176_operator_id_to_std_name(), used by the per-utility gas checks in
     data/resstock/validations/real_world_checks.py.

   - rate_acuity_utility_names: names as they appear in the Rate Acuity gas
    history dropdown (one or more candidates). Used by fetch_gas_tariffs_rateacuity
    to resolve std_name to the exact dropdown string. Only set for utilities
    whose gas tariffs are fetched from Rate Acuity.

3. Create or extend assign_utility_<state> in data/resstock/utility_assignment/ to map building
   locations to std_name, using ny_open_data_state_names (or your state's
   equivalent) and get_ny_open_data_to_std_name() / a state-specific lookup.

4. Update utils/types.py: add new std_names to ElectricUtility / GasUtility
   Literals. Keep them in sync with get_electric_std_names() / get_gas_std_names().

5. Add Justfile recipes in rate_design/hp_rates/<state>/ for
   map-electric-tariff and map-gas-tariff using the new std_names.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Required, TypedDict
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


class UtilityRecord(TypedDict, total=False):
    """One record per utility. All fields except std_name/state/fuels/timezone optional."""

    std_name: str
    state: str
    timezone: Required[str]
    fuels: list[str]
    display_name: str
    ny_open_data_state_names: list[str]
    hifld_names: list[str]
    eia_utility_ids: list[int]
    eia176_operator_ids: list[str]
    rate_acuity_utility_names: list[str]


# Single list - user adds one record per utility
UTILITIES: list[UtilityRecord] = [
    {
        "std_name": "bath",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["electric", "gas"],
        "display_name": "Bath",
        "ny_open_data_state_names": ["Bath Electric Gas and Water"],
    },
    {
        "std_name": "cenhud",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["electric", "gas"],
        "display_name": "Central Hudson",
        "ny_open_data_state_names": ["Central Hudson Gas and Electric"],
        "eia_utility_ids": [3249],
        "rate_acuity_utility_names": [
            "Central Hudson Gas & Electric",
            "Central Hudson",
        ],
    },
    {
        "std_name": "chautauqua",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["electric", "gas"],
        "display_name": "Chautauqua",
        "ny_open_data_state_names": ["Chautauqua Utilities, Inc."],
    },
    {
        "std_name": "coned",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["electric", "gas"],
        "display_name": "Coned",
        "ny_open_data_state_names": ["Consolidated Edison"],
        "eia_utility_ids": [4226],
        "rate_acuity_utility_names": [
            "Consolidated Edison",
            "Consolidated Edison Company of New York",
        ],
    },
    {
        "std_name": "corning",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "Corning",
        "ny_open_data_state_names": ["Corning Natural Gas"],
    },
    {
        "std_name": "fillmore",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "Fillmore",
        "ny_open_data_state_names": ["Fillmore Gas Company"],
    },
    {
        "std_name": "kedny",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "National Grid - NYC",
        "ny_open_data_state_names": ["National Grid - NYC"],
        "rate_acuity_utility_names": [
            "The Brooklyn Union Gas Company",
            "Brooklyn Union",
        ],
    },
    {
        "std_name": "kedli",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "National Grid - Long Island",
        "ny_open_data_state_names": ["National Grid - Long Island"],
        "rate_acuity_utility_names": ["Keyspan Gas East", "KeySpan Gas East"],
    },
    {
        "std_name": "nimo",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["electric", "gas"],
        "display_name": "National Grid",
        "ny_open_data_state_names": ["National Grid"],
        "eia_utility_ids": [13573],  # Niagara Mohawk Power Corp.
        "rate_acuity_utility_names": [
            "Niagara Mohawk Power Corporation",
            "Niagara Mohawk",
            "National Grid",
        ],
    },
    {
        "std_name": "none",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": [],
        "display_name": "None",
        "ny_open_data_state_names": ["None"],
    },
    {
        "std_name": "nfg",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "National Fuel Gas",
        "ny_open_data_state_names": ["National Fuel Gas Distribution"],
        "rate_acuity_utility_names": [
            "National Fuel Gas",
            "National Fuel Gas Distribution",
        ],
    },
    {
        "std_name": "nyseg",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["electric", "gas"],
        "display_name": "NYSEG",
        "ny_open_data_state_names": ["NYS Electric and Gas"],
        "eia_utility_ids": [13511],
        "rate_acuity_utility_names": ["New York State Electric & Gas", "NYSEG"],
    },
    {
        "std_name": "or",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["electric", "gas"],
        "display_name": "Orange & Rockland",
        "ny_open_data_state_names": ["Orange and Rockland Utilities"],
        "eia_utility_ids": [14154],
        "rate_acuity_utility_names": [
            "Orange and Rockland Utilities",
            "Orange and Rockland",
            "O&R",
        ],
    },
    {
        "std_name": "psegli",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "LIPA",
        "ny_open_data_state_names": ["Long Island Power Authority"],
        "eia_utility_ids": [11171],  # Long Island Power Authority (State; PSEG LI is operator)
    },
    {
        "std_name": "reserve",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "Reserve",
        "ny_open_data_state_names": ["Reserve Gas Company"],
    },
    {
        "std_name": "rge",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["electric", "gas"],
        "display_name": "RG&E",
        "ny_open_data_state_names": ["Rochester Gas and Electric"],
        "eia_utility_ids": [16183],
        "rate_acuity_utility_names": [
            "Rochester Gas and Electric",
            "Rochester Gas and Electric Corporation",
            "RG&E",
        ],
    },
    {
        "std_name": "stlaw",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "St. Lawrence Gas",
        "ny_open_data_state_names": ["St. Lawrence Gas"],
    },
    {
        "std_name": "valley",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "Valley Energy",
        "ny_open_data_state_names": ["Valley Energy"],
    },
    {
        "std_name": "woodhull",
        "state": "NY",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "Woodhull",
        "ny_open_data_state_names": ["Woodhull Municipal Gas Company"],
    },
    # ── Maryland ───────────────────────────────────────────────────────────────
    # Electric utilities
    {
        "std_name": "bge",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["electric", "gas"],
        "display_name": "Baltimore Gas & Electric",
        "hifld_names": [
            "BALTIMORE GAS & ELECTRIC CO",
            "BALTIMORE GAS AND ELECTRIC CO",
        ],
        "eia_utility_ids": [1167],
        "rate_acuity_utility_names": ["Baltimore Gas and Electric"],
    },
    {
        "std_name": "pepco",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Pepco",
        "hifld_names": ["POTOMAC ELECTRIC POWER CO"],
        "eia_utility_ids": [15270],
    },
    {
        "std_name": "poted",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Potomac Edison",
        "hifld_names": ["THE POTOMAC EDISON COMPANY"],
        "eia_utility_ids": [15263],
    },
    {
        "std_name": "dpl",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Delmarva Power",
        "hifld_names": ["DELMARVA POWER"],
        "eia_utility_ids": [5027],
    },
    {
        "std_name": "smeco",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "SMECO",
        "hifld_names": ["SOUTHERN MARYLAND ELEC COOP INC"],
        "eia_utility_ids": [17637],
    },
    {
        "std_name": "choptank",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Choptank Electric Cooperative",
        "hifld_names": ["CHOPTANK ELECTRIC COOPERATIVE, INC"],
        "eia_utility_ids": [3503],
    },
    {
        "std_name": "somerset_rec",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Somerset Rural Electric Cooperative",
        "hifld_names": ["SOMERSET RURAL ELECTRIC COOPERATIVE"],
        "eia_utility_ids": [40167],
    },
    {
        "std_name": "berlin_muni",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Town of Berlin",
        "hifld_names": ["TOWN OF BERLIN - (MD)"],
        "eia_utility_ids": [1615],
    },
    {
        "std_name": "hagerstown_muni",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Hagerstown Light Department",
        "hifld_names": ["HAGERSTOWN LIGHT DEPARTMENT"],
        "eia_utility_ids": [7908],
    },
    {
        "std_name": "easton_muni",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["electric", "gas"],
        "display_name": "Easton Utilities",
        "hifld_names": ["EASTON UTILITIES COMM", "EASTON UTILITIES"],
        "eia_utility_ids": [5625],
        "rate_acuity_utility_names": ["Easton Utilities"],
    },
    # Gas-only utilities
    {
        "std_name": "washington_gas",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "Washington Gas",
        "hifld_names": ["WASHINGTON GAS"],
        "rate_acuity_utility_names": ["Washington Gas"],
    },
    {
        "std_name": "columbia_gas_md",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "Columbia Gas of Maryland",
        "hifld_names": ["COLUMBIA GAS OF WASHINGTON/MARYLAND"],
        "rate_acuity_utility_names": ["Columbia Gas of Maryland"],
    },
    {
        "std_name": "chesapeake_utilities",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "Chesapeake Utilities",
        "hifld_names": ["CHESAPEAKE UTILITIES CORPORATION"],
        "rate_acuity_utility_names": ["Chesapeake Utilities"],
    },
    {
        "std_name": "sandpiper",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "Sand-Piper Energy",
        "hifld_names": ["SAND-PIPER ENERGY"],
        # Merged into Chesapeake Utilities effective 4/19/2025. Listed separately in
        # RateAcuity as "Sandpiper Energy - became part of Chesapeake Utilities effective
        # 4/19/2025". Use Chesapeake's tariff for buildings assigned this utility.
        "rate_acuity_utility_names": ["Sandpiper Energy - became part of Chesapeake Utilities effective 4/19/2025"],
    },
    {
        "std_name": "elkton_gas",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "Elkton Gas",
        "hifld_names": ["ELKTON GAS COMPANY"],
        # Merged into Chesapeake Utilities effective 4/19/2025. Listed separately in
        # RateAcuity as "Elkton Gas Company - became part of Chesapeake Utilities effective
        # 4/19/2025". Use Chesapeake's tariff for buildings assigned this utility.
        "rate_acuity_utility_names": ["Elkton Gas Company - became part of Chesapeake Utilities effective 4/19/2025"],
    },
    {
        "std_name": "ugi_central_penn",
        "state": "MD",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "UGI Central Penn Gas",
        "hifld_names": ["UGI CENTRAL PENN GAS"],
        "rate_acuity_utility_names": ["UGI Utilities, Inc."],
    },
    # ── Connecticut ───────────────────────────────────────────────────────────
    # Electric IOUs
    {
        "std_name": "ct_eversource",
        "state": "CT",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Eversource Energy CT (formerly Connecticut Light & Power)",
        # HIFLD / EIA still use the historical CL&P legal name and EIA ID 4176.
        "hifld_names": ["CONNECTICUT LIGHT & POWER CO"],
        "eia_utility_ids": [4176],
    },
    {
        "std_name": "ct_ui",
        "state": "CT",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "United Illuminating (Avangrid)",
        # HIFLD / EIA still use the short "United Illuminating" legal name and EIA ID 19497.
        "hifld_names": ["UNITED ILLUMINATING CO"],
        "eia_utility_ids": [19497],
    },
    {
        "std_name": "frp",
        "state": "CT",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Farmington River Power Company",
        "hifld_names": ["FARMINGTON RIVER POWER COMPANY"],
        "eia_utility_ids": [6207],
    },
    # Electric + gas municipal
    {
        "std_name": "norwich_muni",
        "state": "CT",
        "timezone": "America/New_York",
        "fuels": ["electric", "gas"],
        "display_name": "Norwich Public Utilities",
        # Electric HIFLD: CITY OF NORWICH - (CT); gas HIFLD: NORWICH PUB UTILITIES
        "hifld_names": ["CITY OF NORWICH - (CT)", "NORWICH PUB UTILITIES"],
        "eia_utility_ids": [13831],
        "eia176_operator_ids": ["17610359CT"],  # NORWICH PUBLIC UTILITIES
        "rate_acuity_utility_names": ["Norwich Public Utilities"],
    },
    # Electric-only municipals
    {
        "std_name": "bozrah_muni",
        "state": "CT",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Bozrah Light & Power",
        "hifld_names": ["BOZRAH LIGHT & POWER COMPANY"],
        "eia_utility_ids": [2089],
    },
    {
        "std_name": "jewett_muni",
        "state": "CT",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "City of Jewett City",
        "hifld_names": ["CITY OF JEWETT CITY - (CT)"],
        "eia_utility_ids": [9734],
    },
    {
        "std_name": "south_norwalk_muni",
        "state": "CT",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "City of South Norwalk",
        "hifld_names": ["CITY OF SOUTH NORWALK - (CT)"],
        "eia_utility_ids": [17569],
    },
    {
        "std_name": "groton_muni",
        "state": "CT",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Groton Department of Utilities",
        "hifld_names": ["GROTON DEPT OF UTILITIES - (CT)"],
        "eia_utility_ids": [7716],
    },
    {
        "std_name": "mohegan_tribal",
        "state": "CT",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Mohegan Tribal Utility Authority",
        "hifld_names": ["MOHEGAN TRIBAL UTILITY AUTHORITY"],
        "eia_utility_ids": [49826],
    },
    {
        "std_name": "norwalk_third_taxing",
        "state": "CT",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Norwalk Third Taxing District",
        "hifld_names": ["NORWALK THIRD TAXING DISTRICT"],
        "eia_utility_ids": [13825],
    },
    {
        "std_name": "wallingford_muni",
        "state": "CT",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Town of Wallingford",
        "hifld_names": ["TOWN OF WALLINGFORD - (CT)"],
        "eia_utility_ids": [20038],
    },
    # Gas-only utilities (Eversource / Avangrid CT gas brands)
    {
        "std_name": "ct_natural_gas",
        "state": "CT",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "Connecticut Natural Gas (Avangrid)",
        # Note: HIFLD has a typo — "CONNETICUT" (missing 'c')
        "hifld_names": ["CONNETICUT NATURAL GAS CORP"],
        "eia176_operator_ids": ["17619018CT"],  # CONNECTICUT NAT GAS CORP
        "rate_acuity_utility_names": ["Connecticut Natural Gas"],
    },
    {
        "std_name": "yankee_gas",
        "state": "CT",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "Yankee Gas (Eversource)",
        "hifld_names": ["YANKEE GAS SERVICE CO."],
        "eia176_operator_ids": ["17602792CT"],  # YANKEE GAS SVC CO
        "rate_acuity_utility_names": ["Yankee Gas Services (Eversource)"],
    },
    {
        "std_name": "southern_ct_gas",
        "state": "CT",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "Southern Connecticut Gas (Avangrid)",
        "hifld_names": ["SOUTHERN CONNECTICUT GAS"],
        "eia176_operator_ids": ["17619865CT"],  # SOUTHERN CONNECTICUT GAS COMPANY
        "rate_acuity_utility_names": ["Southern Connecticut Gas"],
    },
    # ── New Jersey ────────────────────────────────────────────────────────────
    # Territories come from NJDEP polygons, not HIFLD, so no hifld_names. The
    # NJDEP labels are mapped in data/resstock/utility_assignment/assign_utility_nj.py.
    # EIA-176 operator ids were matched on 2018 residential customer counts:
    # PUDL's EIA-176 tables carry no company names.
    # Electric + gas IOU
    {
        "std_name": "pseg",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["electric", "gas"],
        "display_name": "PSE&G",
        "eia_utility_ids": [15477],  # Public Service Elec & Gas Co
        "eia176_operator_ids": ["17611456NJ"],
        "rate_acuity_utility_names": ["Public Service Electric and Gas"],
    },
    # Electric IOUs
    {
        "std_name": "jcpl",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "JCP&L",
        "eia_utility_ids": [9726],  # Jersey Central Power & Lt Co
    },
    {
        "std_name": "ace",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Atlantic City Electric",
        "eia_utility_ids": [963],  # Atlantic City Electric Co
    },
    {
        "std_name": "reco",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Rockland Electric",
        "eia_utility_ids": [16213],  # Rockland Electric Co
    },
    # Electric cooperative
    {
        "std_name": "sussex_rec",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Sussex Rural Electric Cooperative",
        "eia_utility_ids": [40299],  # Sussex Rural Electric Coop Inc
    },
    # Electric municipals. The six smallest are missing from EIA-861 for 2012-2018
    # (Milltown and Seaside Heights from 2012 on), so they have no 2018 benchmark.
    {
        "std_name": "vineland_muni",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "City of Vineland",
        "eia_utility_ids": [19856],
    },
    {
        "std_name": "butler_muni",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Borough of Butler",
        "eia_utility_ids": [2650],
    },
    {
        "std_name": "madison_muni",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Borough of Madison",
        "eia_utility_ids": [11476],
    },
    {
        "std_name": "milltown_muni",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Borough of Milltown",
        "eia_utility_ids": [12608],
    },
    {
        "std_name": "park_ridge_muni",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Borough of Park Ridge",
        "eia_utility_ids": [14472],
    },
    {
        "std_name": "pemberton_muni",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Borough of Pemberton",
        "eia_utility_ids": [14648],
    },
    {
        "std_name": "south_river_muni",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Borough of South River",
        "eia_utility_ids": [17571],
    },
    {
        "std_name": "lavallette_muni",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Borough of Lavallette",
        "eia_utility_ids": [10776],
    },
    {
        "std_name": "seaside_heights_muni",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["electric"],
        "display_name": "Borough of Seaside Heights",
        "eia_utility_ids": [16864],
    },
    # Gas-only utilities
    {
        "std_name": "njng",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "New Jersey Natural Gas",
        "eia176_operator_ids": ["17610087NJ"],
        "rate_acuity_utility_names": ["New Jersey Natural Gas"],
    },
    {
        "std_name": "sjg",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "South Jersey Gas",
        "eia176_operator_ids": ["17612684NJ"],
        "rate_acuity_utility_names": ["South Jersey Gas"],
    },
    {
        "std_name": "etg",
        "state": "NJ",
        "timezone": "America/New_York",
        "fuels": ["gas"],
        "display_name": "Elizabethtown Gas",
        "eia176_operator_ids": ["17672173NJ"],
        "rate_acuity_utility_names": ["Elizabethtown Gas"],
    },
    # ── Rhode Island ──────────────────────────────────────────────────────────
    {
        "std_name": "rie",
        "state": "RI",
        "timezone": "America/New_York",
        "fuels": ["electric", "gas"],
        "display_name": "RIE",
        "ny_open_data_state_names": [],
        "eia_utility_ids": [13214],  # The Narragansett Electric Co
        "rate_acuity_utility_names": [
            "Rhode Island Energy (formally National Grid)",
            "The Narragansett Electric Company",
            "Narragansett Electric",
            "RI Energy",
            "RIE",
        ],
    },
]


def _validate_timezones(utilities: list[UtilityRecord]) -> None:
    """Raise ValueError if any record lacks a valid IANA ``timezone``."""
    for u in utilities:
        label = f"{u.get('std_name')!r} ({u.get('state')})"
        tz = u.get("timezone")
        if not tz:
            raise ValueError(f"Utility {label} in utils/utility_codes.py has no 'timezone'.")
        try:
            ZoneInfo(tz)
        except (ZoneInfoNotFoundError, ValueError) as e:
            raise ValueError(f"Utility {label} has invalid IANA timezone {tz!r}.") from e


_validate_timezones(UTILITIES)


def get_timezone(std_name: str, state: str) -> str:
    """Return the IANA time zone of a utility (e.g. ``"America/New_York"``).

    Args:
        std_name: Utility std_name, matched exactly (case-sensitive, e.g. ``"coned"``).
        state: 2-letter state code (case-insensitive).

    Raises:
        ValueError: If no record matches ``std_name`` in ``state``.
    """
    state_upper = state.upper()
    for u in UTILITIES:
        if u["std_name"] == std_name and u.get("state") == state_upper:
            return u["timezone"]
    raise ValueError(
        f"Utility {std_name!r} not found for state {state_upper}. "
        f"Valid std_names: {get_utilities_for_state(state_upper)}"
    )


def _prevailing_tz(std_name: str, state: str) -> str:
    """Return the IANA zone for the utility's local prevailing (clock) time, with DST.

    Private: standard time is the default everywhere. Clock-time rules (TOU periods,
    month-hour tables) will reach this through a single public helper.
    """
    return get_timezone(std_name, state)


# Year whose time-zone rules define a zone's standard offset (the MC data year).
_OFFSET_SAMPLE_YEAR = 2025


def standard_tz_from_iana(iana_tz: str) -> str:
    """Return a fixed-offset zone name for an IANA zone's local standard time.

    The standard offset is the smaller of the zone's mid-January and mid-July UTC
    offsets, since DST moves clocks forward in either hemisphere (Sydney is UTC+10,
    not its January UTC+11). Every zone whose standard offset is UTC-5 (e.g.
    ``"America/New_York"``, ``"America/Detroit"``, ``"US/Eastern"``) maps to the
    literal ``"EST"``, so all Eastern data carries one label and joins in polars.
    tzdata now defines ``"EST"`` as an alias of ``"America/Panama"``: a fixed UTC-5
    with no DST. Other zones map to ``"Etc/GMT+N"``; POSIX inverts the sign, so
    UTC-6 is ``"Etc/GMT+6"``. Zones without DST (e.g. ``"America/Phoenix"``) work
    the same way.

    Raises:
        ValueError: If the zone is unknown or its standard offset is not a whole
            number of hours.
    """
    try:
        zone = ZoneInfo(iana_tz)
    except (ZoneInfoNotFoundError, ValueError) as e:
        raise ValueError(f"Unknown IANA timezone {iana_tz!r}.") from e
    # Sample the current rules: some zones changed their standard offset recently
    # (America/Chihuahua UTC-7 -> UTC-6 in 2022, America/Nuuk UTC-3 -> UTC-2 in 2023).
    offsets = [datetime(_OFFSET_SAMPLE_YEAR, month, 15, 12, tzinfo=zone).utcoffset() for month in (1, 7)]
    if any(o is None for o in offsets):
        raise ValueError(f"Timezone {iana_tz!r} has no UTC offset.")
    offset = min(o for o in offsets if o is not None)
    if offset % timedelta(hours=1):
        raise ValueError(f"Standard UTC offset of {iana_tz!r} ({offset}) is not a whole number of hours.")
    hours = offset // timedelta(hours=1)
    if hours == -5:
        return "EST"
    if hours == 0:
        return "Etc/GMT"
    # POSIX sign inversion: UTC-6 -> Etc/GMT+6.
    return f"Etc/GMT{-hours:+d}"


def standard_tz(std_name: str, state: str) -> str:
    """Return a fixed-offset zone for the utility's local standard time (no DST).

    Loads and marginal costs are on local standard time. Returns ``"EST"`` for
    Eastern utilities and ``"Etc/GMT+N"`` otherwise; see standard_tz_from_iana().

    Args:
        std_name: Utility std_name, matched exactly (case-sensitive, e.g. ``"coned"``).
        state: 2-letter state code (case-insensitive).
    """
    return standard_tz_from_iana(get_timezone(std_name, state))


def get_rate_acuity_utility_names(state: str, std_name: str) -> list[str]:
    """Return Rate Acuity dropdown candidate names for a utility. Used by fetch_gas_tariffs_rateacuity."""
    state_upper = state.upper()
    for u in UTILITIES:
        if u.get("state") != state_upper or u["std_name"] != std_name:
            continue
        names = u.get("rate_acuity_utility_names")
        if not names:
            raise ValueError(
                f"No rate_acuity_utility_names for {std_name!r} in {state}. "
                "Add rate_acuity_utility_names to that utility in utils/utility_codes.py."
            )
        return names
    raise ValueError(
        f"Utility {std_name!r} not found for state {state}. "
        f"Valid gas std_names: {get_utilities_for_state(state_upper, 'gas')}"
    )


def get_ny_open_data_to_std_name() -> dict[str, str]:
    """Map NY Open Data polygon state_name -> std_name."""
    result: dict[str, str] = {}
    for u in UTILITIES:
        for name in u.get("ny_open_data_state_names", []):
            result[name] = u["std_name"]
    return result


def get_hifld_to_std_name(state: str, fuel: str) -> dict[str, str]:
    """Map HIFLD NAME field values -> std_name for a state and fuel type.

    Args:
        state: 2-letter state code.
        fuel: ``"electric"`` or ``"gas"``.

    Returns:
        Mapping from HIFLD NAME (uppercase, as stored in the shapefile) to the
        standardised short name.  A utility may have multiple HIFLD names
        (e.g. different spellings in the electric vs gas datasets); all are
        included.
    """
    state_upper = state.upper()
    result: dict[str, str] = {}
    for u in UTILITIES:
        if u.get("state") != state_upper:
            continue
        if fuel not in u.get("fuels", []):
            continue
        for name in u.get("hifld_names", []):
            result[name] = u["std_name"]
    return result


def get_eia_utility_id_to_std_name(state: str) -> dict[int, str]:
    """Map EIA utility_id_eia -> std_name for a state."""
    state_upper = state.upper()
    result: dict[int, str] = {}
    for u in UTILITIES:
        if u.get("state") != state_upper:
            continue
        for eia_id in u.get("eia_utility_ids", []):
            result[eia_id] = u["std_name"]
    return result


def get_eia176_operator_id_to_std_name(state: str) -> dict[str, str]:
    """Map EIA-176 operator_id_eia -> gas utility std_name for a state."""
    state_upper = state.upper()
    result: dict[str, str] = {}
    for u in UTILITIES:
        if u.get("state") != state_upper:
            continue
        for operator_id in u.get("eia176_operator_ids", []):
            result[operator_id] = u["std_name"]
    return result


def get_utilities_for_state(state: str, fuel: str | None = None) -> list[str]:
    """Return std_names for a state, optionally filtered by fuel."""
    state_upper = state.upper()
    result: list[str] = []
    for u in UTILITIES:
        if u.get("state") != state_upper:
            continue
        if fuel is None or fuel in u.get("fuels", []):
            result.append(u["std_name"])
    return sorted(result)


def std_name_to_display_name(std_name: str) -> str:
    """Return display_name for a std_name."""
    for u in UTILITIES:
        if u["std_name"] == std_name:
            return u.get("display_name", std_name)
    return std_name


def get_all_std_names() -> tuple[str, ...]:
    """All std_names. Returns tuple for Literal type inference."""
    return tuple(u["std_name"] for u in UTILITIES)


def get_electric_std_names() -> tuple[str, ...]:
    """std_names that serve electric. Returns tuple for Literal type inference."""
    result: list[str] = []
    for u in UTILITIES:
        if "electric" in u.get("fuels", []):
            result.append(u["std_name"])
    return tuple(sorted(result))


def get_gas_std_names() -> tuple[str, ...]:
    """std_names that serve gas. Returns tuple for Literal type inference."""
    result: list[str] = []
    for u in UTILITIES:
        if "gas" in u.get("fuels", []):
            result.append(u["std_name"])
    return tuple(sorted(result))
