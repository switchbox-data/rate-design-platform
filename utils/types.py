from typing import Literal

# std_name from utility_codes. Keep in sync with get_electric_std_names/get_gas_std_names.
ElectricUtility = Literal[
    "ace",
    "bath",
    "berlin_muni",
    "bge",
    "bozrah_muni",
    "butler_muni",
    "cenhud",
    "chautauqua",
    "choptank",
    "coned",
    "ct_eversource",
    "ct_ui",
    "dpl",
    "easton_muni",
    "frp",
    "groton_muni",
    "hagerstown_muni",
    "jcpl",
    "jewett_muni",
    "lavallette_muni",
    "madison_muni",
    "milltown_muni",
    "mohegan_tribal",
    "nimo",
    "norwalk_third_taxing",
    "norwich_muni",
    "nyseg",
    "or",
    "park_ridge_muni",
    "pemberton_muni",
    "pepco",
    "poted",
    "pseg",
    "psegli",
    "reco",
    "rge",
    "rie",
    "seaside_heights_muni",
    "smeco",
    "somerset_rec",
    "south_norwalk_muni",
    "south_river_muni",
    "sussex_rec",
    "vineland_muni",
    "wallingford_muni",
]
GasUtility = Literal[
    "bath",
    "bge",
    "cenhud",
    "chautauqua",
    "chesapeake_utilities",
    "columbia_gas_md",
    "coned",
    "corning",
    "ct_natural_gas",
    "easton_muni",
    "elkton_gas",
    "etg",
    "fillmore",
    "kedli",
    "kedny",
    "nfg",
    "nimo",
    "njng",
    "norwich_muni",
    "nyseg",
    "or",
    "pseg",
    "reserve",
    "rge",
    "rie",
    "sandpiper",
    "sjg",
    "southern_ct_gas",
    "stlaw",
    "ugi_central_penn",
    "valley",
    "washington_gas",
    "woodhull",
    "yankee_gas",
]


class SBScenario:
    analysis_type: Literal["default", "seasonal", "seasonal_discount", "class_specific_seasonal"]
    analysis_year: int

    def __init__(
        self,
        analysis_type: Literal["default", "seasonal", "seasonal_discount", "class_specific_seasonal"],
        analysis_year: int,
    ):
        if analysis_type not in [
            "default",
            "seasonal",
            "seasonal_discount",
            "class_specific_seasonal",
        ]:
            raise ValueError(f"Invalid analysis type: {analysis_type}")
        self.analysis_type = analysis_type
        self.analysis_year = analysis_year

    def __str__(self):
        return f"{self.analysis_type}_{self.analysis_year}"
